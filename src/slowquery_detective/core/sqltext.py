"""Tokenizer and pre-normalizer for statement text (spec 08, sections 6.2, 6.3 and 7).

This module is the root of the privacy promise: no literal value from a
statement survives :func:`normalize`. One linear tokenizer pass reads at most
:data:`MAX_INPUT_CHARS` characters. Every literal becomes ``?``. Comments are
dropped. Unquoted words are lowercased. Lists of placeholders collapse.

Token boundaries follow the scanner of PostgreSQL 16 to 18 (spec 6.2). Two
kinds of input fail safe: the token runs to the end of the input, becomes
``?``, and the text is cut (it ends with :data:`TRUNCATED_SUFFIX`):

- an unterminated string, dollar quote, quoted identifier or block comment;
- a place where a driver's reading, or an older scanner's reading, and the
  PostgreSQL reading disagree on where a string or a number starts (rules 7
  and 11): a number glued to ``E'``; a ``0x``, ``0o``, ``0b`` or ``_`` number
  glued to ``$``; ``%s`` glued to a digit, ``$`` or a string prefix;
  ``%(name)s`` glued to an identifier character; ``:name`` glued to ``$``; a
  ``%s`` or ``%(name)s`` next to a quote-delimited string, after a bare ``$``
  or ``$tag``, after ``$`` inside a dollar-quoted body, or inside an ``E``
  string, where a value bound by the driver moves a boundary.

Plain strings follow ``standard_conforming_strings = on`` (rule 12). A NUL
character is whitespace, and the output never holds a NUL or a lone surrogate,
so the store can always encode it.

Pure and standard-library only (layer L1, spec 4.5). It never raises on text
input.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Final, Literal

MAX_INPUT_CHARS: Final = 65_536
TRUNCATED_SUFFIX: Final = " /* truncated */"

StatementKind = Literal["select", "insert", "update", "delete", "merge", "utility"]

# Token kinds. ``ws`` covers whitespace and comments. ``lit`` is anything that
# is written as ``?`` (strings, dollar quotes, fail-safe tails, placeholders).
_WS = "ws"
_LIT = "lit"
_QID = "qid"
_WORD = "word"
_OP = "op"
_PUNCT = "punct"
_CAST = "cast"
_TYPE = "type"
_NUM = "num"

# Why the tokenizer stopped before the end of its input (spec 6.1, step 3).
_FAILSAFE = "failsafe"  # a fail-safe of rules 7 and 11
_OPEN = "open"  # an unterminated token (rule 1)

# Scanner helpers return ``_FAIL`` for a fail-safe and ``_NONE`` for no match.
_FAIL: Final = -2
_NONE: Final = -1

_DIGITS: Final = "0123456789"
_WS_RE = re.compile(r"[ \t\n\r\f\v\x00]+")
# A word, and the identifier a number takes as junk: a letter, ``_`` or a
# non-ASCII character (a non-ASCII digit too), then identifier characters.
_WORD_RE = re.compile(r"[A-Za-z_\u0080-\U0010ffff][A-Za-z0-9_$\u0080-\U0010ffff]*")
# The name of ``:name`` and a dollar-quote tag: like a word, but without ``$``.
_NAME = r"[A-Za-z_\u0080-\U0010ffff][A-Za-z0-9_\u0080-\U0010ffff]*"
_NAME_RE = re.compile(_NAME)
_NUMBER_RE = re.compile(
    r"0[xX][0-9a-fA-F_]+|0[oO][0-7_]+|0[bB][01_]+"
    r"|(?:[0-9][0-9_]*(?:\.[0-9_]*)?|\.[0-9][0-9_]*)(?:[eE][+-]?[0-9][0-9_]*)?"
)
_DIGIT_RUN_RE = re.compile(r"[0-9]*")
_E_QUOTE_RE = re.compile(r"[Ee]'")
_PREFIXED_QUOTE_RE = re.compile(r"[EeBbXxNn]'|[Uu]&'")
_STRING_START_RE = re.compile(r"'|[EeBbXxNn]'|[Uu]&'")
_DOLLAR_TAG_RE = re.compile(rf"\$(?:{_NAME})?\$")
_DOLLAR_PARAM_RE = re.compile(r"\$[0-9]+")
_PCT_NAMED_RE = re.compile(r"%\(\w+\)s")
# Driver placeholders as a pyformat driver finds them: one left-to-right pass in
# which ``%%`` is a pair (rule 11).
_DRIVER_RE = re.compile(r"%%|%\(\w+\)s|%s")
# A driver placeholder directly after ``$`` or ``$tag``: a bound ``$1`` would
# open or close a dollar quote. The ``%`` follows ``$`` or a name character, so
# it never is the second half of a ``%%`` pair.
_DOLLAR_DRIVER_RE = re.compile(rf"\$(?:{_NAME})?(?:%s|%\(\w+\)s)")
_OP_CHARS: Final = "+-*/<>=~!@#%^&|`?"
# A run holding one of these keeps its trailing sign; otherwise the sign splits off.
_OP_SPECIAL: Final = "~!@#%^&|`?"
_IDENT_CHAR_RE = re.compile(r"[A-Za-z0-9_$\u0080-\U0010ffff]")
_INT_RE = re.compile(r"[0-9]{1,5}")  # longer integers are scrubbed (spec 6.2, rule 3)
_ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")
# Characters the store cannot encode: NUL (inside a quoted identifier) and lone surrogates.
_UNSTORABLE_RE = re.compile("[\x00\ud800-\udfff]")

_Tok = tuple[str, str]  # (kind, text)

_STRING_PREFIXES: Final = frozenset("ebxn")
_DOTS: Final = (_OP, "..")


@dataclass(frozen=True, slots=True)
class Normalized:
    """The result of :func:`normalize`."""

    text: str
    truncated: bool
    multi_statement: bool


def _scan_quoted(s: str, i: int, quote: str, backslash: bool) -> int:
    """Return the index after the closing quote, or ``-1`` when unterminated.

    ``i`` is the index of the opening quote. A doubled quote is an escape. With
    ``backslash`` set (an ``E`` string), a backslash escapes the next character.
    """
    n = len(s)
    j = i + 1
    while j < n:
        c = s[j]
        if backslash and c == "\\":
            j += 2
            continue
        if c == quote:
            if j + 1 < n and s[j + 1] == quote:
                j += 2
                continue
            return j + 1
        j += 1
    return -1


def _gap(s: str, j: int) -> tuple[int, bool]:
    """Return the end of the whitespace and ``--`` comments at ``j``, and whether they hold a newline."""
    n = len(s)
    k = j
    newline = False
    while k < n:
        c = s[k]
        if c in "\n\r":
            newline = True
            k += 1
        elif c in " \t\f\v\x00":
            k += 1
        elif c == "-" and s.startswith("--", k):
            while k < n and s[k] not in "\n\r":
                k += 1
        else:
            break
    return k, newline


def _continuation(s: str, j: int) -> int:
    """Return the index of the quote that continues a string ending at ``j``, or ``-1``.

    A string continues across a gap of whitespace and ``--`` comments that holds
    a newline. Block comments end the gap. The continuation keeps the first
    segment's escape mode, as the Postgres lexer does.
    """
    k, newline = _gap(s, j)
    return k if newline and k < len(s) and s[k] == "'" else -1


def _fuse_points(s: str, j: int) -> tuple[int, int]:
    """Return where a bound value would fuse with a string that ends at ``j`` (rule 11).

    That is ``j`` itself and, when a continuation gap follows, the end of the gap.
    """
    k, newline = _gap(s, j)
    return j, (k if newline else j)


def _holds_driver_placeholder(s: str, start: int, end: int) -> bool:
    """True when ``s[start:end]`` holds a ``%s`` or ``%(name)s`` as a pyformat driver reads it."""
    return any(m.group() != "%%" for m in _DRIVER_RE.finditer(s, start, end))


def _scan_string(s: str, i: int, backslash: bool) -> int:
    """Return the index after a quoted string and its continuations.

    Returns ``-1`` when the string is unterminated. In an ``E`` string
    (``backslash`` set), a driver placeholder in any segment returns ``_FAIL``:
    a bound value next to a backslash moves the end of the string (rule 11).
    """
    j = _scan_quoted(s, i, "'", backslash)
    while j >= 0:
        if backslash and _holds_driver_placeholder(s, i + 1, j - 1):
            return _FAIL
        k = _continuation(s, j)
        if k < 0:
            break
        i = k
        j = _scan_quoted(s, k, "'", backslash)
    return j


def _scan_block_comment(s: str, i: int) -> int:
    """Return the index after a nested block comment, or ``-1`` when unterminated."""
    depth = 1
    j = i + 2
    n = len(s)
    while j < n:
        two = s[j : j + 2]
        if two == "/*":
            depth += 1
            j += 2
        elif two == "*/":
            depth -= 1
            j += 2
            if depth == 0:
                return j
        else:
            j += 1
    return -1


def _percent_end(s: str, i: int) -> int:
    """For the ``%`` at ``i``, return where its placeholder ends (spec 6.2, rule 11).

    Returns ``_FAIL`` for a fail-safe case and ``_NONE`` when the ``%`` is an
    operator character. A quote after the placeholder, directly or after a
    continuation gap, is a fail-safe case: a value bound on the client fuses
    with that string.
    """
    m = _PCT_NAMED_RE.match(s, i)
    if m:
        if _IDENT_CHAR_RE.match(s, m.end()):
            return _FAIL
        end = m.end()
    elif s.startswith("%s", i):
        end = i + 2
        if _IDENT_CHAR_RE.match(s, end):
            if s[end] in _DIGITS or s[end] == "$" or _PREFIXED_QUOTE_RE.match(s, end):
                return _FAIL
            return _NONE
    else:
        return _NONE
    if s.startswith("'", end) or _continuation(s, end) >= 0:
        return _FAIL
    return end


def _operator_run(s: str, i: int, toks: list[_Tok]) -> int:
    """Read the operator run at ``i`` into ``toks`` and return the index after it (rules 9, 11)."""
    n = len(s)
    j = i
    chars: list[str] = []
    while j < n and s[j] in _OP_CHARS and not s.startswith(("--", "/*"), j):
        if s.startswith("%%", j):  # the pyformat escape for one percent sign
            step = 2
        elif s[j] == "%" and _percent_end(s, j) != _NONE:
            break
        else:
            step = 1
        if not (s[j] == "%" and chars and chars[-1] == "%"):  # consecutive percent signs: one %
            chars.append(s[j])
        j += step
    run = "".join(chars)
    if run == "?":
        toks.append((_LIT, "?"))
    elif len(run) > 1 and not any(ch in _OP_SPECIAL for ch in run):
        head = run.rstrip("+-") or run[0]
        toks.append((_OP, head))
        toks.extend((_OP, sign) for sign in run[len(head) :])  # one step, no rescan
    else:
        toks.append((_OP, run))
    return j


def _number_end(s: str, i: int) -> int:
    """Return the index after the number at ``i``, or ``_FAIL`` (rule 7)."""
    m = _NUMBER_RE.match(s, i)
    end = m.end() if m else i + 1
    if s[end - 1] == "." and s.startswith(".", end):  # `N.` gives its dot back to `..`
        end -= 1
    digits = _DIGIT_RUN_RE.match(s, end)
    if digits:
        end = digits.end()
    if _E_QUOTE_RE.match(s, end):  # older scanners read an E string, newer ones do not
        return _FAIL
    if s.startswith("$", end) and (s[i : i + 2].lower() in ("0x", "0o", "0b") or "_" in s[i:end]):
        return (
            _FAIL  # older scanners read `0`, an identifier that takes the `$`, and a dollar quote
        )
    junk = _WORD_RE.match(s, end)
    return junk.end() if junk else end


def _colon(s: str, i: int, brackets: list[str]) -> tuple[_Tok, int]:
    """Read the colon at ``i`` (spec 6.2, rule 11). Return its token and the next index.

    The next index is ``_FAIL`` for a fail-safe case.
    """
    if s.startswith("::", i):
        return (_CAST, "::"), i + 2
    if s.startswith(":=", i):
        return (_OP, ":="), i + 2
    if _STRING_START_RE.match(s, i + 1):
        return (_PUNCT, ":"), i + 1
    m = _NAME_RE.match(s, i + 1)
    if m is None:
        return (_PUNCT, ":"), i + 1
    if s.startswith("$", m.end()):  # the driver and Postgres end the name in different places
        return (_LIT, "?"), _FAIL
    if brackets and brackets[-1] == "[":  # a slice separator
        return (_PUNCT, ":"), i + 1
    prev = s[i - 1] if i > 0 else ""
    if prev and (_IDENT_CHAR_RE.match(prev) or prev in "])'\""):
        return (_PUNCT, ":"), i + 1
    return (_LIT, "?"), m.end()


def _tokenize(s: str) -> tuple[list[_Tok], str]:
    """One left-to-right pass. Every literal becomes a ``_LIT`` or ``_NUM`` token.

    Returns the tokens and why the pass stopped early: ``_FAILSAFE``, ``_OPEN``
    or ``""`` when it read the whole input. A token that runs to the end of the
    input is always the last token.
    """
    toks: list[_Tok] = []
    brackets: list[str] = []  # open ``(`` and ``[``, innermost last
    fuse = (-1, -1)  # where a placeholder would fuse with the last quote-delimited string
    n = len(s)
    i = 0
    while i < n:
        c = s[i]
        m = _WS_RE.match(s, i)
        if m:
            toks.append((_WS, " "))
            i = m.end()
            continue
        if c == "-" and s.startswith("--", i):
            j = i
            while j < n and s[j] not in "\n\r":
                j += 1
            toks.append((_WS, " "))
            i = j
            continue
        if c == "/" and s.startswith("/*", i):
            j = _scan_block_comment(s, i)
            if j < 0:
                return [*toks, (_LIT, "?")], _OPEN
            toks.append((_WS, " "))
            i = j
            continue
        if c == "'":
            j = _scan_string(s, i, False)
            if j < 0:
                return [*toks, (_LIT, "?")], _OPEN
            toks.append((_LIT, "?"))
            i = j
            fuse = _fuse_points(s, i)
            continue
        if c == '"':
            j = _scan_quoted(s, i, '"', False)
            if j < 0:
                return [*toks, (_LIT, "?")], _OPEN
            toks.append((_QID, s[i:j]))
            i = j
            continue
        if c == "$":
            m = _DOLLAR_PARAM_RE.match(s, i)
            if m:
                toks.append((_LIT, "?"))
                i = m.end()
                continue
            m = _DOLLAR_TAG_RE.match(s, i)
            if m:
                close = s.find(m.group(), m.end())
                if close < 0:
                    return [*toks, (_LIT, "?")], _OPEN
                if _DOLLAR_DRIVER_RE.search(s, m.end(), close):  # a bound $1 closes the body early
                    return [*toks, (_LIT, "?")], _FAILSAFE
                toks.append((_LIT, "?"))
                i = close + len(m.group())
                continue
            if _DOLLAR_DRIVER_RE.match(s, i):  # `$` + a bound $1 opens a dollar quote
                return [*toks, (_LIT, "?")], _FAILSAFE
            toks.append((_PUNCT, "$"))
            i += 1
            continue
        if c == "%":
            end = _percent_end(s, i)
            if end == _FAIL or (end >= 0 and i in fuse):  # a bound value fuses with a string
                return [*toks, (_LIT, "?")], _FAILSAFE
            if end >= 0:
                toks.append((_LIT, "?"))
                i = end
                continue
        if c == ":":
            tok, i = _colon(s, i, brackets)
            if i == _FAIL:
                return [*toks, tok], _FAILSAFE
            toks.append(tok)
            continue
        if c == "." and s.startswith("..", i):
            toks.append(_DOTS)
            i += 2
            continue
        if c in _DIGITS or (c == "." and i + 1 < n and s[i + 1] in _DIGITS):
            end = _number_end(s, i)
            if end == _FAIL:
                return [*toks, (_LIT, "?")], _FAILSAFE
            toks.append((_NUM, s[i:end]))
            i = end
            continue
        m = _WORD_RE.match(s, i)
        if m:
            word = m.group()
            end = m.end()
            low = word.lower()
            if len(word) == 1 and low in _STRING_PREFIXES and s.startswith("'", end):
                j = _scan_string(s, end, low == "e")
            elif len(word) == 1 and low == "u" and s.startswith("&'", end):
                j = _scan_string(s, end + 1, False)
            elif len(word) == 1 and low == "u" and s.startswith('&"', end):
                j = _scan_quoted(s, end + 1, '"', False)
                if j < 0:
                    return [*toks, (_LIT, "?")], _OPEN
                toks.append((_QID, s[i:j]))
                i = j
                continue
            else:
                toks.append((_WORD, word.translate(_ASCII_LOWER)))
                i = end
                continue
            if j == _FAIL:
                return [*toks, (_LIT, "?")], _FAILSAFE
            if j < 0:
                return [*toks, (_LIT, "?")], _OPEN
            toks.append((_LIT, "?"))
            i = j
            fuse = _fuse_points(s, i)
            continue
        if c in _OP_CHARS:
            i = _operator_run(s, i, toks)
            continue
        if c in "([":
            brackets.append(c)
        elif c in ")]" and brackets:
            brackets.pop()
        toks.append((_PUNCT, c))
        i += 1
    return toks, ""


def _sig(toks: list[_Tok], i: int) -> int:
    """Index of the first non-whitespace token at or after ``i`` (``len`` when none)."""
    n = len(toks)
    while i < n and toks[i][0] in (_WS,):
        i += 1
    return i


def _match_words(toks: list[_Tok], i: int, words: tuple[str, ...]) -> int:
    """Return the index after ``words`` read at ``i`` (whitespace skipped), or ``-1``."""
    j = i
    for w in words:
        j = _sig(toks, j)
        if j >= len(toks) or toks[j] != (_WORD, w):
            return -1
        j += 1
    return j


_TYPE_SUFFIXES: Final = (
    ("with", "time", "zone"),
    ("without", "time", "zone"),
    ("precision",),
    ("varying",),
)


def _int_list(toks: list[_Tok], i: int) -> tuple[str, int] | None:
    """Read ``( int, int, ... )`` at ``i``. Return its text and the next index."""
    j = _sig(toks, i)
    if j >= len(toks) or toks[j] != (_PUNCT, "("):
        return None
    j += 1
    ints: list[str] = []
    while True:
        j = _sig(toks, j)
        if j >= len(toks) or toks[j][0] != _NUM or not _INT_RE.fullmatch(toks[j][1]):
            return None
        ints.append(toks[j][1])
        j = _sig(toks, j + 1)
        if j >= len(toks):
            return None
        if toks[j] == (_PUNCT, ","):
            j += 1
            continue
        if toks[j] == (_PUNCT, ")"):
            return "(" + ", ".join(ints) + ")", j + 1
        return None


def _read_type(toks: list[_Tok], i: int) -> tuple[str, int] | None:
    """Read a type name with its modifiers at ``i`` (spec 6.2, rule 3).

    Returns the type text and the index after it, or ``None`` when no type name
    starts at ``i``. Anything that is not an exact type shape is left to the
    main pass, where every number becomes ``?``.
    """
    j = _sig(toks, i)
    if j >= len(toks) or toks[j][0] not in (_WORD, _QID):
        return None
    parts = [toks[j][1]]
    j += 1
    while True:  # qualified name
        d = _sig(toks, j)
        e = _sig(toks, d + 1)
        if (
            d < len(toks)
            and toks[d] == (_PUNCT, ".")
            and e < len(toks)
            and toks[e][0] in (_WORD, _QID)
        ):
            parts.append("." + toks[e][1])
            j = e + 1
        else:
            break
    text = "".join(parts)
    seen_list = False
    while True:
        advanced = False
        for suffix in _TYPE_SUFFIXES:
            k = _match_words(toks, j, suffix)
            if k >= 0:
                text += " " + " ".join(suffix)
                j = k
                advanced = True
                break
        if advanced:
            continue
        if not seen_list:
            got = _int_list(toks, j)
            if got is not None:
                text += got[0]
                j = got[1]
                seen_list = True
                continue
        break
    while True:  # array brackets with optional integers
        o = _sig(toks, j)
        if o >= len(toks) or toks[o] != (_PUNCT, "["):
            break
        k = _sig(toks, o + 1)
        dim = ""
        if k < len(toks) and toks[k][0] == _NUM and _INT_RE.fullmatch(toks[k][1]):
            dim = toks[k][1]
            k = _sig(toks, k + 1)
        if k < len(toks) and toks[k] == (_PUNCT, "]"):
            text += "[" + dim + "]"
            j = k + 1
        else:
            break
    return text, j


def _transform(toks: list[_Tok]) -> list[_Tok]:
    """Drop whitespace, apply the boolean, null and type-modifier rules."""
    out: list[_Tok] = []
    parens: list[bool] = []  # True for the parenthesis of ``cast(``
    prev_words: list[str] = []  # last significant words, for ``is`` and ``is not``
    n = len(toks)
    i = 0
    while i < n:
        kind, text = toks[i]
        if kind in (_WS,):
            i += 1
            continue
        if kind == _CAST:
            out.append((kind, text))
            got = _read_type(toks, i + 1)
            if got is not None:
                out.append((_TYPE, got[0]))
                i = got[1]
            else:
                i += 1
            prev_words = []
            continue
        if kind == _WORD:
            if text in ("true", "false", "null"):
                is_kw = (
                    prev_words[-1:] == ["is"]
                    or prev_words[-2:] == ["is", "not"]
                    or (text == "null" and prev_words[-1:] == ["not"])
                )
                out.append((_WORD, text) if is_kw else (_LIT, "?"))
                prev_words.append(text)
                i += 1
                continue
            if text == "as" and parens and parens[-1]:
                out.append((kind, text))
                got = _read_type(toks, i + 1)
                if got is not None:
                    out.append((_TYPE, got[0]))
                    i = got[1]
                else:
                    i += 1
                prev_words = []
                continue
            prev_words.append(text)
            del prev_words[:-2]
            out.append((kind, text))
            i += 1
            continue
        prev_words = []
        if kind == _PUNCT and text == "(":
            is_cast = bool(out) and out[-1] == (_WORD, "cast")
            parens.append(is_cast)
        elif kind == _PUNCT and text == ")" and parens:
            parens.pop()
        if kind == _NUM:
            out.append((_LIT, "?"))
        else:
            out.append((kind, text))
        i += 1
    return out


_SET: Final = (_WORD, "set")
_TO_OR_EQUALS: Final = ((_WORD, "to"), (_OP, "="))
_TIME_ZONE: Final = [(_WORD, "time"), (_WORD, "zone")]
_SIGNS: Final = ((_OP, "+"), (_OP, "-"))
_ITEM_KINDS: Final = (_WORD, _QID, _LIT)
# Statements with a configuration clause (rule 10): the words after ``alter``
# that make the rest of the statement the value, and those whose value is a list.
_ALTER_REST: Final = frozenset({"system", "role", "user", "database"})
_ROUTINES: Final = frozenset({"function", "procedure", "routine"})
_CREATE_ROUTINES: Final = frozenset({"function", "procedure"})
# The words that may follow a routine's SET value (rule 10, fail closed).
_ROUTINE_OPTIONS: Final = frozenset(
    {
        "as", "language", "transform", "window", "immutable", "stable", "volatile", "not",
        "leakproof", "called", "returns", "strict", "external", "security", "parallel", "cost",
        "rows", "support", "set", "reset", "restrict", "return", "begin",
    }
)  # fmt: skip


def _name_end(toks: list[_Tok], j: int, end: int) -> int:
    """Return the index after a configuration name at ``j`` (``j`` when none).

    A name is one or more parts joined by ``.``. A part is a word or a quoted
    identifier, and a ``U&"..."`` part may carry ``UESCAPE`` and its string.
    """
    while j < end and toks[j][0] in (_WORD, _QID):
        unicode_part = toks[j][0] == _QID and toks[j][1][:2] in ("U&", "u&")
        j += 1
        if (
            unicode_part
            and j + 1 < end
            and toks[j] == (_WORD, "uescape")
            and toks[j + 1][0] == _LIT
        ):
            j += 2
        if j + 1 < end and toks[j] == (_PUNCT, ".") and toks[j + 1][0] in (_WORD, _QID):
            j += 1
            continue
        break
    return j


def _clause_value(toks: list[_Tok], k: int, end: int) -> tuple[int, bool]:
    """For a ``set`` at ``k``, return where its value starts and whether it follows ``TIME ZONE``.

    Returns ``(-1, False)`` when no ``SET name TO|= value`` or ``SET TIME ZONE
    value`` clause starts at ``k``.
    """
    if toks[k + 1 : k + 3] == _TIME_ZONE and k + 3 <= end:
        return k + 3, True
    name = _name_end(toks, k + 1, end)
    if k + 1 < name < end and toks[name] in _TO_OR_EQUALS:
        return name + 1, False
    return -1, False


def _item_end(toks: list[_Tok], j: int, end: int) -> int:
    """Return the index after one value item at ``j`` (an optional sign and one token), else ``-1``."""
    if j < end and toks[j] in _SIGNS:
        j += 1
    return j + 1 if j < end and toks[j][0] in _ITEM_KINDS else -1


def _list_value_end(toks: list[_Tok], v: int, end: int, time_zone: bool) -> int:
    """Return the index after the value of a routine's ``SET`` clause that starts at ``v``.

    The value is a comma-separated list of items. After ``TIME ZONE`` it is one
    item, plus the string that follows the word ``interval``.
    """
    j = _item_end(toks, v, end)
    if j < 0:
        return v
    if time_zone:
        if toks[j - 1] == (_WORD, "interval") and j < end and toks[j][0] == _LIT:
            j += 1
        return j
    while j < end and toks[j] == (_PUNCT, ","):
        k = _item_end(toks, j + 1, end)
        if k < 0:
            return j + 1
        j = k
    return j


def _clause_scope(head: list[str]) -> tuple[str, int]:
    """Classify a statement by its first words for rule 10.

    Returns ``("set", 1)`` for a ``SET`` statement; ``("rest", k)`` when a
    ``SET`` clause takes the rest of the statement; ``("list", k)`` for a
    routine, whose clause value is a list; ``("", 0)`` otherwise. ``k`` is the
    offset of the first token after the object's name.
    """
    if head[0] == "set":
        return "set", 1
    if head[0] == "alter" and head[1] == "system":  # no object name
        return "rest", 2
    if head[0] == "alter" and head[1] in _ALTER_REST:
        return "rest", 3
    if head[0] == "alter" and head[1] in _ROUTINES:
        return "list", 3
    verb = 3 if head[:3] == ["create", "or", "replace"] else 1
    if head[0] == "create" and head[verb] in _CREATE_ROUTINES:
        return "list", verb + 2
    return "", 0


def _set_statement_value(toks: list[_Tok], i: int, end: int) -> int:
    """Where the value of the ``SET`` statement ``toks[i:end]`` starts, else ``-1``.

    The value follows ``TIME ZONE`` (after ``SET``, ``LOCAL`` or ``SESSION``),
    or the first ``TO`` or ``=``.
    """
    j = i + 1
    if j < end and toks[j] in ((_WORD, "local"), (_WORD, "session")):
        j += 1
    if toks[j : j + 2] == _TIME_ZONE and j + 2 <= end:
        return j + 2
    return next((k + 1 for k in range(i + 1, end) if toks[k] in _TO_OR_EQUALS), -1)


def _scrub_statement(toks: list[_Tok], i: int, end: int, out: list[_Tok]) -> None:
    """Copy the statement ``toks[i:end]`` to ``out`` with its configuration values as ``?`` (rule 10)."""
    head = [t[1] if t[0] == _WORD else "" for t in toks[i : min(i + 4, end)]] + [""] * 4
    scope, after_name = _clause_scope(head)
    v = -1
    if scope == "set":
        v = _set_statement_value(toks, i, end)
    elif scope == "rest":
        for k in range(i + after_name, end):
            if toks[k] == _SET and (v := _clause_value(toks, k, end)[0]) >= 0:
                break
    elif scope == "list":
        _scrub_routine(toks, i, i + after_name, end, out)
        return
    if v >= 0:
        out.extend(toks[i:v])
        out.append((_LIT, "?"))
    else:
        out.extend(toks[i:end])


def _scrub_routine(toks: list[_Tok], i: int, start: int, end: int, out: list[_Tok]) -> None:
    """Copy a routine statement, each ``SET`` clause value written as one ``?`` (rule 10).

    A clause counts only at parenthesis depth 0, and the search stops at
    ``BEGIN ATOMIC`` at depth 0. After a value the next token must end the
    statement or be a routine-option word; otherwise the value did not end
    where it seemed to, and the rest of the statement becomes the value (fail
    closed).
    """
    k = start
    copied = i
    depth = 0
    while k < end:
        tok = toks[k]
        if tok == (_PUNCT, "("):
            depth += 1
        elif tok == (_PUNCT, ")"):
            depth = max(depth - 1, 0)
        elif depth == 0:
            if tok == (_WORD, "begin") and k + 1 < end and toks[k + 1] == (_WORD, "atomic"):
                break
            if tok == _SET:
                v, time_zone = _clause_value(toks, k, end)
                if v >= 0:
                    value_end = _list_value_end(toks, v, end, time_zone)
                    out.extend(toks[copied:v])
                    out.append((_LIT, "?"))
                    nxt = toks[value_end] if value_end < end else None
                    if nxt is not None and not (nxt[0] == _WORD and nxt[1] in _ROUTINE_OPTIONS):
                        return  # fail closed: the rest of the statement joins the value
                    copied = k = value_end
                    continue
        k += 1
    out.extend(toks[copied:end])


def _scrub_set_values(toks: list[_Tok]) -> list[_Tok]:
    """Replace each configuration value with one ``?``, statement by statement (spec 6.2, rule 10)."""
    out: list[_Tok] = []
    n = len(toks)
    i = 0
    while i < n:
        end = i
        while end < n and toks[end] != (_PUNCT, ";"):
            end += 1
        _scrub_statement(toks, i, end, out)
        out.extend(toks[end : end + 1])
        i = end + 1
    return out


def _element(toks: list[_Tok], i: int) -> int:
    """Return the index after a placeholder element ``?`` with an optional cast, or ``-1``."""
    if i >= len(toks) or toks[i] != (_LIT, "?"):
        return -1
    if i + 2 < len(toks) and toks[i + 1][0] == _CAST and toks[i + 2][0] == _TYPE:
        return i + 3
    return i + 1


def _row(toks: list[_Tok], i: int, allow_default: bool) -> int:
    """Read ``( E, ... )`` at ``i`` (``default`` too when allowed). Return the index after ``)``, or ``-1``."""
    if i >= len(toks) or toks[i] != (_PUNCT, "("):
        return -1
    j = i + 1
    while True:
        k = _element(toks, j)
        if k < 0 and allow_default and j < len(toks) and toks[j] == (_WORD, "default"):
            k = j + 1
        if k < 0:
            return -1
        if k < len(toks) and toks[k] == (_PUNCT, ","):
            j = k + 1
            continue
        if k < len(toks) and toks[k] == (_PUNCT, ")"):
            return k + 1
        return -1


def _close_index(toks: list[_Tok]) -> list[int]:
    """For each ``(`` or ``[`` token, the index of the bracket that closes it; ``-1`` otherwise.

    A ``)`` or ``]`` closes the innermost open bracket, as in the tokenizer.
    """
    close = [-1] * len(toks)
    stack: list[int] = []
    for k, tok in enumerate(toks):
        if tok[0] != _PUNCT:
            continue
        if tok[1] in "([":
            stack.append(k)
        elif tok[1] in ")]" and stack:
            close[stack.pop()] = k
    return close


def _no_top_level_comma(toks: list[_Tok], j: int, close: list[int]) -> bool:
    """True when ``toks[j:]`` holds no comma outside the brackets it opens."""
    n = len(toks)
    while j < n:
        tok = toks[j]
        if tok == (_PUNCT, ","):
            return False
        if tok in ((_PUNCT, "("), (_PUNCT, "[")):
            if close[j] < 0:
                return True  # everything after it is inside it
            j = close[j]
        j += 1
    return True


def _read_items(
    toks: list[_Tok], i: int, close_char: str, rows: bool
) -> tuple[list[tuple[int, int]], int, bool]:
    """Read the items of a list from ``i``: elements, or rows of elements when ``rows`` is set.

    Returns the spans of the items read, the index where reading stopped, and
    whether the list closed there. Every item but a closing one is followed by a
    comma; reading stops at the first token that is not an item.
    """
    items: list[tuple[int, int]] = []
    n = len(toks)
    j = i
    while True:
        k = (
            _row(toks, j, False)
            if rows and j < n and toks[j] == (_PUNCT, "(")
            else _element(toks, j)
        )
        if k < 0 or k >= n:
            return items, j, False
        items.append((j, k))
        if toks[k] == (_PUNCT, ","):
            j = k + 1
            continue
        if toks[k] == (_PUNCT, close_char):
            return items, k, True
        items.pop()
        return items, j, False


def _read_rows(toks: list[_Tok], j: int) -> tuple[list[tuple[int, int]], int]:
    """Read ``values`` rows ``(R), (R), ...`` from ``j``.

    Returns the row spans and where the first token after the last comma sits,
    or ``-1`` when the sequence ends with a complete row.
    """
    items: list[tuple[int, int]] = []
    while (k := _row(toks, j, True)) >= 0:
        items.append((j, k))
        if k < len(toks) and toks[k] == (_PUNCT, ","):
            j = k + 1
            continue
        return items, -1
    return items, j


def _same_rows(toks: list[_Tok], items: list[tuple[int, int]]) -> bool:
    first = toks[items[0][0] : items[0][1]]
    return all(toks[a:b] == first for a, b in items[1:])


def _collapse(toks: list[_Tok], cut: bool) -> list[_Tok]:
    """Collapse ``in(..)``, ``array[..]`` and ``values`` lists (C1 to C4).

    With ``cut`` set, the input was cut at the length cap, and a list that the
    cut leaves open collapses too (C4); the text ends there.
    """
    out: list[_Tok] = []
    close = _close_index(toks) if cut else []
    n = len(toks)
    i = 0
    while i < n:
        tok = toks[i]
        opener = toks[i + 1] if i + 1 < n else None
        if (tok == (_WORD, "in") and opener == (_PUNCT, "(")) or (
            tok == (_WORD, "array") and opener == (_PUNCT, "[")
        ):
            close_char = ")" if tok[1] == "in" else "]"
            rows = tok[1] == "in" and i + 2 < n and toks[i + 2] == (_PUNCT, "(")
            items, stop, closed = _read_items(toks, i + 2, close_char, rows)
            uniform = bool(items) and (not rows or _same_rows(toks, items))
            if closed and len(items) >= 2 and uniform:
                out.extend(toks[i : i + 2])
                out.extend(toks[items[0][0] : items[0][1]])
                out.append(toks[stop])
                i = stop + 1
                continue
            if (
                cut
                and not closed
                and uniform
                and close[i + 1] < 0
                and _no_top_level_comma(toks, stop, close)
            ):
                out.extend(toks[i : i + 2])
                out.extend(toks[items[0][0] : items[0][1]])
                return out  # C4: the rest of the list is the cut
        elif tok == (_WORD, "values") and opener == (_PUNCT, "("):
            items, rest = _read_rows(toks, i + 1)
            if items and _same_rows(toks, items):
                if cut and (
                    rest == n or (rest >= 0 and toks[rest] == (_PUNCT, "(") and close[rest] < 0)
                ):
                    out.append(tok)
                    out.extend(toks[items[0][0] : items[0][1]])
                    return out  # C4: the partial row is the cut
                if (rest < 0 or rest == n) and len(items) >= 2:  # a trailing comma ends it too
                    out.append(tok)
                    out.extend(toks[items[0][0] : items[0][1]])
                    i = items[-1][1]
                    continue
        out.append(tok)
        i += 1
    return out


_NO_SPACE_AFTER: Final = frozenset({"(", "[", ".", "::"})
_NO_SPACE_BEFORE: Final = frozenset({")", "]", ",", ".", "::", ";"})


def _glued(prev: _Tok, tok: _Tok) -> bool:
    """True when no space separates ``prev`` and ``tok`` (spec 6.2, rule 4)."""
    if _DOTS in (prev, tok) or prev == tok == (_PUNCT, "."):
        return False  # `..` keeps a space on each side, and two dots never read as `..`
    if tok[0] == _CAST and prev == (_PUNCT, ":"):
        return False  # keeps `a : ::b` a fixed point
    if prev[0] in (_PUNCT, _CAST) and prev[1] in _NO_SPACE_AFTER:
        return True
    if tok[0] in (_PUNCT, _CAST) and tok[1] in _NO_SPACE_BEFORE:
        return True
    if tok[0] == _PUNCT and tok[1] in ("(", "[") and prev[0] in (_WORD, _QID, _TYPE):
        return True
    return tok == (_PUNCT, "[") and prev[1] in (")", "]")


def _render(toks: list[_Tok]) -> str:
    parts: list[str] = []
    prev: _Tok | None = None
    for tok in toks:
        if prev is not None and not _glued(prev, tok):
            parts.append(" ")
        parts.append(tok[1])
        prev = tok
    return "".join(parts)


def normalize(sql: str) -> Normalized:
    """Return the literal-free normalized text of ``sql`` (spec 6.2).

    Reads at most :data:`MAX_INPUT_CHARS` characters. The text is cut, so
    ``truncated`` is set and the text ends with :data:`TRUNCATED_SUFFIX`, when
    the input is longer, when a fail-safe replaced the rest of the input, and
    when an unterminated token ran to its end (spec 6.1, step 3).
    ``multi_statement`` is true when a ``;`` token is followed by another token.
    """
    long_input = len(sql) > MAX_INPUT_CHARS
    toks, stopped = _tokenize(sql[:MAX_INPUT_CHARS])
    toks = _scrub_set_values(_transform(toks))
    toks = _collapse(toks, cut=long_input and stopped != _FAILSAFE)
    while toks and toks[-1] == (_PUNCT, ";"):
        toks.pop()
    start = 0
    while start < len(toks) and toks[start] == (_PUNCT, ";"):
        start += 1
    toks = toks[start:]
    multi = any(t == (_PUNCT, ";") for t in toks)
    text = _UNSTORABLE_RE.sub("�", _render(toks))
    truncated = long_input or bool(stopped)
    if truncated:
        text += TRUNCATED_SUFFIX
    return Normalized(text=text, truncated=truncated, multi_statement=multi)


def statement_kind(normalized: Normalized) -> StatementKind:
    """Classify a statement from the whole first word of its normalized text (spec 6.3).

    ``select``, ``values``, ``table`` and ``with`` map to ``select`` here. The
    AST path refines that by looking for write nodes. Any other first word, and
    any multi-statement text, is ``utility``.
    """
    if normalized.multi_statement:
        return "utility"
    text = normalized.text.lstrip("(")
    m = _WORD_RE.match(text)
    word = m.group() if m else ""
    if word in ("select", "values", "table", "with"):
        return "select"
    if word == "insert":
        return "insert"
    if word == "update":
        return "update"
    if word == "delete":
        return "delete"
    if word == "merge":
        return "merge"
    return "utility"
