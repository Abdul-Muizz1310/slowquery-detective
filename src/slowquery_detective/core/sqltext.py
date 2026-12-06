"""Tokenizer and pre-normalizer for statement text (spec 08, sections 6.2, 6.3 and 7).

This module is the root of the privacy promise: no literal value from a
statement survives :func:`normalize`. One linear tokenizer pass reads at most
:data:`MAX_INPUT_CHARS` characters. Every literal becomes ``?``. Comments are
dropped. Unquoted words are lowercased. Lists of placeholders collapse.

Token boundaries follow the PostgreSQL scanner (spec 6.2). Two kinds of input
fail safe, so the token runs to the end of the input and becomes ``?``:

- an unterminated string, dollar quote, quoted identifier or block comment;
- a place where a driver's reading and the PostgreSQL reading disagree on
  where a string or a number starts: a number glued to ``E'``, ``%s`` glued to
  a digit, ``$`` or a string prefix, ``%(name)s`` glued to an identifier
  character, ``:name`` glued to ``$``, and a ``%s`` or ``%(name)s`` next to a
  quote-delimited string, where a value bound on the client fuses with the
  string (rules 7 and 11).

Plain strings follow ``standard_conforming_strings = on`` (rule 12). A NUL
character is whitespace: Postgres text cannot hold NUL, and the store must not
fail on one.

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

_DIGITS: Final = "0123456789"
_WS_RE = re.compile(r"[ \t\n\r\f\v\x00]+")
# A word, and the identifier a number takes as junk: a letter, ``_`` or a
# non-ASCII character (a non-ASCII digit too), then identifier characters.
_WORD_RE = re.compile(r"[A-Za-z_\u0080-\U0010ffff][A-Za-z0-9_$\u0080-\U0010ffff]*")
# The name of ``:name``: like a word, but without ``$``.
_NAME_RE = re.compile(r"[A-Za-z_\u0080-\U0010ffff][A-Za-z0-9_\u0080-\U0010ffff]*")
_NUMBER_RE = re.compile(
    r"0[xX][0-9a-fA-F_]+|0[oO][0-7_]+|0[bB][01_]+"
    r"|(?:[0-9][0-9_]*(?:\.[0-9_]*)?|\.[0-9][0-9_]*)(?:[eE][+-]?[0-9][0-9_]*)?"
)
_DIGIT_RUN_RE = re.compile(r"[0-9]*")
_E_QUOTE_RE = re.compile(r"[Ee]'")
_PREFIXED_QUOTE_RE = re.compile(r"[EeBbXxNn]'|[Uu]&'")
_STRING_START_RE = re.compile(r"'|[EeBbXxNn]'|[Uu]&'")
_DOLLAR_TAG_RE = re.compile(r"\$([A-Za-z_\u0080-\U0010ffff][A-Za-z0-9_\u0080-\U0010ffff]*)?\$")
_DOLLAR_PARAM_RE = re.compile(r"\$[0-9]+")
_PCT_NAMED_RE = re.compile(r"%\(\w+\)s")
_OP_CHARS: Final = "+-*/<>=~!@#%^&|`?"
# A run holding one of these keeps its trailing sign; otherwise the sign splits off.
_OP_SPECIAL: Final = "~!@#%^&|`?"
_IDENT_CHAR_RE = re.compile(r"[A-Za-z0-9_$\u0080-\U0010ffff]")
_INT_RE = re.compile(r"[0-9]{1,5}")  # longer integers are scrubbed (spec 6.2, rule 3)
_ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")

_Tok = tuple[str, str]  # (kind, text)

_STRING_PREFIXES: Final = frozenset("ebxn")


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


def _scan_string(s: str, i: int, backslash: bool) -> int:
    """Return the index after a quoted string and its continuations, or ``-1`` when unterminated."""
    j = _scan_quoted(s, i, "'", backslash)
    while j >= 0:
        k = _continuation(s, j)
        if k < 0:
            break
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

    Returns ``len(s)`` for a fail-safe case, so the rest of the input becomes one
    ``?``, and ``-1`` when the ``%`` is an operator character. A quote after the
    placeholder, directly or after a continuation gap, is a fail-safe case: a
    value bound on the client fuses with that string.
    """
    m = _PCT_NAMED_RE.match(s, i)
    if m:
        if _IDENT_CHAR_RE.match(s, m.end()):
            return len(s)
        end = m.end()
    elif s.startswith("%s", i):
        end = i + 2
        if _IDENT_CHAR_RE.match(s, end):
            if s[end] in _DIGITS or s[end] == "$" or _PREFIXED_QUOTE_RE.match(s, end):
                return len(s)
            return -1
    else:
        return -1
    if s.startswith("'", end) or _continuation(s, end) >= 0:
        return len(s)
    return end


def _operator_run(s: str, i: int, toks: list[_Tok]) -> int:
    """Read the operator run at ``i`` into ``toks`` and return the index after it (rules 9, 11)."""
    n = len(s)
    j = i
    chars: list[str] = []
    while j < n and s[j] in _OP_CHARS and not s.startswith(("--", "/*"), j):
        if s.startswith("%%", j):  # the pyformat escape for one percent sign
            step = 2
        elif s[j] == "%" and _percent_end(s, j) >= 0:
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
    """Return the index after the number at ``i``, or ``-1`` to fail safe (rule 7)."""
    m = _NUMBER_RE.match(s, i)
    end = m.end() if m else i + 1
    digits = _DIGIT_RUN_RE.match(s, end)
    if digits:
        end = digits.end()
    if _E_QUOTE_RE.match(s, end):  # Postgres 14 reads an E string, 15 and newer do not
        return -1
    junk = _WORD_RE.match(s, end)
    return junk.end() if junk else end


def _colon(s: str, i: int, brackets: list[str]) -> tuple[_Tok, int]:
    """Read the colon at ``i`` (spec 6.2, rule 11). Return its token and the next index."""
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
        return (_LIT, "?"), len(s)
    if brackets and brackets[-1] == "[":  # a slice separator
        return (_PUNCT, ":"), i + 1
    prev = s[i - 1] if i > 0 else ""
    if prev and (_IDENT_CHAR_RE.match(prev) or prev in "])"):
        return (_PUNCT, ":"), i + 1
    return (_LIT, "?"), m.end()


def _tokenize(s: str) -> list[_Tok]:
    """One left-to-right pass. Every literal becomes a ``_LIT`` or ``_NUM`` token."""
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
                toks.append((_LIT, "?"))
                i = n
            else:
                toks.append((_WS, " "))
                i = j
            continue
        if c == "'":
            j = _scan_string(s, i, False)
            toks.append((_LIT, "?"))
            i = n if j < 0 else j
            fuse = _fuse_points(s, i)
            continue
        if c == '"':
            j = _scan_quoted(s, i, '"', False)
            if j < 0:
                toks.append((_LIT, "?"))
                i = n
            else:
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
                toks.append((_LIT, "?"))
                i = n if close < 0 else close + len(m.group())
                continue
            toks.append((_PUNCT, "$"))
            i += 1
            continue
        if c == "%":
            end = _percent_end(s, i)
            if end >= 0:
                toks.append((_LIT, "?"))
                i = n if i in fuse else end  # a bound value fuses with the string before it
                continue
        if c == ":":
            tok, i = _colon(s, i, brackets)
            toks.append(tok)
            continue
        if c in _DIGITS or (c == "." and i + 1 < n and s[i + 1] in _DIGITS):
            end = _number_end(s, i)
            if end < 0:
                toks.append((_LIT, "?"))
                i = n
            else:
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
                toks.append((_LIT, "?"))
                i = n if j < 0 else j
                fuse = _fuse_points(s, i)
                continue
            if len(word) == 1 and low == "u" and s.startswith("&'", end):
                j = _scan_string(s, end + 1, False)
                toks.append((_LIT, "?"))
                i = n if j < 0 else j
                fuse = _fuse_points(s, i)
                continue
            if len(word) == 1 and low == "u" and s.startswith('&"', end):
                j = _scan_quoted(s, end + 1, '"', False)
                if j < 0:
                    toks.append((_LIT, "?"))
                    i = n
                else:
                    toks.append((_QID, s[i:j]))
                    i = j
                continue
            toks.append((_WORD, word.translate(_ASCII_LOWER)))
            i = end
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
    return toks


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


def _value_start(toks: list[_Tok], i: int, end: int) -> int:
    """Return where the configuration value of the statement ``toks[i:end]`` starts, else ``-1``.

    Spec 6.2, rule 10. A ``SET`` statement takes everything after its first
    ``TO`` or ``=``, or after ``TIME ZONE``. An ``ALTER`` or ``CREATE``
    statement takes everything after the ``TO``, ``=`` or ``ZONE`` of a clause
    ``SET name TO|= value`` or ``SET TIME ZONE value``.
    """
    if i >= end:
        return -1
    if toks[i] == _SET:
        j = i + 1
        if j < end and toks[j] in ((_WORD, "local"), (_WORD, "session")):
            j += 1
        if toks[j : j + 2] == _TIME_ZONE and j + 2 <= end:
            return j + 2
        for k in range(i + 1, end):
            if toks[k] in _TO_OR_EQUALS:
                return k + 1
        return -1
    if toks[i] not in ((_WORD, "alter"), (_WORD, "create")):
        return -1
    for k in range(i + 1, end):
        if toks[k] != _SET:
            continue
        if toks[k + 1 : k + 3] == _TIME_ZONE and k + 3 <= end:
            return k + 3
        name = _name_end(toks, k + 1, end)
        if name > k + 1 and name < end and toks[name] in _TO_OR_EQUALS:
            return name + 1
    return -1


def _scrub_set_values(toks: list[_Tok]) -> list[_Tok]:
    """Replace each configuration value with one ``?``, statement by statement (spec 6.2, rule 10)."""
    out: list[_Tok] = []
    n = len(toks)
    i = 0
    while i < n:
        end = i
        while end < n and toks[end] != (_PUNCT, ";"):
            end += 1
        v = _value_start(toks, i, end)
        if v >= 0:
            out.extend(toks[i:v])
            out.append((_LIT, "?"))
        else:
            out.extend(toks[i:end])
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


def _element_list(toks: list[_Tok], i: int, close: str) -> tuple[int, int, int] | None:
    """Read ``E, E, ...`` from ``i`` up to ``close``.

    Returns ``(count, end_of_first_element, index_of_close)``, or ``None`` when
    any item is not an element.
    """
    count = 0
    first_end = -1
    j = i
    while True:
        k = _element(toks, j)
        if k < 0:
            return None
        count += 1
        if first_end < 0:
            first_end = k
        if k < len(toks) and toks[k] == (_PUNCT, ","):
            j = k + 1
            continue
        if k < len(toks) and toks[k] == (_PUNCT, close):
            return count, first_end, k
        return None


def _row(toks: list[_Tok], i: int) -> int:
    """Read ``( E-or-default, ... )`` at ``i``. Return the index after ``)``, or ``-1``."""
    if i >= len(toks) or toks[i] != (_PUNCT, "("):
        return -1
    j = i + 1
    while True:
        k = _element(toks, j)
        if k < 0 and j < len(toks) and toks[j] == (_WORD, "default"):
            k = j + 1
        if k < 0:
            return -1
        if k < len(toks) and toks[k] == (_PUNCT, ","):
            j = k + 1
            continue
        if k < len(toks) and toks[k] == (_PUNCT, ")"):
            return k + 1
        return -1


def _collapse(toks: list[_Tok]) -> list[_Tok]:
    """Collapse ``in(E, E)``, ``array[E, E]`` and identical ``values`` rows (C1 to C3)."""
    out: list[_Tok] = []
    n = len(toks)
    i = 0
    while i < n:
        tok = toks[i]
        if tok == (_WORD, "in") and i + 1 < n and toks[i + 1] == (_PUNCT, "("):
            got = _element_list(toks, i + 2, ")")
            if got is not None and got[0] >= 2:
                out.extend(toks[i : i + 2])
                out.extend(toks[i + 2 : got[1]])
                out.append(toks[got[2]])
                i = got[2] + 1
                continue
        elif tok == (_WORD, "array") and i + 1 < n and toks[i + 1] == (_PUNCT, "["):
            got = _element_list(toks, i + 2, "]")
            if got is not None and got[0] >= 2:
                out.extend(toks[i : i + 2])
                out.extend(toks[i + 2 : got[1]])
                out.append(toks[got[2]])
                i = got[2] + 1
                continue
        elif tok == (_WORD, "values") and i + 1 < n and toks[i + 1] == (_PUNCT, "("):
            end = _row(toks, i + 1)
            rows = [(i + 1, end)] if end >= 0 else []
            while end >= 0 and end + 1 < n and toks[end] == (_PUNCT, ","):
                nxt = _row(toks, end + 1)
                if nxt < 0:
                    rows = []
                    break
                rows.append((end + 1, nxt))
                end = nxt
            if len(rows) >= 2:
                first = toks[rows[0][0] : rows[0][1]]
                if all(toks[a:b] == first for a, b in rows[1:]):
                    out.append(tok)
                    out.extend(first)
                    i = rows[-1][1]
                    continue
        out.append(tok)
        i += 1
    return out


_NO_SPACE_AFTER: Final = frozenset({"(", "[", ".", "::"})
_NO_SPACE_BEFORE: Final = frozenset({")", "]", ",", ".", "::", ";"})


def _render(toks: list[_Tok]) -> str:
    parts: list[str] = []
    prev: _Tok | None = None
    for tok in toks:
        text = tok[1]
        if prev is not None:
            glue = (
                (prev[1] in _NO_SPACE_AFTER and prev[0] in (_PUNCT, _CAST))
                or (
                    text in _NO_SPACE_BEFORE
                    and tok[0] in (_PUNCT, _CAST)
                    and not (
                        tok[0] == _CAST and prev == (_PUNCT, ":")
                    )  # keeps `a : ::b` a fixed point
                )
                or (text in ("(", "[") and tok[0] == _PUNCT and prev[0] in (_WORD, _QID, _TYPE))
                or (text == "[" and tok[0] == _PUNCT and prev[1] in (")", "]"))
            )
            if not glue:
                parts.append(" ")
        parts.append(text)
        prev = tok
    return "".join(parts)


def normalize(sql: str) -> Normalized:
    """Return the literal-free normalized text of ``sql`` (spec 6.2).

    Reads at most :data:`MAX_INPUT_CHARS` characters. A longer input sets
    ``truncated`` and ends the text with :data:`TRUNCATED_SUFFIX`.
    ``multi_statement`` is true when a ``;`` token is followed by another token.
    """
    truncated = len(sql) > MAX_INPUT_CHARS
    toks = _collapse(_scrub_set_values(_transform(_tokenize(sql[:MAX_INPUT_CHARS]))))
    while toks and toks[-1] == (_PUNCT, ";"):
        toks.pop()
    start = 0
    while start < len(toks) and toks[start] == (_PUNCT, ";"):
        start += 1
    toks = toks[start:]
    multi = any(t == (_PUNCT, ";") for t in toks)
    text = _render(toks)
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
