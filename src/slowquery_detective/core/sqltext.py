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
  string, where a value bound by the driver moves a boundary; a ``%(name)s``
  whose name holds a token delimiter (spec 6.2.1), because asyncpg sends the
  name as SQL.

Plain strings follow ``standard_conforming_strings = on`` (rule 12). A NUL
character is whitespace, and the output never holds a NUL or a lone surrogate,
so the store can always encode it.

Pure and standard-library only (layer L1, spec 4.5). It never raises on text
input.
"""

from __future__ import annotations

import re
from bisect import bisect_left
from dataclasses import dataclass, field
from typing import Final, Literal

MAX_INPUT_CHARS: Final = 65_536
TRUNCATED_SUFFIX: Final = " /* truncated */"

StatementKind = Literal["select", "insert", "update", "delete", "merge", "utility"]

# Token kinds. Whitespace and comments make no token. ``lit`` is anything that
# is written as ``?`` (strings, dollar quotes, fail-safe tails, placeholders).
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
_LINE_COMMENT_RE = re.compile(r"--[^\n\r]*")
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
# ``$`` or ``$tag`` directly before a ``%``: when that ``%`` starts a driver
# placeholder, a bound ``$1`` would open or close a dollar quote.
_DOLLAR_PERCENT_RE = re.compile(rf"\$(?:{_NAME})?(?=%)")
# What starts or ends a token when the server reads a pyformat name as SQL.
_DELIMITER_RE = re.compile(r"['\"$]|--|/\*|\*/")
_LINE_BREAK_RE = re.compile(r"[\n\r]")
_OP_CHARS: Final = "+-*/<>=~!@#%^&|`?"
_OP_RUN_RE = re.compile(r"[-+*/<>=~!@#%^&|`?]+")
# A run holding one of these keeps its trailing sign; otherwise the sign splits off.
_OP_SPECIAL: Final = frozenset("~!@#%^&|`?")
_IDENT_CHAR_RE = re.compile(r"[A-Za-z0-9_$\u0080-\U0010ffff]")
_INT_RE = re.compile(r"[0-9]{1,5}")  # longer integers are scrubbed (spec 6.2, rule 3)
_ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")
# Characters the store cannot encode: NUL (inside a quoted identifier) and lone surrogates.
_UNSTORABLE_RE = re.compile("[\x00\ud800-\udfff]")

_Tok = tuple[str, str]  # (kind, text)

_STRING_PREFIXES: Final = frozenset("ebxn")
_PREFIX_LETTERS: Final = frozenset("eEbBxXnNuU")
_DOTS: Final = (_OP, "..")
_DOT: Final = (_PUNCT, ".")
_SEMI: Final = (_PUNCT, ";")

# The tokenizer dispatches on the class of a token's first character.
_C_WORD, _C_SPACE, _C_PUNCT, _C_OP, _C_DIGIT, _C_QUOTE, _C_DQUOTE = range(7)
_C_DOLLAR, _C_PERCENT, _C_COLON, _C_DOT, _C_DASH, _C_SLASH = range(7, 13)


def _char_classes() -> dict[str, int]:
    """The class of each ASCII character. Every other character starts a word."""
    classes = dict.fromkeys(map(chr, range(128)), _C_PUNCT)
    classes.update(dict.fromkeys("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_", _C_WORD))
    classes.update(dict.fromkeys(" \t\n\r\f\v\x00", _C_SPACE))
    classes.update(dict.fromkeys(_OP_CHARS, _C_OP))
    classes.update(dict.fromkeys(_DIGITS, _C_DIGIT))
    special = {"'": _C_QUOTE, '"': _C_DQUOTE, "$": _C_DOLLAR, "%": _C_PERCENT, ":": _C_COLON}
    classes.update(special | {".": _C_DOT, "-": _C_DASH, "/": _C_SLASH})
    return classes


_CHAR_CLASS: Final = _char_classes()


@dataclass(frozen=True, slots=True)
class Normalized:
    """The result of :func:`normalize`."""

    text: str
    truncated: bool
    multi_statement: bool


@dataclass(frozen=True, slots=True)
class _Driver:
    """The placeholders a pyformat driver finds in one input (spec 6.2, rule 11, and 6.2.1).

    ``moving`` holds the placeholders whose name holds a token delimiter, and
    ``broken`` those whose name holds a line break. The lists are ascending.
    """

    ends: dict[int, int] = field(default_factory=dict)  # start -> the index after it
    starts: list[int] = field(default_factory=list)
    moving: list[int] = field(default_factory=list)
    broken: list[int] = field(default_factory=list)


def _starts_within(starts: list[int], a: int, b: int) -> bool:
    """True when one of the ascending ``starts`` lies in ``[a, b)``."""
    k = bisect_left(starts, a)
    return k < len(starts) and starts[k] < b


def _driver_placeholders(s: str) -> _Driver:
    """Find every ``%s`` and ``%(name)s`` as a pyformat driver does: one pass, ``%%`` is a pair.

    A name is any run of characters but ``)``. ``close`` is the next ``)``; it is
    kept from one ``%(`` to the next, so the pass is linear (spec 6.2.1, item 1).
    """
    found = _Driver()
    close = 0
    i = s.find("%")
    while i >= 0:
        end = i + 1
        if s.startswith("%", end):
            end += 1
        elif s.startswith("s", end):
            end += 1
            found.ends[i] = end
            found.starts.append(i)
        elif s.startswith("(", end):
            if 0 <= close < end:
                close = s.find(")", end)  # -1 from here on when no `)` is left
            if close >= 0 and s.startswith("s", close + 1):
                if _DELIMITER_RE.search(s, end + 1, close):
                    found.moving.append(i)
                if _LINE_BREAK_RE.search(s, end + 1, close):
                    found.broken.append(i)
                end = close + 2
                found.ends[i] = end
                found.starts.append(i)
        i = s.find("%", end)
    return found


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


def _scan_string(s: str, i: int, backslash: bool, driver: _Driver) -> int:
    """Return the index after a quoted string and its continuations.

    Returns ``-1`` when the string is unterminated. Returns ``_FAIL`` when a
    bound value moves the end of the string: a driver placeholder in any segment
    of an ``E`` string (``backslash`` set), next to a backslash (rule 11); in any
    string, a name that holds a delimiter (spec 6.2.1).
    """
    start = i
    j = _scan_quoted(s, i, "'", backslash)
    while j >= 0:
        if backslash and _starts_within(driver.starts, i + 1, j - 1):
            return _FAIL
        k = _continuation(s, j)
        if k < 0:
            break
        i = k
        j = _scan_quoted(s, k, "'", backslash)
    return _FAIL if _starts_within(driver.moving, start, j) else j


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


def _percent_end(s: str, i: int, driver: _Driver) -> int:
    """For the ``%`` at ``i``, return where its placeholder ends (spec 6.2, rule 11).

    Returns ``_FAIL`` for a fail-safe case and ``_NONE`` when the ``%`` is an
    operator character. A quote after the placeholder, directly or after a
    continuation gap, is a fail-safe case: a value bound on the client fuses
    with that string.
    """
    end = driver.ends.get(i, _NONE)
    if end == _NONE:
        return _NONE
    named = s.startswith("(", i + 1)
    if named and _starts_within(driver.moving, i, end):
        return _FAIL  # asyncpg sends the name as SQL, and a token starts or ends in it
    if _IDENT_CHAR_RE.match(s, end):
        if named or s[end] in _DIGITS or s[end] == "$" or _PREFIXED_QUOTE_RE.match(s, end):
            return _FAIL
        return _NONE
    if s.startswith("'", end) or _continuation(s, end) >= 0:
        return _FAIL
    return end


def _operator(s: str, i: int, toks: list[_Tok], driver: _Driver) -> int:
    """Read the operator at ``i`` into ``toks`` and return the index after it (rules 9, 11)."""
    if i + 1 < len(s) and s[i + 1] in _OP_CHARS:
        return _operator_run(s, i, toks, driver)
    c = s[i]
    toks.append((_LIT, "?") if c == "?" else (_OP, c))  # a run of one character
    return i + 1


def _operator_run(s: str, i: int, toks: list[_Tok], driver: _Driver) -> int:
    """Read the operator run at ``i`` into ``toks`` and return the index after it (rules 9, 11)."""
    m = _OP_RUN_RE.match(s, i)
    run = m.group() if m else s[i]
    if "%" in run or "--" in run or "/*" in run:
        run, j = _operator_run_slow(s, i, driver)
    else:
        j = i + len(run)
    if len(run) < 2:
        toks.append((_LIT, "?") if run == "?" else (_OP, run))
    elif _OP_SPECIAL.isdisjoint(run):
        head = run.rstrip("+-") or run[0]
        toks.append((_OP, head))
        toks.extend((_OP, sign) for sign in run[len(head) :])  # one step, no rescan
    else:
        toks.append((_OP, run))
    return j


def _operator_run_slow(s: str, i: int, driver: _Driver) -> tuple[str, int]:
    """Read an operator run that holds ``%``, ``--`` or ``/*``: return its text and end.

    The run ends before ``--``, ``/*`` and a ``%`` that starts a placeholder.
    Percent signs are read in pairs, and consecutive ones are written as one.
    """
    n = len(s)
    j = i
    chars: list[str] = []
    while j < n and s[j] in _OP_CHARS and not s.startswith(("--", "/*"), j):
        if s.startswith("%%", j):  # the pyformat escape for one percent sign
            step = 2
        elif s[j] == "%" and _percent_end(s, j, driver) != _NONE:
            break
        else:
            step = 1
        if not (s[j] == "%" and chars and chars[-1] == "%"):  # consecutive percent signs: one %
            chars.append(s[j])
        j += step
    return "".join(chars), j


# Characters that end a number on the spot: no digit, letter, `_`, `$` or `.`
# can extend it, give a dot back, or start a fail-safe after it (rule 7).
_NUMBER_STOP: Final = frozenset(map(chr, range(128))) - frozenset(
    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_$."
)


def _number_end(s: str, i: int) -> int:
    """Return the index after the number at ``i``, or ``_FAIL`` (rule 7)."""
    m = _NUMBER_RE.match(s, i)
    end = m.end() if m else i + 1
    if end == len(s) or s[end] in _NUMBER_STOP:
        return end
    if s[end - 1] == "." and s.startswith(".", end):  # `N.` gives its dot back to `..`
        end -= 1
    digits = _DIGIT_RUN_RE.match(s, end)
    if digits:
        end = digits.end()
    if _E_QUOTE_RE.match(s, end):  # older scanners read an E string, newer ones do not
        return _FAIL
    newer_form = s[i : i + 2].lower() in ("0x", "0o", "0b") or "_" in s[i:end]
    if newer_form and s.startswith("$", end):
        # Older scanners read `0`, an identifier that takes the `$`, and a dollar quote.
        return _FAIL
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

    Whitespace and comments make no token. Returns the tokens and why the pass
    stopped early: ``_FAILSAFE``, ``_OPEN`` or ``""`` when it read the whole
    input. A token that runs to the end of the input is always the last token.
    """
    toks: list[_Tok] = []
    append = toks.append
    classes = _CHAR_CLASS
    word_match = _WORD_RE.match
    brackets: list[str] = []  # open ``(`` and ``[``, innermost last
    fuse = (-1, -1)  # where a placeholder would fuse with the last quote-delimited string
    driver = _driver_placeholders(s)
    moving = driver.moving
    n = len(s)
    i = 0
    while i < n:
        c = s[i]
        cls = classes.get(c, _C_WORD)
        if cls == _C_WORD:
            m = word_match(s, i)
            end = m.end() if m else i + 1
            if end == i + 1 and c in _PREFIX_LETTERS and end < n and s[end] in "'&":
                low = c.lower()
                if low in _STRING_PREFIXES and s[end] == "'":
                    j = _scan_string(s, end, low == "e", driver)
                elif low == "u" and s.startswith("&'", end):
                    j = _scan_string(s, end + 1, False, driver)
                elif low == "u" and s.startswith('&"', end):
                    j = _scan_quoted(s, end + 1, '"', False)
                    if j < 0:
                        return [*toks, (_LIT, "?")], _OPEN
                    if _starts_within(moving, i, j):
                        return [*toks, (_LIT, "?")], _FAILSAFE
                    append((_QID, s[i:j]))
                    i = j
                    continue
                else:
                    append((_WORD, low))
                    i = end
                    continue
                if j == _FAIL:
                    return [*toks, (_LIT, "?")], _FAILSAFE
                if j < 0:
                    return [*toks, (_LIT, "?")], _OPEN
                append((_LIT, "?"))
                i = j
                fuse = _fuse_points(s, i)
                continue
            word = s[i:end]
            append((_WORD, word.lower() if word.isascii() else word.translate(_ASCII_LOWER)))
            i = end
        elif cls == _C_SPACE:
            m = _WS_RE.match(s, i)
            i = m.end() if m else i + 1
        elif cls == _C_PUNCT:
            if c in "([":
                brackets.append(c)
            elif c in ")]" and brackets:
                brackets.pop()
            append((_PUNCT, c))
            i += 1
        elif cls == _C_OP:
            i = _operator(s, i, toks, driver)
        elif cls == _C_DIGIT or (cls == _C_DOT and i + 1 < n and s[i + 1] in _DIGITS):
            end = _number_end(s, i)
            if end == _FAIL:
                return [*toks, (_LIT, "?")], _FAILSAFE
            append((_NUM, s[i:end]))
            i = end
        elif cls == _C_DOT:
            if s.startswith("..", i):
                append(_DOTS)
                i += 2
            else:
                append(_DOT)
                i += 1
        elif cls == _C_QUOTE:
            j = _scan_string(s, i, False, driver)
            if j == _FAIL:
                return [*toks, (_LIT, "?")], _FAILSAFE
            if j < 0:
                return [*toks, (_LIT, "?")], _OPEN
            append((_LIT, "?"))
            i = j
            fuse = _fuse_points(s, i)
        elif cls == _C_DQUOTE:
            j = _scan_quoted(s, i, '"', False)
            if j < 0:
                return [*toks, (_LIT, "?")], _OPEN
            if _starts_within(moving, i, j):
                return [*toks, (_LIT, "?")], _FAILSAFE
            append((_QID, s[i:j]))
            i = j
        elif cls == _C_DASH:
            if s.startswith("--", i):
                m = _LINE_COMMENT_RE.match(s, i)
                j = m.end() if m else n
                if _starts_within(moving, i, j) or _starts_within(driver.broken, i, j):
                    return [*toks, (_LIT, "?")], _FAILSAFE
                i = j
            else:
                i = _operator(s, i, toks, driver)
        elif cls == _C_SLASH:
            if s.startswith("/*", i):
                j = _scan_block_comment(s, i)
                if j < 0:
                    return [*toks, (_LIT, "?")], _OPEN
                if _starts_within(moving, i, j):
                    return [*toks, (_LIT, "?")], _FAILSAFE
                i = j
            else:
                i = _operator(s, i, toks, driver)
        elif cls == _C_COLON:
            tok, i = _colon(s, i, brackets)
            if i == _FAIL:
                return [*toks, tok], _FAILSAFE
            append(tok)
        elif cls == _C_PERCENT:
            end = _percent_end(s, i, driver)
            if end == _FAIL or (end >= 0 and i in fuse):  # a bound value fuses with a string
                return [*toks, (_LIT, "?")], _FAILSAFE
            if end >= 0:
                append((_LIT, "?"))
                i = end
            else:
                i = _operator(s, i, toks, driver)
        else:  # _C_DOLLAR
            m = _DOLLAR_PARAM_RE.match(s, i)
            if m:
                append((_LIT, "?"))
                i = m.end()
                continue
            m = _DOLLAR_TAG_RE.match(s, i)
            if m:
                close = s.find(m.group(), m.end())
                if close < 0:
                    return [*toks, (_LIT, "?")], _OPEN
                if _starts_within(moving, i, close) or any(
                    p.end() in driver.ends for p in _DOLLAR_PERCENT_RE.finditer(s, m.end(), close)
                ):  # a bound $1 closes the body early
                    return [*toks, (_LIT, "?")], _FAILSAFE
                append((_LIT, "?"))
                i = close + len(m.group())
                continue
            m = _DOLLAR_PERCENT_RE.match(s, i)
            if m and m.end() in driver.ends:  # `$` + a bound $1 opens a dollar quote
                return [*toks, (_LIT, "?")], _FAILSAFE
            append((_PUNCT, "$"))
            i += 1
    return toks, ""


def _match_words(toks: list[_Tok], i: int, words: tuple[str, ...]) -> int:
    """Return the index after ``words`` read at ``i``, or ``-1``."""
    j = i + len(words)
    if j <= len(toks) and all(toks[i + k] == (_WORD, w) for k, w in enumerate(words)):
        return j
    return -1


_TYPE_SUFFIXES: Final = (
    ("with", "time", "zone"),
    ("without", "time", "zone"),
    ("precision",),
    ("varying",),
)
_SUFFIX_WORDS: Final = frozenset(suffix[0] for suffix in _TYPE_SUFFIXES)


def _int_list(toks: list[_Tok], i: int) -> tuple[str, int] | None:
    """Read ``( int, int, ... )`` at ``i``. Return its text and the next index."""
    n = len(toks)
    if i >= n or toks[i] != (_PUNCT, "("):
        return None
    j = i + 1
    ints: list[str] = []
    while True:
        if j >= n or toks[j][0] != _NUM or not _INT_RE.fullmatch(toks[j][1]):
            return None
        ints.append(toks[j][1])
        j += 1
        if j >= n:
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
    n = len(toks)
    if i >= n or toks[i][0] not in (_WORD, _QID):
        return None
    parts = [toks[i][1]]
    j = i + 1
    while j + 1 < n and toks[j] == _DOT and toks[j + 1][0] in (_WORD, _QID):  # qualified name
        parts.append("." + toks[j + 1][1])
        j += 2
    text = "".join(parts)
    seen_list = False
    while True:
        advanced = False
        if j < n and toks[j][1] in _SUFFIX_WORDS:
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
    while j < n and toks[j] == (_PUNCT, "["):  # array brackets with optional integers
        k = j + 1
        dim = ""
        if k < n and toks[k][0] == _NUM and _INT_RE.fullmatch(toks[k][1]):
            dim = toks[k][1]
            k += 1
        if k < n and toks[k] == (_PUNCT, "]"):
            text += "[" + dim + "]"
            j = k + 1
        else:
            break
    return text, j


_BOOL_NULL: Final = frozenset({"true", "false", "null"})


def _transform(toks: list[_Tok]) -> list[_Tok]:
    """Apply the boolean, null and type-modifier rules (spec 6.2, rules 2 and 3)."""
    out: list[_Tok] = []
    append = out.append
    parens: list[bool] = []  # True for the parenthesis of ``cast(``
    w1 = w2 = ""  # the last two words in a row, for ``is``, ``is not`` and ``not``
    n = len(toks)
    i = 0
    while i < n:
        tok = toks[i]
        kind, text = tok
        if kind == _WORD:
            if text in _BOOL_NULL:
                keep = (
                    w1 == "is" or (w2 == "is" and w1 == "not") or (text == "null" and w1 == "not")
                )
                append(tok if keep else (_LIT, "?"))
            elif text == "as" and parens and parens[-1]:
                append(tok)
                got = _read_type(toks, i + 1)
                if got is not None:
                    append((_TYPE, got[0]))
                    i = got[1]
                else:
                    i += 1
                w1 = w2 = ""
                continue
            else:
                append(tok)
            w2, w1 = w1, text
            i += 1
            continue
        w1 = w2 = ""
        if kind == _CAST:
            append(tok)
            got = _read_type(toks, i + 1)
            if got is not None:
                append((_TYPE, got[0]))
                i = got[1]
            else:
                i += 1
            continue
        if kind == _NUM:
            append((_LIT, "?"))
        else:
            if tok == (_PUNCT, "("):
                parens.append(bool(out) and out[-1] == (_WORD, "cast"))
            elif tok == (_PUNCT, ")") and parens:
                parens.pop()
            append(tok)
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


def _scrub_statement(toks: list[_Tok], i: int, end: int, out: list[_Tok]) -> int:
    """Copy the statement ``toks[i:end]`` to ``out`` with its configuration values as ``?`` (rule 10).

    Returns where the next statement starts: ``end``, or the index after ``BEGIN
    ATOMIC``, because the body's first statement is read as its own (spec 6.2.1).
    """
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
        return _scrub_routine(toks, i, i + after_name, end, out)
    if v >= 0:
        out.extend(toks[i:v])
        out.append((_LIT, "?"))
    else:
        out.extend(toks[i:end])
    return end


def _scrub_routine(toks: list[_Tok], i: int, start: int, end: int, out: list[_Tok]) -> int:
    """Copy a routine statement, each ``SET`` clause value written as one ``?`` (rule 10).

    A clause counts only at parenthesis depth 0, and the search stops at
    ``BEGIN ATOMIC`` at depth 0. After a value the next token must end the
    statement or be a routine-option word; otherwise the value did not end
    where it seemed to, and the rest of the statement becomes the value (fail
    closed). Returns the index after ``BEGIN ATOMIC``, else ``end``.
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
                end = k + 2
                break
            if tok == _SET:
                v, time_zone = _clause_value(toks, k, end)
                if v >= 0:
                    value_end = _list_value_end(toks, v, end, time_zone)
                    out.extend(toks[copied:v])
                    out.append((_LIT, "?"))
                    nxt = toks[value_end] if value_end < end else None
                    if nxt is not None and not (nxt[0] == _WORD and nxt[1] in _ROUTINE_OPTIONS):
                        return end  # fail closed: the rest of the statement joins the value
                    copied = k = value_end
                    continue
        k += 1
    out.extend(toks[copied:end])
    return end


def _scrub_set_values(toks: list[_Tok]) -> list[_Tok]:
    """Replace each configuration value with one ``?``, statement by statement (spec 6.2, rule 10)."""
    if _SET not in toks:  # every clause and SET statement holds the word `set`
        return toks
    out: list[_Tok] = []
    n = len(toks)
    i = 0
    while i < n:
        try:
            end = toks.index(_SEMI, i)
        except ValueError:
            end = n
        while i < end:
            i = _scrub_statement(toks, i, end, out)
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


_COLLAPSE_HEADS: Final = frozenset({"in", "array", "values"})


def _collapse(toks: list[_Tok], cut: bool) -> list[_Tok]:
    """Collapse ``in(..)``, ``array[..]`` and ``values`` lists (C1 to C4).

    With ``cut`` set, the input was cut at the length cap, and a list that the
    cut leaves open collapses too (C4); the text ends there. The cut falls inside
    a list only when nothing after its last complete item is a comma at the
    list's own depth or a ``;``: a ``;`` ends the statement, so a list that is
    still open there was never closed (spec 6.2.1, item 2).
    """
    heads = [k for k, (kind, text) in enumerate(toks) if text in _COLLAPSE_HEADS and kind == _WORD]
    if not heads:
        return toks
    out: list[_Tok] = []
    close = _close_index(toks) if cut else []
    last_semi = max((k for k, tok in enumerate(toks) if tok == _SEMI), default=-1) if cut else -1
    n = len(toks)
    i = 0  # toks[:i] are done
    for h in heads:
        if h < i:
            continue
        out.extend(toks[i:h])
        i = h
        tok = toks[h]
        opener = toks[h + 1] if h + 1 < n else None
        if (tok == (_WORD, "in") and opener == (_PUNCT, "(")) or (
            tok == (_WORD, "array") and opener == (_PUNCT, "[")
        ):
            close_char = ")" if tok[1] == "in" else "]"
            rows = tok[1] == "in" and h + 2 < n and toks[h + 2] == (_PUNCT, "(")
            items, stop, closed = _read_items(toks, h + 2, close_char, rows)
            uniform = bool(items) and (not rows or _same_rows(toks, items))
            if closed and len(items) >= 2 and uniform:
                out.extend(toks[h : h + 2])
                out.extend(toks[items[0][0] : items[0][1]])
                out.append(toks[stop])
                i = stop + 1
                continue
            if (
                cut
                and not closed
                and uniform
                and close[h + 1] < 0
                and last_semi < stop
                and _no_top_level_comma(toks, stop, close)
            ):
                out.extend(toks[h : h + 2])
                out.extend(toks[items[0][0] : items[0][1]])
                return out  # C4: the rest of the list is the cut
        elif tok == (_WORD, "values") and opener == (_PUNCT, "("):
            items, rest = _read_rows(toks, h + 1)
            if items and _same_rows(toks, items):
                if (
                    cut
                    and last_semi < rest
                    and (rest == n or (toks[rest] == (_PUNCT, "(") and close[rest] < 0))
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
        i = h + 1
    out.extend(toks[i:])
    return out


# Spacing (spec 6.2, rule 4). Each of these texts belongs to one token kind only
# (`(`, `[`, `.`, `)`, `]`, `,`, `;` and `:` to punctuation, `::` to the cast,
# `..` to the range dots), so the rules can test the text alone.
_NO_SPACE_AFTER: Final = frozenset({"(", "[", ".", "::"})
_NO_SPACE_BEFORE: Final = frozenset({")", "]", ",", ".", "::", ";"})
_NAME_KINDS: Final = frozenset({_WORD, _QID, _TYPE})


def _render(toks: list[_Tok]) -> str:
    if not toks:
        return ""
    parts = [toks[0][1]]
    append = parts.append
    prev_kind, prev = toks[0]
    for kind, text in toks[1:]:
        if text == ".." or prev == ".." or (text == "." and prev == "."):
            append(" ")  # `..` keeps a space on each side, and two dots never read as `..`
        elif text == "::" and prev == ":":
            append(" ")  # keeps `a : ::b` a fixed point
        elif not (
            prev in _NO_SPACE_AFTER
            or text in _NO_SPACE_BEFORE
            or (text in ("(", "[") and kind == _PUNCT and prev_kind in _NAME_KINDS)
            or (text == "[" and kind == _PUNCT and prev in (")", "]"))
        ):
            append(" ")
        append(text)
        prev_kind, prev = kind, text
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
    end = len(toks)
    while end and toks[end - 1] == _SEMI:
        end -= 1
    start = 0
    while start < end and toks[start] == _SEMI:
        start += 1
    if start or end < len(toks):
        toks = toks[start:end]
    multi = _SEMI in toks
    text = _render(toks)
    if "\x00" in text or not text.isascii():
        text = _UNSTORABLE_RE.sub("�", text)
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
