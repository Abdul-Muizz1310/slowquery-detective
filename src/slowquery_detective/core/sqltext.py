"""Tokenizer and pre-normalizer for statement text (spec 08, sections 6.2, 6.3 and 7).

This module is the root of the privacy promise: no literal value from a
statement survives :func:`normalize`. One linear tokenizer pass reads at most
:data:`MAX_INPUT_CHARS` characters. Every literal becomes ``?``. Comments are
dropped. Unquoted words are lowercased. Lists of placeholders collapse. When
the tokenizer cannot be sure where a token ends (an unterminated string, dollar
quote, quoted identifier or block comment), the token runs to the end of the
input and becomes ``?``, so a cut never leaves literal text behind.

Pure and standard-library only (layer L1, spec 4.5). It never raises on text
input.

Two choices go beyond the table in spec 6.2:

- A run of operator characters (``+-*/<>=~!@#%^&|`` and the backtick) is one
  token, so ``a<=b`` stays ``a <= b`` and not ``a < = b``. A run stops before
  ``--`` and ``/*``.
- A NUL byte is whitespace. Postgres text cannot hold NUL, and the store must
  not fail on one.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Final, Literal

MAX_INPUT_CHARS: Final = 65_536
TRUNCATED_SUFFIX: Final = " /* truncated */"

StatementKind = Literal["select", "insert", "update", "delete", "merge", "utility"]

# Token kinds. ``ws`` covers whitespace and comments. ``lit`` is anything that
# is written as ``?`` (strings, dollar quotes, unterminated tokens, numbers,
# placeholders).
_WS = "ws"
_LIT = "lit"
_QID = "qid"
_WORD = "word"
_OP = "op"
_PUNCT = "punct"
_CAST = "cast"
_TYPE = "type"
_NUM = "num"

_WS_RE = re.compile(r"[ \t\n\r\f\v\x00]+")
_WORD_RE = re.compile(r"[A-Za-z_\u0080-\U0010ffff][A-Za-z0-9_$\u0080-\U0010ffff]*")
_NUMBER_RE = re.compile(
    r"0[xX][0-9a-fA-F_]+|0[oO][0-7_]+|0[bB][01_]+"
    r"|(?:[0-9][0-9_]*(?:\.[0-9_]*)?|\.[0-9][0-9_]*)(?:[eE][+-]?[0-9][0-9_]*)?"
)
_DOLLAR_TAG_RE = re.compile(r"\$([A-Za-z_\u0080-\U0010ffff][A-Za-z0-9_\u0080-\U0010ffff]*)?\$")
_DOLLAR_PARAM_RE = re.compile(r"\$[0-9]+")
_PCT_NAMED_RE = re.compile(r"%\(\w+\)s")
_COLON_NAME_RE = re.compile(r":[A-Za-z_\u0080-\U0010ffff][A-Za-z0-9_\u0080-\U0010ffff]*")
_OP_CHARS: Final = "+-*/<>=~!@#%^&|`"
# A run holding one of these keeps its trailing sign; otherwise the sign splits off.
_OP_SPECIAL: Final = "~!@#%^&|`?"
_IDENT_RUN_RE = re.compile(r"[A-Za-z0-9_$\u0080-\U0010ffff]*")
_IDENT_CHAR_RE = re.compile(r"[A-Za-z0-9_$\u0080-\U0010ffff]")
_INT_RE = re.compile(r"[0-9]{1,5}")  # longer integers are scrubbed (spec 6.2, rule 3)
_ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")
_FIRST_WORD_RE = re.compile(r"[a-z_]+")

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


def _continuation(s: str, j: int) -> int:
    """Return the index of the quote that continues a string ending at ``j``, or ``-1``.

    A string continues across a gap of whitespace and ``--`` comments that holds
    a newline. Block comments end the gap. The continuation keeps the first
    segment's escape mode, as the Postgres lexer does.
    """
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
    return k if newline and k < n and s[k] == "'" else -1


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


def _tokenize(s: str) -> list[_Tok]:
    """One left-to-right pass. Every literal becomes a ``_LIT`` token."""
    toks: list[_Tok] = []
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
        prev = s[i - 1] if i > 0 else ""
        if c == "%":
            m = _PCT_NAMED_RE.match(s, i)
            if m:
                toks.append((_LIT, "?"))
                i = m.end()
                continue
            if s.startswith("%s", i) and not _IDENT_CHAR_RE.match(s, i + 2):
                toks.append((_LIT, "?"))
                i += 2
                continue
        if c == ":":
            if s.startswith("::", i):
                toks.append((_CAST, "::"))
                i += 2
                continue
            m = _COLON_NAME_RE.match(s, i)
            if m and not (prev and (_IDENT_CHAR_RE.match(prev) or prev in "])")):
                toks.append((_LIT, "?"))
                i = m.end()
                continue
            toks.append((_PUNCT, ":"))
            i += 1
            continue
        if c.isdigit() and not c.isascii():
            # A non-ASCII digit never starts an identifier: fold it as number junk.
            m = _IDENT_RUN_RE.match(s, i)
            if m:
                toks.append((_NUM, m.group()))
                i = m.end()
                continue
        dot_is_qualifier = bool(toks) and (
            toks[-1][0] in (_WORD, _QID) or toks[-1] in ((_PUNCT, ")"), (_PUNCT, "]"))
        )
        if c in "0123456789" or (
            c == "." and i + 1 < n and s[i + 1] in "0123456789" and not dot_is_qualifier
        ):
            m = _NUMBER_RE.match(s, i)
            if m and m.end() > i:
                # Identifier characters glued to a number fold into it, so no
                # digit is ever written out (Postgres calls this integer_junk).
                junk = _IDENT_RUN_RE.match(s, m.end())
                end = junk.end() if junk else m.end()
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
                continue
            if len(word) == 1 and low == "u" and s.startswith("&'", end):
                j = _scan_string(s, end + 1, False)
                toks.append((_LIT, "?"))
                i = n if j < 0 else j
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
            j = i + 1
            while j < n and s[j] in _OP_CHARS and not s.startswith(("--", "/*"), j):
                j += 1
            run = s[i:j]
            if len(run) > 1 and not any(ch in _OP_SPECIAL for ch in run):
                run = run.rstrip("+-") or run[0]  # keep one character at least
            toks.append((_OP, run))
            i += len(run)
            continue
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
                is_kw = prev_words[-1:] == ["is"] or prev_words[-2:] == ["is", "not"]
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


def _set_value_start(toks: list[_Tok], i: int) -> int:
    """For ``set [local|session] name[.name] (to|=)`` at ``i``, return the first value index, else ``-1``."""
    n = len(toks)
    if i >= n or toks[i] != (_WORD, "set"):
        return -1
    starts = [i + 1]
    if i + 1 < n and toks[i + 1] in ((_WORD, "local"), (_WORD, "session")):
        starts.append(i + 2)
    for j in starts:
        while j < n and toks[j][0] in (_WORD, _QID):
            j += 1
            if j + 1 < n and toks[j] == (_PUNCT, ".") and toks[j + 1][0] in (_WORD, _QID):
                j += 1
                continue
            break
        else:
            continue
        if j > starts[0] and j < n and toks[j] in ((_WORD, "to"), (_OP, "=")):
            return j + 1
    return -1


def _scrub_set_values(toks: list[_Tok]) -> list[_Tok]:
    """Replace the value part of each ``SET name TO|= value`` statement with ``?`` (spec 6.2)."""
    out: list[_Tok] = []
    n = len(toks)
    i = 0
    at_start = True
    while i < n:
        if at_start:
            v = _set_value_start(toks, i)
            if v >= 0:
                out.extend(toks[i:v])
                out.append((_LIT, "?"))
                i = v
                while i < n and toks[i] != (_PUNCT, ";"):
                    i += 1
                at_start = False
                continue
        at_start = toks[i] == (_PUNCT, ";")
        out.append(toks[i])
        i += 1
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
                or (text in _NO_SPACE_BEFORE and tok[0] in (_PUNCT, _CAST))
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
    multi = any(t == (_PUNCT, ";") for t in toks)
    text = _render(toks)
    if truncated:
        text += TRUNCATED_SUFFIX
    return Normalized(text=text, truncated=truncated, multi_statement=multi)


def statement_kind(normalized: Normalized) -> StatementKind:
    """Classify a statement from the first word of its normalized text (spec 6.3).

    ``select``, ``values``, ``table`` and ``with`` map to ``select`` here. The
    AST path refines that by looking for write nodes. Any other first word, and
    any multi-statement text, is ``utility``.
    """
    if normalized.multi_statement:
        return "utility"
    text = normalized.text.lstrip("(")
    m = _FIRST_WORD_RE.match(text)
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
