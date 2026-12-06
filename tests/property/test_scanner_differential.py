"""Spec 08 section 7.2, PV-17: the tokenizer against the PostgreSQL scanner.

Hypothesis glues atoms (strings in every form, numbers, placeholders,
identifiers, keywords, operators and comments) into token soup. ``pglast``
(a test-only dependency) runs the real PostgreSQL scanner over each reading of
the text: as written, and with each pyformat placeholder bound as ``$1``,
``'v'`` and `` E'v'``. Every sentinel run that the scanner places inside a
constant or a comment must be absent from the normalized text.

Sentinels are letter runs from ``QXZJWK`` and digit runs from ``789``. No
identifier, keyword or operator atom holds such a run, and every other number
uses the digits 0 to 6.
"""

from __future__ import annotations

import os
import re

import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st

from slowquery_detective.core.sqltext import normalize

if os.environ.get("CI"):
    import pglast  # CI fails when the wheel is missing.
else:
    pglast = pytest.importorskip("pglast")

scan = pglast.parser.scan
ParseError = pglast.parser.ParseError

_CONSTANTS = frozenset({"SCONST", "USCONST", "BCONST", "XCONST", "ICONST", "FCONST"})
_COMMENTS = frozenset({"SQL_COMMENT", "C_COMMENT"})
_RUN_RE = re.compile(r"[QXZJWK]{4,}|[789]{6,}", re.IGNORECASE)

letter_sentinels = st.text(alphabet="QXZJWK", min_size=4, max_size=12)
digit_sentinels = st.text(alphabet="789", min_size=6, max_size=12)
sentinels = st.one_of(letter_sentinels, digit_sentinels)
small_numbers = st.text(alphabet="0123456", min_size=1, max_size=3)

# The junk list of test_privacy.py, placed between two sentinels inside a body.
junk = st.sampled_from(
    [
        "",
        "--",
        "/*",
        "*/",
        ";",
        " ",
        "\n",
        "$$",
        "\\",
        ",",
        ")",
        "::",
        "$1",
        "'",
        "\\'",
        "''",
        "\\\\",
    ]
)
# Bodies open with a separator as often as with a sentinel, so a reading that
# ends a string early meets the separator first.
openers = st.sampled_from(["", "", " ", "'", "\\'", "\\", "$$"])


def _q(body: str) -> str:
    return body.replace("'", "''")


def _qe(body: str) -> str:
    return body.replace("\\", "\\\\").replace("'", "\\'")


@st.composite
def bodies(draw: st.DrawFn) -> str:
    parts = [draw(openers), draw(sentinels)]
    for _ in range(draw(st.integers(min_value=1, max_value=2))):
        parts.append(draw(junk))
        parts.append(draw(sentinels))
    return "".join(parts)


@st.composite
def dollar_strings(draw: st.DrawFn) -> str:
    body = draw(bodies())
    for tag in ("", "t", "q1", "é", "番"):
        if f"${tag}$" not in body:
            return f"${tag}${body}${tag}$"
    return "$zz$ $zz$"  # pragma: no cover - every tag above is in the body


@st.composite
def strings(draw: st.DrawFn) -> str:
    a = draw(bodies())
    b = draw(bodies())
    form = draw(st.integers(min_value=0, max_value=17))
    return [
        f"'{_q(a)}'",
        f"E'{_qe(a)}'",
        f"e'{_qe(a)}'",
        f"B'{_q(a)}'",
        f"X'{_q(a)}'",
        f"N'{_q(a)}'",
        f"U&'{_q(a)}'",
        f"U&'{_q(a)}' UESCAPE '!'",
        f"'{_q(a)}'\n'{_q(b)}'",
        f"'{_q(a)}' -- c\n'{_q(b)}'",
        f"E'{_qe(a)}'\n'{_qe(b)}'",
        f"E'{_qe(a)}' -- c\n'{_qe(b)}'",
        draw(dollar_strings()),
        # An E-escaped body in plain quotes: a later segment of an E string, which a
        # bound value can fuse with the segment before it. An escaped quote is where
        # the plain reading ends early.
        f"'{_qe(a)}'",
        f"'{_qe(chr(39) + a)}'",
        f"'{_qe(chr(39) + a)}'",
        f"'{_qe(a + chr(39) + b)}'",
        f"'{_qe(a + chr(39) + b)}'",
    ][form]


@st.composite
def numbers(draw: st.DrawFn) -> str:
    d = draw(digit_sentinels)
    k = draw(small_numbers)
    return draw(
        st.sampled_from(
            [
                d,
                f"{d}.{k}",
                f"{k}.{d}",
                f".{d}",
                f"{d}.",
                f"{d}e{k}",
                f"{k}.{d}E-{k}",
                f"0x{d}",
                f"0o{'7' * len(d)}",
                k,
                f"{k}.{k}",
                f".{k}",
                f"0o{k}",
            ]
        )
    )


@st.composite
def comments(draw: st.DrawFn) -> str:
    s = draw(sentinels)
    return draw(st.sampled_from([f"-- {s}\n", f"/* {s} */", f"/* a /* {s} */ b */"]))


PLACEHOLDERS = ["$1", "$22", "%s", "%s", "%(a)s", "%(a)s", ":p"]
IDENTIFIERS = [
    "a",
    "col1",
    "e",
    "b",
    "x",
    "n",
    "u",
    "s",
    '"Col"',
    'U&"d\\0061t"',
    "a$b",
    "²a",
    "番目",
]
KEYWORDS = [
    "select",
    "from",
    "where",
    "and",
    "set",
    "to",
    "as",
    "in",
    "is",
    "not",
    "null",
    "values",
]
OPERATORS = "= <> <= || ->> @> ?| ? @? - + * / % :: := : . , ( ) [ ] ;".split()  # noqa: SIM905

# Strings, numbers and placeholders are the atoms whose boundaries matter, so they
# come up more often; the empty glue is half of all glue for the same reason.
_ATOM_KINDS = [
    strings(),
    strings(),
    strings(),
    dollar_strings(),
    numbers(),
    numbers(),
    comments(),
    st.sampled_from(PLACEHOLDERS),
    st.sampled_from(PLACEHOLDERS),
    st.sampled_from(IDENTIFIERS),
    st.sampled_from(KEYWORDS),
    st.sampled_from(OPERATORS),
    st.sampled_from(OPERATORS),
]
atoms = st.sampled_from(_ATOM_KINDS).flatmap(lambda kind: kind)
glue = st.sampled_from(["", "", "", "", "", " ", "\n", "\t", "/**/", "--\n"])


@st.composite
def soups(draw: st.DrawFn) -> str:
    parts = [draw(atoms)]
    for _ in range(draw(st.integers(min_value=0, max_value=11))):
        parts.append(draw(glue))
        parts.append(draw(atoms))
    return "".join(parts)


_PYFORMAT_RE = re.compile(r"%%|%\(\w+\)s|%s")
# What a driver puts where a placeholder was: a server-side parameter, a bound
# string, and a bound string that holds a backslash (psycopg2 adds the space).
BINDINGS = ["$1", "'v'", " E'v'"]


def pyformat_reading(text: str, value: str = "$1") -> str:
    """The text Postgres sees after a pyformat driver binds every parameter as ``value``."""
    return _PYFORMAT_RE.sub(lambda m: "%" if m.group() == "%%" else value, text)


def sensitive_runs(text: str) -> set[str] | None:
    """Sentinel runs the scanner places in a constant or a comment, or ``None`` when it rejects ``text``."""
    try:
        tokens = scan(text)
    except ParseError:
        return None
    sensitive: list[str] = []
    other: list[str] = []
    pos = 0
    for tok in tokens:
        sensitive.append(text[pos : tok.start])  # the gap before the token
        piece = text[tok.start : tok.end + 1]
        (sensitive if tok.name in _CONSTANTS | _COMMENTS else other).append(piece)
        pos = tok.end + 1
    sensitive.append(text[pos:])
    runs = {m.group().lower() for piece in sensitive for m in _RUN_RE.finditer(piece)}
    others = [piece.lower() for piece in other]
    return {run for run in runs if not any(run in piece for piece in others)}


@settings(max_examples=1000, deadline=None)
@given(soups())
def test_PV_17_no_constant_or_comment_text_survives_the_scanner_reading(text: str) -> None:
    readings = {text} | {pyformat_reading(text, value) for value in BINDINGS}
    found = [runs for runs in map(sensitive_runs, readings) if runs is not None]
    assume(found)
    out = normalize(text).text.lower()
    for runs in found:
        leaked = sorted(run for run in runs if run in out)
        assert not leaked, (text, out, leaked)
