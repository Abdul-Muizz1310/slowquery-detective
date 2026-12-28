"""Spec 08 section 7.2, PV-17: the tokenizer against the PostgreSQL scanner.

Hypothesis glues atoms (strings in every form, numbers, placeholders,
identifiers, keywords, operators and comments) into token soup. ``pglast``
(a test-only dependency) runs the real PostgreSQL scanner over each reading of
the text: as written, and with each pyformat placeholder bound as ``$1``,
``'v'`` and `` E'v'``. Every sentinel run that the scanner places inside a
constant or a comment must be absent from the normalized text. The sentinel
runs of one statement are distinct, so no run can be excused by the same run
in an identifier.

Sentinels are letter runs of 4 to 12 characters from ``QXZJWK`` and digit runs
of 6 to 12 digits from ``789``. No identifier, keyword or operator atom holds
such a run, and every other number uses the digits 0 to 6. The atoms hold
markers, and each marker becomes its own sentinel once the statement is built,
so the sentinels of one statement differ from each other by construction.
"""

from __future__ import annotations

import os
import random
import re
from collections.abc import Callable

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

# Markers for sentinels; fill_sentinels() replaces each one after the statement is built.
LETTERS, DIGITS, SEVENS = "\x01", "\x02", "\x03"
_MARKER_RE = re.compile("[\x01\x02\x03]")
letter_sentinels = st.just(LETTERS)
digit_sentinels = st.just(DIGITS)
sentinels = st.sampled_from([LETTERS, DIGITS])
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
# Driver placeholders a body may hold. They are written raw, after the body is
# escaped, so ``\%s`` and ``%s\'`` reach the text as written.
# A pyformat name holds any character but ``)`` (spec 6.2.1), and a bare ``%(`` or ``)s``
# lets a placeholder start in one token and end in another.
raw_junk = st.sampled_from(
    [
        *("%s", "%(a)s", "\\%s", "%s\\'", "%%s", "$%s", "$t%s"),
        *("%()s", "%(a-b)s", "%(a\nb)s", "%(a'b)s", "$%(a b)s", "%(", ")s"),
    ]
)


def _q(body: str) -> str:
    return body.replace("'", "''")


def _qe(body: str) -> str:
    return body.replace("\\", "\\\\").replace("'", "\\'")


Body = list[tuple[str, bool]]  # pieces, and whether each is written raw


@st.composite
def bodies(draw: st.DrawFn) -> Body:
    pieces = [(draw(openers), False), (draw(sentinels), False)]
    for _ in range(draw(st.integers(min_value=1, max_value=2))):
        pieces.append((draw(raw_junk), True) if draw(st.booleans()) else (draw(junk), False))
        pieces.append((draw(sentinels), False))
    return pieces


def _body(pieces: Body, escape: Callable[[str], str] = str) -> str:
    return "".join(text if raw else escape(text) for text, raw in pieces)


@st.composite
def dollar_strings(draw: st.DrawFn) -> str:
    body = _body(draw(bodies()))
    for tag in ("", "t", "q1", "é", "番"):
        if f"${tag}$" not in body:
            return f"${tag}${body}${tag}$"
    return "$zz$ $zz$"  # pragma: no cover - every tag above is in the body


@st.composite
def strings(draw: st.DrawFn) -> str:
    pa = draw(bodies())
    pb = draw(bodies())
    a, b = _body(pa, _q), _body(pb, _q)
    ea, eb = _body(pa, _qe), _body(pb, _qe)
    form = draw(st.integers(min_value=0, max_value=17))
    return [
        f"'{a}'",
        f"E'{ea}'",
        f"e'{ea}'",
        f"B'{a}'",
        f"X'{a}'",
        f"N'{a}'",
        f"U&'{a}'",
        f"U&'{a}' UESCAPE '!'",
        f"'{a}'\n'{b}'",
        f"'{a}' -- c\n'{b}'",
        f"E'{ea}'\n'{eb}'",
        f"E'{ea}' -- c\n'{eb}'",
        draw(dollar_strings()),
        # An E-escaped body in plain quotes: a later segment of an E string, which a
        # bound value can fuse with the segment before it. An escaped quote is where
        # the plain reading ends early.
        f"'{ea}'",
        f"'\\'{ea}'",
        f"'\\'{ea}'",
        f"'{ea}\\'{eb}'",
        f"'{ea}\\'{eb}'",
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
                f"0o{SEVENS}",
                k,
                f"{k}.{k}",
                f".{k}",
                f"0o{k}",
            ]
        )
    )


@st.composite
def qualified_numbers(draw: st.DrawFn) -> str:
    """A word, ``)``, ``]`` or quoted identifier glued to ``.5`` and ``.``: the shape of finding F2."""
    head = draw(st.sampled_from(["t", ")", "]", '"Col"']))
    return f"{head}.{draw(digit_sentinels)}."


@st.composite
def comments(draw: st.DrawFn) -> str:
    s, t, raw = draw(sentinels), draw(sentinels), draw(raw_junk)
    return draw(
        st.sampled_from(
            [
                f"-- {s}\n",
                f"/* {s} */",
                f"/* a /* {s} */ b */",
                f"-- {s}{raw} {t}\n",
                f"/* {s}{raw} {t} */",
            ]
        )
    )


PLACEHOLDERS = ["$1", "$22", "%s", "%s", "%(a)s", "%(a)s", ":p"]
# Names the driver accepts though they are no word (spec 6.2.1, PV-21).
ODD_NAMES = ["%()s", "%(a-b)s", "%(a b)s", "%(a\nb)s", "%(a'b)s", '%(a"b)s', "%(a$$b)s"]
NAME_ENDS = ["%(", ")s"]  # the two ends of a placeholder, so its name can span tokens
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
    '"c%("',
    '"c)s"',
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
OPERATORS = "= <> <= || ->> @> ?| ? @? - + * / % :: := : . .. , ( ) [ ] ;".split()  # noqa: SIM905
BARE_DOLLARS = ["$", "$t"]  # a dollar sign that belongs to no word, parameter or delimiter

# Strings, numbers and placeholders are the atoms whose boundaries matter, so they
# come up more often; the empty glue is half of all glue for the same reason.
_ATOM_KINDS = [
    strings(),
    strings(),
    strings(),
    dollar_strings(),
    numbers(),
    numbers(),
    qualified_numbers(),
    comments(),
    st.sampled_from(BARE_DOLLARS),
    st.sampled_from(PLACEHOLDERS),
    st.sampled_from(PLACEHOLDERS),
    st.sampled_from(ODD_NAMES),
    st.sampled_from(NAME_ENDS),
    st.sampled_from(IDENTIFIERS),
    st.sampled_from(KEYWORDS),
    st.sampled_from(OPERATORS),
    st.sampled_from(OPERATORS),
]
atoms = st.sampled_from(_ATOM_KINDS).flatmap(lambda kind: kind)
glue = st.sampled_from(["", "", "", "", "", " ", "\n", "\t", "/**/", "--\n"])


def fill_sentinels(text: str, salt: int) -> str:
    """Replace each sentinel marker with its own sentinel, derived from ``salt``."""
    rng = random.Random(salt)

    def sentinel(m: re.Match[str]) -> str:
        if m.group() == LETTERS:
            return "".join(rng.choice("QXZJWK") for _ in range(rng.randint(4, 12)))
        alphabet = "789" if m.group() == DIGITS else "7"
        return "".join(rng.choice(alphabet) for _ in range(rng.randint(6, 12)))

    return _MARKER_RE.sub(sentinel, text)


@st.composite
def soups(draw: st.DrawFn) -> str:
    parts = [draw(atoms)]
    for _ in range(draw(st.integers(min_value=0, max_value=11))):
        parts.append(draw(glue))
        parts.append(draw(atoms))
    return fill_sentinels("".join(parts), draw(st.integers(min_value=0, max_value=2**32)))


_PYFORMAT_RE = re.compile(r"%%|%\([^)]*\)s|%s")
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
    pos = 0
    for tok in tokens:
        sensitive.append(text[pos : tok.start])  # the gap before the token
        if tok.name in _CONSTANTS | _COMMENTS:
            sensitive.append(text[tok.start : tok.end + 1])
        pos = tok.end + 1
    sensitive.append(text[pos:])
    return {m.group().lower() for piece in sensitive for m in _RUN_RE.finditer(piece)}


def distinct_runs(text: str) -> bool:
    """True when no sentinel run of ``text`` occurs inside another one.

    Then a run that the scanner places in a constant appears nowhere else in the
    statement, so nothing but a leak can put it in the normalized text.
    """
    runs = [m.group().lower() for m in _RUN_RE.finditer(text)]
    return not any(a in b for i, a in enumerate(runs) for j, b in enumerate(runs) if i != j)


@settings(max_examples=1000, deadline=None)
@given(soups())
def test_PV_17_no_constant_or_comment_text_survives_the_scanner_reading(text: str) -> None:
    assume(distinct_runs(text))
    readings = {text} | {pyformat_reading(text, value) for value in BINDINGS}
    found = [runs for runs in map(sensitive_runs, readings) if runs is not None]
    assume(found)
    out = normalize(text).text.lower()
    for runs in found:
        leaked = sorted(run for run in runs if run in out)
        assert not leaked, (text, out, leaked)
