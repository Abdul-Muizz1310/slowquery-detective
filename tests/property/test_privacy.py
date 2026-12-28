"""Spec 08 section 7.2: PV-05 (hostile shapes), PV-08, PV-09, PV-10, PV-11 and PV-20.

Every property runs at least 200 examples. A literal is a sentinel of at least
four characters from an alphabet no template word can contain, so a substring
check is exact.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, cast

import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from slowquery_detective.buffer import RingBuffer
from slowquery_detective.core.fingerprint import clear_caches, fingerprint
from slowquery_detective.core.rules import default_rules
from slowquery_detective.core.scrub import scrub_plan
from slowquery_detective.core.sqltext import normalize
from slowquery_detective.explain import ExplainWorker
from slowquery_detective.hooks import Observation, attach, detach
from tests import route_checks
from tests.unit.test_explain_worker import HOST, FakeEngine

EXAMPLES = 300

# The sentinel alphabet holds letters no template identifier or keyword uses.
_ALPHABET = "QXZJWK"
sentinels = st.text(alphabet=_ALPHABET, min_size=4, max_size=12)
# Junk that tries to confuse a tokenizer, placed between two sentinels inside a literal.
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


def _q(body: str) -> str:
    return body.replace("'", "''")


def _qe(body: str) -> str:
    """Escape for an E string: backslash first, then the quote."""
    return body.replace("\\", "\\\\").replace("'", "\\'")


def _dollar(body: str) -> str:
    return f"$${body}$$" if "$$" not in body else f"$q${body}$q$"


_FORMS: list[Callable[[str], str]] = [
    lambda b: f"'{_q(b)}'",
    lambda b: f"E'{_qe(b)}'",
    lambda b: f"e'{_qe(b)}'",
    lambda b: f"E'{_qe(b)}'\n'{_qe(b)}'",
    lambda b: f"E'x' -- c\n'{_qe(b)}'",
    lambda b: f"'{_q(b)}'\n'{_q(b)}'",
    lambda b: f"B'{_q(b)}'",
    lambda b: f"X'{_q(b)}'",
    lambda b: f"N'{_q(b)}'",
    lambda b: f"U&'{_q(b)}'",
    _dollar,
    lambda b: f"$tag${b}$tag$",
    lambda b: f"'{_q(b)}'::text",
    lambda b: f"CAST('{_q(b)}' AS varchar(10))",
    lambda b: f"ARRAY['{_q(b)}', '{_q(b)}']",
]


@st.composite
def literals(draw: st.DrawFn) -> tuple[str, str]:
    """Return ``(sql_text, sentinel)`` for one literal in a random lexical form."""
    s1 = draw(sentinels)
    body = f"{s1}{draw(junk)}{draw(sentinels)}"
    return draw(st.sampled_from(_FORMS))(body), s1


DML_TEMPLATES = [
    "SELECT a FROM t WHERE b = {} AND c IN (1, 2)",
    "INSERT INTO t (a, b) VALUES ({}, 1), ({}, 2)",
    "UPDATE t SET a = {} WHERE id = 7",
    "DELETE FROM t WHERE a = {}",
    "SELECT date_trunc({}, c), doc ->> {} FROM t",
    "WITH w AS (SELECT {} AS a) SELECT a FROM w",
]
UTILITY_TEMPLATES = [
    "CALL charge({}, 1)",
    "DO {}",
    "ALTER ROLE app WITH PASSWORD {}",
    "CREATE ROLE r LOGIN PASSWORD {}",
    "COPY t FROM {}",
    "SET x = {}",
    "PREPARE p AS SELECT {}",
    "EXECUTE p({})",
    "COMMENT ON TABLE t IS {}",
]


# Unquoted configuration values: the value is a bare word (spec 6.2, rule 10).
CONFIG_TEMPLATES = [
    "SET x = {}",
    "SET LOCAL a.b TO {}",
    "SET TIME ZONE {}",
    "ALTER ROLE r SET a.b = {}",
    "ALTER DATABASE d SET a.b TO {}",
    "ALTER SYSTEM SET a.b = {}",
    "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET a.b = {} AS 'select 1'",
    "CREATE FUNCTION f(return int) RETURNS int LANGUAGE sql SET a.b = {} AS 'select 1'",
    "ALTER FUNCTION f() SET a.b = {} zq_tail",
]


@st.composite
def literal_statements(draw: st.DrawFn) -> tuple[str, str]:
    literal, sentinel = draw(literals())
    template = draw(st.sampled_from(DML_TEMPLATES + UTILITY_TEMPLATES))
    return template.replace("{}", literal), sentinel


@st.composite
def config_statements(draw: st.DrawFn) -> tuple[str, str]:
    word = draw(sentinels)
    return draw(st.sampled_from(CONFIG_TEMPLATES)).replace("{}", word), word


statements = st.one_of(literal_statements(), config_statements())


# --------------------------------------------------------------------------
# PV-08: no literal in the canonical text
# --------------------------------------------------------------------------


@settings(max_examples=EXAMPLES, deadline=None)
@given(statements)
def test_PV_08_no_literal_in_the_normalized_text(case: tuple[str, str]) -> None:
    sql, sentinel = case
    assert sentinel.lower() not in normalize(sql).text.lower()


@settings(max_examples=EXAMPLES, deadline=None)
@given(statements)
def test_PV_08_no_literal_in_the_canonical_text(case: tuple[str, str]) -> None:
    sql, sentinel = case
    assert sentinel.lower() not in fingerprint(sql).canonical_sql.lower()


@settings(max_examples=EXAMPLES, deadline=None)
@given(st.text(max_size=300), sentinels)
def test_PV_08_a_literal_followed_by_arbitrary_text_never_leaks(tail: str, sentinel: str) -> None:
    """The sentinel sits inside a string that the arbitrary tail may try to close."""
    sql = f"SELECT a FROM t WHERE b = '{sentinel}' || '{tail.replace(chr(39), chr(39) * 2)}'"
    assert sentinel.lower() not in normalize(sql).text.lower()


@settings(max_examples=EXAMPLES, deadline=None)
@given(st.text(max_size=200))
def test_PV_08_normalize_never_raises_and_is_idempotent_on_its_output(text: str) -> None:
    once = normalize(text)
    assert once.text == normalize(once.text).text or "/* truncated */" in once.text


# Any code point, surrogates included, with quotes, NUL and lone surrogates up front.
# A list keeps the weights of one_of; st.text() would merge the two alphabets.
_any_char = st.one_of(
    st.characters(exclude_categories=()), st.sampled_from(['"', "\x00", "\ud800", "\udc80"])
)


@settings(max_examples=EXAMPLES, deadline=None)
@given(st.lists(_any_char, max_size=200).map("".join))
def test_PV_20_the_output_always_encodes_and_holds_no_nul(text: str) -> None:
    out = normalize(text).text
    out.encode("utf-8")
    assert "\x00" not in out


@settings(max_examples=EXAMPLES, deadline=None)
@given(literals(), st.sampled_from(["987654", "7", "e987654", "x987654", "_987654"]))
def test_PV_08_nothing_adjacent_to_a_literal_survives(case: tuple[str, str], tail: str) -> None:
    """A digit or word glued to the end of a literal is not emitted as a digit."""
    literal, sentinel = case
    assume(not literal.endswith("::text"))  # the tail would extend the type name, an identifier
    text = normalize(f"SELECT {literal}{tail}").text.lower()
    assert sentinel.lower() not in text
    if tail[0].isdigit():  # a word glued to a literal is an identifier and may hold digits
        assert "987654" not in text, text


# --------------------------------------------------------------------------
# Review Focus 1: the shapes the tokenizer has not seen, as explicit examples
# --------------------------------------------------------------------------

S = "QXZJsecret"
REVIEW_FOCUS_SHAPES = [
    "SELECT $$SNTcf$$987654",
    "SELECT $t$SNTcg$t$987654",
    "SELECT 0b1987654",
    "SELECT 0o7987654",
    "SELECT %(nm)s987654",
    "SELECT 1e5e987654",
    "SET app.token TO QXZJsecret",
    "SET LOCAL app.token = QXZJsecret",
    "SELECT x::varchar(4111111111111111)",
    f"SELECT E'a'\n'{S[:4]}ar\\'{S}'",
    f"SELECT E'a' -- c\n'{S[:4]}ar\\'{S}'",
    f"SELECT E'a'\n'x\\\\'\n'{S}'",
    f"SELECT $${S}$$",
    f"SELECT $a1${S}$a1$, $_${S}$_$",
    f"SELECT $outer$ $inner$ {S} $inner$ $outer$",
    f"SELECT E'{S}\\'{S}'",
    f"SELECT E'{S}\\\\' || '{S}'",
    f"SELECT U&'{S}\\0041'",
    f"SELECT U&'{S}' UESCAPE '!'",
    f"SELECT 'a' /* /* nested {S} */ {S} */ '{S}'",
    f"SELECT 1 -- {S}\n, '{S}'",
    f"SELECT \"id'x\", '{S}'",
    f'SELECT "id""x", \'{S}\'',
    f"SELECT '{S}'::varchar(10)",
    f"SELECT ARRAY['{S}', 2]::text[]",
    f"SELECT x::numeric(1, '{S}')",
    f"SELECT CAST('{S}' AS text), CAST('{S}' AS \"T'x\")",
    f"SELECT '{S}",
    f"SELECT $${S}",
    f"SELECT $t${S}$u$",
    f"SELECT /* {S}",
    f"SELECT '{S}'\x00'{S}'",
    f"SELECT '{S}' 'b'",
    f"SELECT 'a'\r\n'{S}'",
    f"SELECT {'(' * 50}'{S}'{')' * 50}",
    "SELECT '" + "x" * 70_000 + f"{S}'",
    "SELECT " + "a, " * 30_000 + f"'{S}'",
]


@pytest.mark.parametrize("sql", REVIEW_FOCUS_SHAPES)
def test_PV_05_review_focus_shapes_leave_no_literal(sql: str) -> None:
    text = normalize(sql).text
    assert "secret" not in text.lower()
    assert "xxxx" not in text
    assert "987654" not in text
    assert "4111" not in text


# --------------------------------------------------------------------------
# PV-09: no log record holds a literal
# --------------------------------------------------------------------------


class _Capture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.text: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.text.append(self.format(record))
        self.text.append(record.getMessage())
        self.text.extend(str(a) for a in (record.args or ()))


@contextmanager
def _all_loggers_debug() -> Iterator[_Capture]:
    handler = _Capture()
    root = logging.getLogger()
    loggers = [root] + [lg for lg in map(logging.getLogger, list(logging.root.manager.loggerDict))]
    saved = [(lg, lg.level) for lg in loggers]
    for lg, _ in saved:
        lg.setLevel(logging.DEBUG)
    root.addHandler(handler)
    try:
        yield handler
    finally:
        root.removeHandler(handler)
        for lg, level in saved:
            lg.setLevel(level)


@settings(max_examples=EXAMPLES, deadline=None)
@given(statements)
def test_PV_09_no_log_record_holds_a_literal(case: tuple[str, str]) -> None:
    sql, sentinel = case
    clear_caches()
    with _all_loggers_debug() as handler:
        fingerprint(sql)
    assert [t for t in handler.text if sentinel.lower() in t.lower()] == []


@settings(max_examples=EXAMPLES, deadline=None)
@given(statements, st.booleans(), st.booleans())
def test_PV_09_the_hook_path_logs_no_literal(
    case: tuple[str, str], failing_callback: bool, statement_failed: bool
) -> None:
    """The listeners SQLAlchemy calls, with a statement that ran or raised, and a callback that raises."""
    sql, sentinel = case
    clear_caches()
    seen: list[Observation] = []

    def on_record(observation: Observation) -> None:
        seen.append(observation)
        if failing_callback:
            raise RuntimeError("the runtime failed")

    engine = create_engine("sqlite://")
    attach(engine, RingBuffer(), on_record=on_record)
    context = SimpleNamespace(executemany=False)
    try:
        with _all_loggers_debug() as handler:
            engine.dispatch.before_cursor_execute(None, None, sql, (), context, False)
            if statement_failed:
                failure = SimpleNamespace(execution_context=context, statement=sql, parameters=())
                engine.dialect.dispatch.handle_error(failure)
            else:
                engine.dispatch.after_cursor_execute(None, None, sql, (), context, False)
    finally:
        detach(engine)
    [observation] = seen
    assert sentinel.lower() not in observation.fingerprint.canonical_sql.lower()
    assert [t for t in handler.text if sentinel.lower() in t.lower()] == []


# --------------------------------------------------------------------------
# PV-10: what the routes serve
# --------------------------------------------------------------------------


async def _every_response(cases: list[tuple[str, str]]) -> list[str]:
    """Record the statements as slow reads of one request, explain them, and read each route."""
    engine = create_async_engine("sqlite+aiosqlite://")
    app, detective = route_checks.host(engine)
    runtime = detective._runtime
    assert runtime is not None
    [(_, sentinel), *_] = cases
    plan = {
        "Plan": {
            "Node Type": "Seq Scan",
            "Relation Name": "orders",
            "Total Cost": 9.0,
            "Filter": f"(note = '{sentinel}'::text)",
            "Output": [f"'{sentinel}'::text"],
        }
    }
    runtime.worker = ExplainWorker(
        HOST,
        runtime.store,
        default_rules(),
        None,
        service="one",
        engine_factory=lambda *_: cast(AsyncEngine, FakeEngine([plan])),
    )
    bodies = []
    async with route_checks.client(app) as c:
        for sql, _ in cases:
            for _ in range(10):  # so the N+1 rule has something to say
                runtime.observe(Observation(fingerprint(sql), 500.0, sql, (sentinel,), False, "R"))
        await detective.flush()
        await runtime.worker.process_pending()
        paths = ["/v1/queries", "/v1/requests/R", "/v1/status", "/queries", "/queries?request_id=R"]
        listing = await c.get("/_slowquery/v1/queries")
        for row in listing.json()["items"]:
            paths += [f"/v1/queries/{row['id']}", f"/queries/{row['id']}"]
        assert len(paths) > 5
        for path in paths:
            response = await c.get(f"/_slowquery{path}")
            assert response.status_code == 200, path
            bodies.append(response.text)
    await engine.dispose()
    return bodies


@settings(max_examples=200, deadline=None)
@given(st.lists(statements, min_size=1, max_size=3))
def test_PV_10_no_route_serves_a_literal(cases: list[tuple[str, str]]) -> None:
    clear_caches()
    bodies = asyncio.run(_every_response(cases))
    for _, sentinel in cases:
        assert [body for body in bodies if sentinel.lower() in body.lower()] == []


# --------------------------------------------------------------------------
# PV-11: scrub_plan on every condition key
# --------------------------------------------------------------------------

CONDITION_KEYS = [
    "Filter",
    "Index Cond",
    "Recheck Cond",
    "Join Filter",
    "Hash Cond",
    "Merge Cond",
    "One-Time Filter",
    "Sort Key",
    "Output",
    "Group Key",
    "Cache Key",
]
LIST_KEYS = {"Sort Key", "Output", "Group Key", "Cache Key"}


@settings(max_examples=EXAMPLES, deadline=None)
@given(
    st.sampled_from(CONDITION_KEYS),
    # EXPLAIN renders strings as '...'::type, never with dollar quotes.
    st.sampled_from(["'{}'::text", "E'{}'", "'{}'", "ANY (ARRAY['{}'::text])"]),
    sentinels,
    st.integers(min_value=1, max_value=10**6),
)
def test_PV_11_scrub_plan_hides_literals_and_keeps_structure(
    key: str, form: str, sentinel: str, rows: int
) -> None:
    condition = f"(col = {form.format(sentinel)})"
    value: Any = [condition] if key in LIST_KEYS else condition
    plan: dict[str, Any] = {
        "Plan": {
            "Node Type": "Seq Scan",
            "Relation Name": "orders",
            "Plan Rows": rows,
            "Total Cost": 12.5,
            key: value,
        }
    }
    scrubbed = scrub_plan(plan)
    assert sentinel not in json.dumps(scrubbed)
    assert scrubbed["Plan"]["Node Type"] == "Seq Scan"
    assert scrubbed["Plan"]["Relation Name"] == "orders"
    assert scrubbed["Plan"]["Plan Rows"] == rows
    assert scrubbed["Plan"]["Total Cost"] == 12.5
