"""Spec 08 sections 6.2, 6.3 and 7: the tokenizer, keyword form and quiet parsing.

Cases PV-01 to PV-07 and PV-16. PV-04 asserts the statement kind here; the spy
form (zero sqlglot calls) belongs to the fingerprint rewrite of Task 4.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator

import pytest
import sqlglot

from slowquery_detective.core.fingerprint import fingerprint, quiet_parse
from slowquery_detective.core.sqltext import (
    MAX_INPUT_CHARS,
    TRUNCATED_SUFFIX,
    normalize,
    statement_kind,
)


def norm(sql: str) -> str:
    return normalize(sql).text


# --------------------------------------------------------------------------
# PV-01 to PV-03: keyword form
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "expected", "secret"),
    [
        (
            "ALTER ROLE app WITH PASSWORD 'hunter2-secret'",
            "alter role app with password ?",
            "hunter2",
        ),
        ("CREATE ROLE x PASSWORD 'pw-secret'", "create role x password ?", "pw-secret"),
        (
            "CREATE USER y WITH ENCRYPTED PASSWORD 'pw-secret'",
            "create user y with encrypted password ?",
            "pw-secret",
        ),
    ],
)
def test_PV_01_role_passwords_lose_the_literal(sql: str, expected: str, secret: str) -> None:
    got = normalize(sql)
    assert got.text == expected
    assert secret not in got.text
    assert statement_kind(got) == "utility"


def test_PV_02_call_and_do_keep_keywords_and_lose_literals() -> None:
    call = norm("CALL charge_card('4111111111111111', 'tok_live_secret')")
    assert call == "call charge_card(?, ?)"
    assert norm("DO $$ BEGIN PERFORM f('sk-live-xyz'); END $$") == "do ?"
    assert norm("DO $body$ BEGIN PERFORM f('sk-live-xyz'); END $body$") == "do ?"


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ("VACUUM ANALYZE orders", "VACUUM ANALYZE users"),
        ("CALL refresh_a()", "CALL refresh_b()"),
        ("REFRESH MATERIALIZED VIEW mv_a", "REFRESH MATERIALIZED VIEW mv_b"),
    ],
)
def test_PV_03_object_names_stay_so_texts_differ(a: str, b: str) -> None:
    assert norm(a) != norm(b)


UTILITY_CORPUS = [
    "VACUUM ANALYZE orders",
    "CALL refresh_a()",
    "REFRESH MATERIALIZED VIEW mv_a",
    "DO $$ BEGIN NULL; END $$",
    "SET x = 'value'",
    "SHOW search_path",
    "ALTER ROLE app WITH PASSWORD 'pw'",
    "CREATE ROLE r LOGIN PASSWORD 'pw'",
    "COPY t FROM '/tmp/in.csv'",
    "COPY t TO STDOUT",
    "PREPARE p AS SELECT 1",
    "EXECUTE p('v')",
    "COMMENT ON TABLE t IS 'note'",
    "GRANT SELECT ON t TO app",
    "CREATE INDEX i ON t (a)",
    "DROP TABLE t",
    "TRUNCATE t",
    "BEGIN",
    "COMMIT",
    "SELECT 1; SELECT 2",
]


def test_PV_04_twenty_utility_statements_take_the_keyword_kind() -> None:
    assert len(UTILITY_CORPUS) == 20
    for sql in UTILITY_CORPUS:
        assert statement_kind(normalize(sql)) == "utility", sql


# --------------------------------------------------------------------------
# PV-05: every literal form disappears
# --------------------------------------------------------------------------

SECRET = "ZQXsecret"

LITERAL_FORMS = [
    f"'{SECRET}'",
    f"'it''s {SECRET}'",
    f"E'a\\'{SECRET}'",
    f"E'{SECRET}\\\\'",
    f"B'{SECRET}'",
    f"X'{SECRET}'",
    f"N'{SECRET}'",
    f"U&'{SECRET}'",
    f"u&'{SECRET}'",
    f"e'{SECRET}'",
    f"$${SECRET}$$",
    f"$t${SECRET}$t$",
    f"$_t1${SECRET} $$ '$_t1$",
    f"'{SECRET}'\n'{SECRET}'",
    f"'{SECRET}' -- c\n '{SECRET}'",
    f"'{SECRET}' /* c */ '{SECRET}'",
    f"'{SECRET}--/*'",
    "0x1F",
    "1_000",
    "1e5",
    "1.5E-3",
    ".5",
    "0b101",
    "0o17",
    f"ARRAY['{SECRET}', '{SECRET}']",
    f"'{SECRET}'::text",
    f"CAST('{SECRET}' AS varchar(10))",
]


@pytest.mark.parametrize("literal", LITERAL_FORMS)
def test_PV_05_no_literal_form_survives(literal: str) -> None:
    for template in (
        "SELECT a FROM t WHERE b = {0} AND c = 1",
        "INSERT INTO t (a, b) VALUES ({0}, {0})",
        "UPDATE t SET a = {0} WHERE id = 7",
        "DELETE FROM t WHERE a IN ({0}, {0})",
        "CALL p({0})",
        "SET x = {0}",
    ):
        text = norm(template.format(literal)).lower()
        assert SECRET.lower() not in text
        assert "zqx" not in text
        for fragment in ("1f", "1_000", "1e5", "0b101", "0o17", "1.5", "e-3", ".5"):
            assert fragment not in text


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT a FROM t WHERE b = 'x' AND c = E'a\\'b'", "select a from t where b = ? and c = ?"),
        ("SELECT 'a'\n'b'", "select ?"),
        ("SELECT 'a' 'b'", "select ? ?"),
        ("SELECT 0x1F, 1_000, 1e5, .5", "select ?, ?, ?, ?"),
        ("SELECT $$a$$, $t$b$t$", "select ?, ?"),
    ],
)
def test_PV_05_exact_normalized_text(sql: str, expected: str) -> None:
    assert norm(sql) == expected


# --------------------------------------------------------------------------
# PV-05 hostile shapes (Review Focus 1), fail-safe behavior
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT '{SECRET}",  # unterminated string
        f"SELECT $$ {SECRET}",  # unterminated dollar quote
        f"SELECT $tag$ {SECRET} $tag",  # unterminated tagged quote
        f"SELECT /* {SECRET}",  # unterminated block comment
        f'SELECT "{SECRET}',  # unterminated quoted identifier
        f"SELECT /* a /* b */ {SECRET}",  # nested comment closes only one level
        f"SELECT E'{SECRET}\\",  # trailing backslash in an E string
        f"SELECT '{SECRET}'\x00'{SECRET}'",  # NUL between strings
        f"SELECT U&'{SECRET}",
    ],
)
def test_PV_05_unterminated_tokens_run_to_the_end_as_one_placeholder(sql: str) -> None:
    assert SECRET.lower() not in norm(sql).lower()


def test_PV_05_quoted_identifiers_keep_their_text_and_embedded_quotes() -> None:
    assert norm('SELECT "a\'b", "c""d" FROM "T"') == 'select "a\'b", "c""d" from "T"'
    # A quote inside a quoted identifier does not open a string.
    assert SECRET.lower() not in norm(f"SELECT \"it's\", '{SECRET}'").lower()


def test_PV_05_nested_block_comments_and_line_comments_are_separators() -> None:
    assert norm("SELECT /* a /* b */ c */ 1 -- d 'x'\n, 2") == "select ?, ?"


def test_PV_05_cast_modifiers_stay_and_literals_in_casts_and_arrays_go() -> None:
    assert (
        norm("SELECT $1::NUMERIC(10, 2), x::numeric(12,2)")
        == "select ?::numeric(10, 2), x::numeric(12, 2)"
    )
    assert norm("SELECT cast(a as varchar(255)), 'k'::character varying(20)") == (
        "select cast(a as varchar(255)), ?::character varying(20)"
    )
    assert norm("SELECT x::timestamp(3) with time zone, y::int[], z::int[3]") == (
        "select x::timestamp(3) with time zone, y::int[], z::int[3]"
    )
    assert norm("SELECT ARRAY[1, 'a', 2]::int[]") == "select array[?]::int[]"
    assert norm("SELECT x::foo('s3cret')") == "select x::foo(?)"
    assert norm("SELECT x::numeric(1e3)") == "select x::numeric(?)"


def test_PV_05_bool_and_null_words() -> None:
    assert norm("SELECT a IS NULL, a IS NOT NULL, a IS TRUE, a = true, b = NULL") == (
        "select a is null, a is not null, a is true, a = ?, b = ?"
    )


def test_PV_05_collapse_lists() -> None:
    assert norm("SELECT 1 WHERE a IN (1, 2, 3)") == norm("SELECT 1 WHERE a IN (4)")
    assert norm("WHERE a IN (?, users.id)") == "where a in(?, users.id)"
    assert norm("WHERE a IN ($1::INTEGER, $2::INTEGER)") == "where a in(?::integer)"
    assert norm("WHERE a = ANY (ARRAY[$1::INTEGER, $2::INTEGER])") == (
        "where a = any(array[?::integer])"
    )
    assert (
        norm("INSERT INTO t VALUES ($1, DEFAULT), ($2, DEFAULT)")
        == "insert into t values(?, default)"
    )
    assert norm("INSERT INTO t VALUES ($1, DEFAULT), ($2, $3)") == (
        "insert into t values(?, default), (?, ?)"
    )
    assert norm("INSERT INTO t VALUES (1, 2)") == "insert into t values(?, ?)"


def test_PV_05_placeholders_and_spacing() -> None:
    got = norm("SELECT %s, %(name)s, :n, $3, x  ::int, arr[1:n] , a<=b ;;")
    assert got == "select ?, ?, ?, ?, x::int, arr[? : n], a <= b"
    assert norm("SELECT d%sum") == "select d % sum"


def test_PV_05_words_lowercase_ascii_only_and_unicode_is_kept() -> None:
    assert norm("SELECT Ünï FROM USERS") == "select Ünï from users"


def test_PV_05_multi_statement_flag_and_trailing_semicolons() -> None:
    assert not normalize("SELECT 1;").multi_statement
    assert normalize("SELECT 1; SELECT 2").multi_statement
    assert norm("SELECT 1 ; ;") == "select ?"


def test_PV_05_input_over_the_cap_is_cut_and_marked() -> None:
    sql = "SELECT " + "a, " * 30_000 + f"'{SECRET}"
    got = normalize(sql)
    assert got.truncated
    assert got.text.endswith(TRUNCATED_SUFFIX)
    assert SECRET.lower() not in got.text.lower()
    cut = "SELECT '" + "x" * MAX_INPUT_CHARS
    assert normalize(cut).text == "select ? /* truncated */"
    assert not normalize("SELECT 1").truncated


def test_PV_05_statement_kinds() -> None:
    kinds = {
        "SELECT 1": "select",
        "(SELECT 1)": "select",
        "WITH a AS (SELECT 1) SELECT * FROM a": "select",
        "VALUES (1)": "select",
        "TABLE t": "select",
        "INSERT INTO t VALUES (1)": "insert",
        "UPDATE t SET a = 1": "update",
        "DELETE FROM t": "delete",
        "MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE": "merge",
        "CALL p()": "utility",
        "DO $$ x $$": "utility",
        "VACUUM": "utility",
        "SET a = 1": "utility",
        "SHOW a": "utility",
        "SELECT 1; SELECT 2": "utility",
    }
    for sql, kind in kinds.items():
        assert statement_kind(normalize(sql)) == kind, sql


# --------------------------------------------------------------------------
# PV-06: survivors of 0.2
# --------------------------------------------------------------------------


def test_PV_06_function_arguments_and_json_keys_are_placeholders() -> None:
    assert norm("SELECT date_trunc('day', x), date_part('year', x), doc->>'key'") == (
        "select date_trunc(?, x), date_part(?, x), doc ->> ?"
    )


# --------------------------------------------------------------------------
# PV-07: quiet parsing
# --------------------------------------------------------------------------


class _Capture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


@pytest.fixture
def root_debug() -> Iterator[_Capture]:
    root = logging.getLogger()
    handler = _Capture()
    old = root.level
    root.setLevel(logging.DEBUG)
    root.addHandler(handler)
    try:
        yield handler
    finally:
        root.removeHandler(handler)
        root.setLevel(old)


WARNING_TEXT = "CREATE ROLE x PASSWORD 'pw-secret'"


def test_PV_07_library_parse_is_silent_and_the_host_still_logs(root_debug: _Capture) -> None:
    with quiet_parse():
        sqlglot.parse_one(WARNING_TEXT, dialect="postgres")
    assert [m for m in root_debug.messages if "pw-secret" in m] == []
    # The host's own call, outside the flag, still logs.
    sqlglot.parse_one(WARNING_TEXT, dialect="postgres")
    assert any("pw-secret" in m for m in root_debug.messages)


def test_PV_07_fingerprint_does_not_log_the_statement(root_debug: _Capture) -> None:
    fingerprint("ALTER ROLE app WITH PASSWORD 'hunter2-pv07'")
    fingerprint("CREATE USER y WITH ENCRYPTED PASSWORD 'pw-pv07'")
    assert [m for m in root_debug.messages if "pv07" in m] == []


def test_PV_07_the_flag_resets_after_the_block_and_after_an_error(root_debug: _Capture) -> None:
    with pytest.raises(RuntimeError), quiet_parse():
        raise RuntimeError("boom")
    sqlglot.parse_one(WARNING_TEXT, dialect="postgres")
    assert any("pw-secret" in m for m in root_debug.messages)


# --------------------------------------------------------------------------
# PV-16: a connect failure never echoes the password
# --------------------------------------------------------------------------


async def test_PV_16_store_connect_failure_does_not_leak_the_password(
    root_debug: _Capture,
) -> None:
    import traceback

    from slowquery_detective.pg_store import PostgresStoreWriter

    writer = PostgresStoreWriter("postgresql://u:pw-secret@127.0.0.1:1/db")
    try:
        with pytest.raises(Exception) as info:
            await writer.start()
        rendered = "".join(traceback.format_exception_only(info.value))
        assert "pw-secret" not in rendered
        assert "pw-secret" not in repr(writer.engine.url)
        assert [m for m in root_debug.messages if "pw-secret" in m] == []
    finally:
        await writer.close()
