"""Spec 08 sections 6.2, 6.3 and 7: the tokenizer, keyword form and quiet parsing.

Cases PV-01 to PV-07, PV-16, PV-18 to PV-22, FP-36 to FP-40, BD-18 and BD-19. PV-04 asserts the
statement kind here; the spy form (zero sqlglot calls) belongs to the fingerprint rewrite of Task 4.
"""

from __future__ import annotations

import logging
import re
import string
import time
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
from tests.linear import broken_bounds

ARABIC = chr(0x661) + chr(0x660)  # two Arabic-Indic digits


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
    assert norm("CREATE TABLE t (a int NOT NULL)") == "create table t(a int not null)"
    assert norm("SELECT a WHERE NOT true") == "select a where not ?"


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
# Fix round 1: digits, E-string continuation, operator runs, SET values
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT $$SNTcf$$987654",
        "SELECT $t$SNTcg$t$987654",
        "SELECT 0b1987654",
        "SELECT 0o7987654",
        "SELECT %(nm)s987654",
        "SELECT 1e5e987654",
        "SELECT 12abc987654",
    ],
)
def test_PV_05_no_digit_is_emitted_verbatim(sql: str) -> None:
    text = norm(sql)
    assert not any(ch.isdigit() for ch in text), text
    assert "987654" not in text


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (f"SELECT x::numeric({ARABIC})", f"select x::numeric({ARABIC})"),
        (f"SELECT x::int[{ARABIC}]", f"select x::int[{ARABIC}]"),
        (f"SELECT {ARABIC}", f"select {ARABIC}"),
    ],
)
def test_PV_05_a_non_ascii_digit_is_an_identifier_character(sql: str, expected: str) -> None:
    """Spec 6.2 rule 7: Postgres reads a token that starts with a non-ASCII digit as a word."""
    assert norm(sql) == expected


def test_PV_05_trailing_identifier_characters_fold_into_the_number() -> None:
    assert norm("SELECT 1e5e987654") == "select ?"
    assert norm("SELECT 12abc, 3") == "select ?, ?"


def test_PV_05_e_string_continuation_keeps_the_first_segments_mode() -> None:
    assert norm("SELECT E'a'\n'SNTar\\'SNTas tail'") == "select ?"
    assert norm("SELECT E'a' -- note\n'SNTar\\'SNTas tail'") == "select ?"
    assert norm("SELECT e'a'  \n  'x\\\\' , 1") == "select ?, ?"
    # A standard first segment continues in standard mode.
    assert norm("SELECT 'a'\n'b\\' , 'tail'") == "select ?, ?"


def test_PV_05_block_comments_do_not_continue_a_string() -> None:
    assert norm("SELECT 'a' /* c */\n'b'") == "select ? ?"
    assert "sntb" not in norm("SELECT E'a' /* c */\n'SNTb\\'SNTc'").lower()


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ("SELECT 1 WHERE b=-1", "SELECT 1 WHERE b = -1"),
        ("SELECT 1 WHERE b=+1", "SELECT 1 WHERE b = +1"),
        ("SELECT 1 WHERE b<=-1", "SELECT 1 WHERE b <= -1"),
        ("SELECT a*-b", "SELECT a * -b"),
    ],
)
def test_PV_05_a_trailing_sign_is_split_from_an_operator_run(a: str, b: str) -> None:
    assert norm(a) == norm(b)


def test_PV_05_a_run_with_a_special_character_keeps_its_trailing_sign() -> None:
    assert norm("SELECT a @- b") == "select a @- b"
    assert norm("SELECT a #- b") == "select a #- b"
    assert norm("SELECT a - b") == "select a - b"


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SET app.token TO hunter2secret", "set app.token to ?"),
        ("SET app.token = hunter2secret", "set app.token = ?"),
        ("SET LOCAL x TO 'v'", "set local x to ?"),
        ("SET SESSION x = on", "set session x = ?"),
        ("SET x TO a, b, 'c'", "set x to ?"),
        ("SET x = 1; SELECT 2", "set x = ?; select ?"),
        ("SET search_path TO public, hunter2secret;", "set search_path to ?"),
    ],
)
def test_PV_01_set_values_are_always_a_placeholder(sql: str, expected: str) -> None:
    assert norm(sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT x::varchar(4111111111111111)", "select x::varchar(?)"),
        ("SELECT x::numeric(123456, 2)", "select x::numeric(?, ?)"),
        ("SELECT x::int[123456]", "select x::int[?]"),
        ("SELECT x::numeric(10, 2)", "select x::numeric(10, 2)"),
        ("SELECT x::numeric(12345, 2)", "select x::numeric(12345, 2)"),
    ],
)
def test_PV_05_long_type_modifier_numbers_are_scrubbed(sql: str, expected: str) -> None:
    assert norm(sql) == expected


# --------------------------------------------------------------------------
# Fix round 2: token boundaries of the PostgreSQL scanner (spec 6.2, rules 7 to 11)
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # A number ends before a `$` (rule 7).
        ("select 1$$ secret value$$", "select ? ?"),
        ("CREATE ROLE r PASSWORD 1$$ zqsent$$", "create role r password ? ?"),
        (
            "SELECT * FROM t WHERE a = 1.5$tag$zqxvk gorbulate$tag$ AND b = 2",
            "select * from t where a = ? ? and b = ?",
        ),
        ("select 1$1", "select ? ?"),
        ("select 1a$$ x $$", "select ? x ? /* truncated */"),
        ("select 0b1987654", "select ?"),
        ("select 0x1f$$ a b$$", "select ? /* truncated */"),
        # A `.` and a digit start a number after a word too (rule 7).
        ("select a.987654", "select a ?"),
        ("select t.5.E'\\' qzjx secret'", "select t ?.?"),
        ("select t.5.$$ qzjx secret $$", "select t ?.?"),
        # A number glued to an E string fails safe (rule 7).
        ("select 1E'a\\'qzjx secret'", "select ? /* truncated */"),
        # Placeholders glued to `$`, a digit or a string prefix fail safe (rule 11).
        ("SELECT 10 %(m)s$$, $$ qzjx secret $$ FROM t", "select ? ? /* truncated */"),
        ("select a %(b)s1 from t", "select a ? /* truncated */"),
        ("select %sE'\\' zq'", "select ? /* truncated */"),
        ("%(m)sE'\\''zjz'", "? /* truncated */"),
        # Colons before a string and before a name that holds `$` (rule 11).
        ("select a[:E'\\' zqsecret \\'']", "select a[: ?]"),
        ("SELECT arr[:n$q$], $q$ qzjx secret $q$ FROM t", "select arr[? /* truncated */"),
        (
            "CREATE VIEW v AS SELECT a[1 :b$$], 'x$$ zqsent' FROM t",
            "create view v as select a[? ? /* truncated */",
        ),
        (
            "CREATE VIEW v AS SELECT a[1 :e'\\'zqsent'] FROM t",
            "create view v as select a[? : ?] from t",
        ),
        ("select :name, :E'\\' zq \\''", "select ?, : ?"),
        # A `$` or `$tag` before a driver placeholder (rule 11).
        ("select $%s zqone $$", "select ? /* truncated */"),
        ("select $x%(n)s zqone $x$ as c", "select ? /* truncated */"),
        ("select $q$ a $q%s, x, $q$ zqsec $q$", "select ? /* truncated */"),
        ("select $$ a $%s b $$, zq", "select ? /* truncated */"),
        ("select $$ a %s b $$, c", "select ?, c"),
        ("select $$ a $%%s b $$, c", "select ?, c"),
        ("select abc$%s", "select abc$ ?"),
        # A driver placeholder inside an E string (rule 11).
        ("select E'a\\%s' || zqmid || ' as c", "select ? /* truncated */"),
        ("select E'a'\n'\\%s', zqmid, 'b''", "select ? /* truncated */"),
        ("select E'%s\\''qzjx'", "select ? /* truncated */"),
        ("select E'\\%s--E'zqaaa", "select ? /* truncated */"),
        ("select E'a%%s', b", "select ?, b"),
        ("select 'a\\%s', b", "select ?, b"),
        # A newer number form glued to `$` (rule 7).
        ("select 0x1F$$, zqa, $$ zqb $$", "select ? /* truncated */"),
        ("select 1_000$$, zqa, $$ zqb $$", "select ? /* truncated */"),
    ],
)
def test_PV_19_no_string_content_survives_a_glued_boundary(sql: str, expected: str) -> None:
    got = norm(sql)
    assert got == expected
    for content in ("secret", "zq", "zjz", "gorbulate", "987654"):
        assert content not in got.lower()


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("select E'a'%s'\\' qzsecret'", "select ? ? /* truncated */"),
        ("select E'a'\n%s\n'\\' qzsecret'", "select ? ? /* truncated */"),
        ("select %s'\\' qzsecret'", "select ? /* truncated */"),
        ("select %(n)s\n'\\' qzsecret'", "select ? /* truncated */"),
        ("select 'a'%s", "select ? ? /* truncated */"),
        ("select 'a' %s", "select ? ?"),
        ("select 'a', %s, 'b'", "select ?, ?, ?"),
        ("select x from t where a = 'x'\nand b = %s", "select x from t where a = ? and b = ?"),
        ("select $$a$$%s", "select ? ?"),
        ('select "q"%s', 'select "q" ?'),
    ],
)
def test_PV_19_a_placeholder_next_to_a_string_fails_safe(sql: str, expected: str) -> None:
    """Spec 6.2 rule 11: client-side binding fuses a quoted value with a neighboring string."""
    got = norm(sql)
    assert got == expected
    assert "qzsecret" not in got


def test_PV_19_a_dollar_quote_after_a_number_is_one_statement() -> None:
    got = normalize("SELECT 7$$ ; DROP TABLE qzjx; $$")
    assert got.text == "select ? ?"
    assert not got.multi_statement
    assert statement_kind(got) == "select"


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (f"SET {ARABIC[0]}czc TO qzjxqz", f"set {ARABIC[0]}czc to ?"),
        ("SET LOCAL ²work_mem = qzjxqz", "set local ²work_mem = ?"),
        ("SET app.²tenant TO qzjxqz", "set app.²tenant to ?"),
        ("SET U&\"app.key\" UESCAPE '!' = zqsecret", 'set U&"app.key" uescape ? = ?'),
        ("SET app.U&\"key\" UESCAPE '!' = zqsecret, zqother", 'set app.U&"key" uescape ? = ?'),
        ("SET TIME ZONE zqsecret_zone", "set time zone ?"),
        ("SET LOCAL TIME ZONE 'Europe/Rome'", "set local time zone ?"),
        ("ALTER ROLE app SET app.api_key = zqsk_live_abc", "alter role app set app.api_key = ?"),
        ("ALTER SYSTEM SET app.api_key = zqsk_live_abc", "alter system set app.api_key = ?"),
        ("ALTER DATABASE d SET x.y TO hunter2secret", "alter database d set x.y to ?"),
        ('ALTER SYSTEM SET x = "zqword"', "alter system set x = ?"),
        ("ALTER ROLE r SET TIME ZONE utc", "alter role r set time zone ?"),
        (
            "ALTER ROLE r SET U&\"app.key\" UESCAPE '!' = zqsecret",
            'alter role r set U&"app.key" uescape ? = ?',
        ),
        (
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET x.y = hunter2secret AS 'select 1'",
            "create function f() returns int language sql set x.y = ? as ?",
        ),
        (
            "ALTER FUNCTION f() SET search_path = a, b SECURITY DEFINER",
            "alter function f() set search_path = ? security definer",
        ),
        (
            "CREATE FUNCTION f() RETURNS int SET search_path = pg_catalog AS $$ select 1 $$ LANGUAGE plpgsql",
            "create function f() returns int set search_path = ? as ? language plpgsql",
        ),
        (
            "CREATE OR REPLACE FUNCTION f() RETURNS int SET a.b = 'x' SET c.d TO y, z LANGUAGE sql RETURN 1",
            "create or replace function f() returns int set a.b = ? set c.d to ? language sql return ?",
        ),
        ("ALTER FUNCTION f() SET x = -5 COST 10", "alter function f() set x = ? cost ?"),
        (
            "ALTER PROCEDURE p() SET app.k = zqv SECURITY INVOKER",
            "alter procedure p() set app.k = ? security invoker",
        ),
        ("ALTER ROUTINE p SET TIME ZONE utc", "alter routine p set time zone ?"),
        (
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET x TO a BEGIN ATOMIC SELECT 1; END",
            "create function f() returns int language sql set x to ? begin atomic select ?; end",
        ),
        ("ALTER ROLE ALL SET app.k = zqv", "alter role all set app.k = ?"),
        (
            "ALTER ROLE r IN DATABASE d SET app.k TO zqv",
            "alter role r in database d set app.k to ?",
        ),
        ("ALTER USER u SET app.k = zqv", "alter user u set app.k = ?"),
        (
            "SET x = 1; ALTER ROLE r SET y TO zqv; SELECT 2",
            "set x = ?; alter role r set y to ?; select ?",
        ),
    ],
)
def test_PV_18_configuration_values_become_a_placeholder(sql: str, expected: str) -> None:
    assert norm(sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (
            "CREATE FUNCTION f(return int) RETURNS int LANGUAGE sql SET app.k = zqsecret AS 'select 1'",
            "create function f(return int) returns int language sql set app.k = ? as ?",
        ),
        (
            "CREATE FUNCTION f() RETURNS return LANGUAGE sql SET app.k = zqsecret AS 'select 1'",
            "create function f() returns return language sql set app.k = ? as ?",
        ),
        ("ALTER FUNCTION return() SET app.k = zqsecret", "alter function return() set app.k = ?"),
        ("ALTER PROCEDURE begin() SET app.k = zqsecret", "alter procedure begin() set app.k = ?"),
        ("ALTER FUNCTION f() SET app.k = zqa zqb zqc", "alter function f() set app.k = ?"),
        ("ALTER FUNCTION f() SET app.k = zqa.zqb", "alter function f() set app.k = ?"),
        ("ALTER FUNCTION f() SET app.k TO 'a' 'b'", "alter function f() set app.k to ?"),
        (
            "ALTER FUNCTION f() SET TIME ZONE INTERVAL '+02:00' HOUR TO MINUTE",
            "alter function f() set time zone ?",
        ),
        (
            "CREATE FUNCTION f() RETURNS int LANGUAGE sql SET x TO a RETURN 1",
            "create function f() returns int language sql set x to ? return ?",
        ),
        (
            "CREATE FUNCTION f(a int DEFAULT 5, set int = 3) RETURNS int LANGUAGE sql SET app.k = zqv RETURN a",
            "create function f(a int default ?, set int = ?) returns int language sql set app.k = ? return a",
        ),
    ],
)
def test_PV_18_a_routine_value_fails_closed(sql: str, expected: str) -> None:
    """Spec 6.2 rule 10: depth-0 clauses, and anything odd after the value joins the value."""
    got = normalize(sql)
    assert got.text == expected
    assert not got.truncated
    for secret in ("zqsecret", "zqa", "zqb", "zqc", "zqv", "+02:00"):
        assert secret not in got.text


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("UPDATE t SET a = b WHERE c = 1", "update t set a = b where c = ?"),
        (
            "INSERT INTO t VALUES (1) ON CONFLICT (a) DO UPDATE SET a = b",
            "insert into t values(?) on conflict(a) do update set a = b",
        ),
        (
            "WITH w AS (UPDATE t SET a = b RETURNING a) SELECT a FROM w",
            "with w as(update t set a = b returning a) select a from w",
        ),
        ("ALTER TABLE t SET SCHEMA s", "alter table t set schema s"),
        ("ALTER TABLE t SET (fillfactor = 70)", "alter table t set(fillfactor = ?)"),
        (
            "ALTER TABLE t ALTER COLUMN c SET DEFAULT 5",
            "alter table t alter column c set default ?",
        ),
        ("ALTER TABLE t ALTER COLUMN c SET NOT NULL", "alter table t alter column c set not null"),
        ("ALTER ROLE r SET x FROM CURRENT", "alter role r set x from current"),
        ("SET ROLE qzjxqz", "set role qzjxqz"),
        ("SET SESSION AUTHORIZATION qzjxqz", "set session authorization qzjxqz"),
        (
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "set transaction isolation level serializable",
        ),
        ("SET CONSTRAINTS ALL DEFERRED", "set constraints all deferred"),
        (
            "CREATE PROCEDURE p(a int) LANGUAGE sql BEGIN ATOMIC UPDATE t SET c = c + 1 WHERE id = a; END",
            "create procedure p(a int) language sql begin atomic update t set c = c + ? where id = a; end",
        ),
        (
            "CREATE RULE r AS ON UPDATE TO t DO INSTEAD UPDATE u SET a = new.a WHERE u.id = old.id",
            "create rule r as on update to t do instead update u set a = new.a where u.id = old.id",
        ),
        (
            "CREATE TABLE t AS WITH x AS (UPDATE u SET a = b RETURNING *) SELECT * FROM x",
            "create table t as with x as(update u set a = b returning *) select * from x",
        ),
        ("ALTER TABLE set RENAME TO settings", "alter table set rename to settings"),
        ("ALTER ROLE set RENAME TO x", "alter role set rename to x"),
    ],
)
def test_PV_18_other_set_forms_keep_their_text(sql: str, expected: str) -> None:
    assert norm(sql) == expected


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("select a=%s from t", "select a = ? from t"),
        ("UPDATE t SET f=%(f)s WHERE id = %(id_1)s", "update t set f = ? where id = ?"),
        ("select a %%%s from t", "select a % ? from t"),
        ("select a %%s from t", "select a % s from t"),
        ("select a %% 2 from t", "select a % ? from t"),
        ("select a % $1 from t", "select a % ? from t"),
        ("select a %%%% b", "select a % b"),
        ("select a %%% b", "select a % b"),
        ("select a %%%%s from t", "select a % s from t"),
        ("select a %%%%%s from t", "select a % ? from t"),
        ("select a %%=%% b", "select a %=% b"),
        ("select a =% s from t", "select a =% s from t"),
        ("select id%shard_count from t", "select id % shard_count from t"),
        ("SELECT ²a FROM t", "select ²a from t"),
        ("SELECT １番目 FROM t", "select １番目 from t"),
        ("select a[:n] from t", "select a[: n] from t"),
        ("select a[$1] from t", "select a[?] from t"),
        ("SELECT arr[1 :n] FROM t", "select arr[? : n] from t"),
        ("SELECT arr[1:n] FROM t", "select arr[? : n] from t"),
        ("select f(a := 1)", "select f(a := ?)"),
        ("SELECT 1 FROM t WHERE d ?| ARRAY['a']", "select ? from t where d ?| array[?]"),
        ("SELECT 1 FROM t WHERE d ? | ARRAY['a']", "select ? from t where d ? | array[?]"),
        ("select a @? b", "select a @? b"),
        ("select ?- x from t", "select ?- x from t"),
        ("select $1 - x from t", "select ? - x from t"),
        ("select d ? 'k' from t", "select d ? ? from t"),
        ("select x from t where x in (?, ?, ?)", "select x from t where x in(?)"),
    ],
)
def test_FP_36_token_boundaries_give_the_scanner_text(sql: str, expected: str) -> None:
    assert norm(sql) == expected


def test_FP_36_placeholder_and_modulo_forms_give_one_text() -> None:
    assert norm("select a=%s") == norm("select a = %s") == norm("select a=%(n)s")
    assert norm("select a %% %(n)s") == norm("select a % $1")
    assert norm("select arr[1 :n]") == norm("select arr[1:n]")


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ("select d ?| x", "select d ? | x"),
        ("select a @? b", "select a @ ? b"),
        ("select ?- x", "select $1 - x"),
        ("select a[:n]", "select a[$1]"),
        ("select ²a", "select 1"),
        ("select a=%s", "select a =% s"),
    ],
)
def test_FP_36_different_tokens_keep_two_texts(a: str, b: str) -> None:
    assert norm(a) != norm(b)


@pytest.mark.parametrize(
    "sql", ["select1 * from t", "delete9 from t", "with1 as (select 1) select 1", "select$x from t"]
)
def test_FP_37_the_whole_first_word_decides_the_kind(sql: str) -> None:
    assert statement_kind(normalize(sql)) == "utility"


def test_FP_37_leading_semicolons_are_dropped() -> None:
    got = normalize("; select 1")
    assert got.text == "select ?"
    assert not got.multi_statement
    assert statement_kind(got) == "select"
    assert norm(";; select 1;;") == "select ?"


def test_FP_37_a_cast_after_a_lone_colon_is_a_fixed_point() -> None:
    once = norm("select a: ::b")
    assert once == "select a : ::b"
    assert norm(once) == once


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("..1.e789", ".. ?"),
        ("select a..5.E789 from t", "select a .. ? from t"),
        ("select a[1..2.e789]", "select a[? .. ?]"),
        ("select 1..2", "select ? .. ?"),
        ("select a. .b", "select a. .b"),
        ("select json_object('a':x)", "select json_object(? : x)"),
        ("select json_object('a':f(x))", "select json_object(? : f(x))"),
        ('select "k":v', 'select "k" : v'),
    ],
)
def test_FP_37_range_dots_and_a_colon_after_a_quote(sql: str, expected: str) -> None:
    assert norm(sql) == expected
    assert norm(expected) == expected


def test_FP_37_a_colon_after_a_quote_keeps_the_name() -> None:
    assert norm("select json_object('a':x)") != norm("select json_object('a':y)")


def test_FP_38_identical_composite_rows_collapse() -> None:
    assert norm("select t.id from t where (t.id, t.n) in (($1, $2), ($3, $4))") == (
        "select t.id from t where(t.id, t.n) in((?, ?))"
    )
    assert norm("select t.id from t where (t.id, t.n) in (($1, $2), ($3, t.x))") == (
        "select t.id from t where(t.id, t.n) in((?, ?), (?, t.x))"
    )


def _in_list(items: list[str], pad: int = 0) -> str:
    return "select x" + " " * pad + " from t where id in (" + ", ".join(items) + ")"


@pytest.mark.parametrize("count", [20_000, 30_000])
def test_FP_38_a_bound_list_past_the_cap_collapses(count: int) -> None:
    got = normalize(_in_list([f"${k}::INTEGER" for k in range(1, count + 1)]))
    assert got.truncated
    assert got.text == "select x from t where id in(?::integer /* truncated */"


def test_FP_38_inline_lists_past_the_cap_give_one_text() -> None:
    a = normalize(_in_list([str(k) for k in range(1, 20_000)]))
    b = normalize(_in_list([str(k * 7919 % 100_003) for k in range(1, 20_000)]))
    assert a.text == b.text == "select x from t where id in(? /* truncated */"


def test_FP_38_psycopg_list_cut_inside_a_placeholder_collapses() -> None:
    items = [f"%(id_1_{k})s::BIGINT" for k in range(1, 3_001)]
    for pad in range(24):  # moves the cut across one whole element, placeholder included
        sql = _in_list(items, pad)
        assert len(sql) > MAX_INPUT_CHARS
        assert normalize(sql).text == "select x from t where id in(?::bigint /* truncated */"


def test_FP_38_values_rows_past_the_cap_collapse() -> None:
    rows = ", ".join(f"(${2 * k + 1}, ${2 * k + 2})" for k in range(10_000))
    got = normalize("insert into t (a, b) values " + rows)
    assert got.truncated
    assert got.text == "insert into t(a, b) values(?, ?) /* truncated */"


@pytest.mark.parametrize(
    "sql",
    [
        "select 1E'a\\'qzjx secret'",
        "select %sE'\\' zq'",
        "select 'a'%s",
        "select 'abc",
        "select /* open",
        "select $q$ open",
        'select "open',
    ],
)
def test_PV_20_a_fail_safe_or_an_unterminated_token_cuts_the_text(sql: str) -> None:
    got = normalize(sql)
    assert got.truncated
    assert got.text.endswith(TRUNCATED_SUFFIX)


def test_PV_20_a_cut_never_hides_a_second_statement() -> None:
    got = normalize("select 'a'%s; drop table t")
    assert got.text == "select ? ? /* truncated */"
    assert got.truncated
    assert not normalize("select 'a' %s").truncated


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ('select "a\x00b" from t', 'select "a\ufffdb" from t'),
        ("select \ud800", "select \ufffd"),
        ('select "\udc80"', 'select "\ufffd"'),
    ],
)
def test_PV_20_the_output_is_always_storable(sql: str, expected: str) -> None:
    got = norm(sql)
    assert got == expected
    got.encode("utf-8")


@pytest.mark.parametrize("char", list(string.punctuation))
def test_BD_18_runs_of_punctuation_normalize_in_linear_time(char: str) -> None:
    for sql in (char * 10_000, ("a" + char) * 5_000, ("1" + char) * 5_000):
        start = time.perf_counter()
        normalize(sql)
        assert time.perf_counter() - start < 1.0, (char, sql[:8])


# --------------------------------------------------------------------------
# The closing round (spec 6.2.1): PV-21, PV-22, FP-39, FP-40, BD-19
# --------------------------------------------------------------------------

CUT = " /* truncated */"


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # Each name is a placeholder, whatever it holds but `)`.
        ("select %(a b)s, 'zq1kab'", "select ?, ?"),
        ("select %()s, 'zq1kab'", "select ?, ?"),
        ("select %(a\nb)s, 'zq1kab'", "select ?, ?"),
        ("select x from t where id in (%(a-b)s, %(a.c)s)", "select x from t where id in(?)"),
        # The fail-safes keyed on a driver placeholder fire for these names too.
        ("select %(a'b)s'zq1kab'", "select ?" + CUT),
        ("select $%(a-b)s zq1kab $$", "select ?" + CUT),
        ("select $t%(a b)s zq1kab $t$", "select ?" + CUT),
        ("select $$ $%(a-b)s zq1kab $$", "select ?" + CUT),
        ("select 'a'%(a b)s, 'zq1kab'", "select ? ?" + CUT),
        ("select %(a-b)s1, 'zq1kab'", "select ?" + CUT),
        ("select E'%(a-b)s\\' zq1kab'", "select ?" + CUT),
        # The `)s` lies past the end of the E string that holds the `%(`.
        ("select E'x%(' || 'a)s', 'zq1kab'", "select ?" + CUT),
        ("select E'a'\n'x%(' || 'a)s', 'zq1kab'", "select ?" + CUT),
    ],
)
def test_PV_21_any_pyformat_name(sql: str, expected: str) -> None:
    got = normalize(sql)
    assert got.text == expected
    assert got.truncated is expected.endswith(CUT)
    assert "zq1kab" not in got.text


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # asyncpg sends one string constant that holds `)s`.
        ("select 10 %('a)s zq1kab', 1)", "select ? ?" + CUT),
        ("select 10 %(length('(a)s zq1kab'))", "select ? ?" + CUT),
        ('select 10 %("a)s zq1kab", 1)', "select ? ?" + CUT),
        ("select 10 %($$a)s zq1kab$$, 1)", "select ? ?" + CUT),
        ("select 10 %(a -- )s zq1kab\n)", "select ? ?" + CUT),
        ("select 10 %(a /* )s zq1kab */)", "select ? ?" + CUT),
        ("select %(a'b)s, x", "select ?" + CUT),
        # A placeholder that starts inside a token and ends after it.
        ("select 'x%('a)s zq1kab'", "select ?" + CUT),
        ("select N'x%('a)s zq1kab'", "select ?" + CUT),
        ('select "x%("a)s zq1kab"', "select ?" + CUT),
        ('select U&"x%("a)s zq1kab"', "select ?" + CUT),
        ("select 1 /* %(*/a)s zq1kab */", "select ? ?" + CUT),
        ("select 1 -- %(\n)s zq1kab\n, 2", "select ? ?" + CUT),
        ("select 1 -- %(')s zq1kab\n, 2", "select ? ?" + CUT),
        ("select 1 -- %(\r)s zq1kab\n, 2", "select ? ?" + CUT),
        ("select $$x%($$a)s zq1kab$$", "select ?" + CUT),
        # A name inside a token that holds a delimiter: the readings end the token apart.
        ("select 1 /* %(/*)s */ ' */ zq1kab '", "select ? ?" + CUT),
    ],
)
def test_PV_21_a_name_that_moves_a_boundary_cuts_the_text(sql: str, expected: str) -> None:
    got = normalize(sql)
    assert got.text == expected
    assert got.truncated
    assert "zq1kab" not in got.text


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # Not placeholders for the driver: no `)`, or no `s` right after it.
        ("select a %(b) from t", "select a % (b) from t"),
        ("select a %(b", "select a % (b"),
        ("select a %%(b)s from t", "select a % (b) s from t"),
        # A name inside a token that ends in that token and holds no delimiter.
        ("select 'x%(a-b)s y', c", "select ?, c"),
        ('select "x%(a)s", c', 'select "x%(a)s", c'),
        ("select 1 /* %(a\nb)s */, c", "select ?, c"),
        ("select 1 -- %(a)s\n, c", "select ?, c"),
        ("select $$%(a-b)s$$, c", "select ?, c"),
        (
            "select a from t where b like '50%(' and c = 1",
            "select a from t where b like ? and c = ?",
        ),
    ],
)
def test_PV_21_text_that_moves_no_boundary_stays(sql: str, expected: str) -> None:
    got = normalize(sql)
    assert (got.text, got.truncated) == (expected, False)


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ("SET app.k = zqs64; SELECT 1;", "set app.k = ?; select ?;"),
        ("SET LOCAL app.k = zqs64; SELECT 1;", "set local app.k = ?; select ?;"),
        ("ALTER ROLE r SET app.k TO zqs64; SELECT 1;", "alter role r set app.k to ?; select ?;"),
        ("SELECT 1; SET app.k = zqs64;", "select ?; set app.k = ?;"),
        ("SET TIME ZONE zqs64; SET app.k = zqs64;", "set time zone ?; set app.k = ?;"),
        # The statements rule 10 keeps.
        ("UPDATE t SET a = b; SELECT 1;", "update t set a = b; select ?;"),
        ("SET ROLE r; UPDATE t SET a = b;", "set role r; update t set a = b;"),
    ],
)
def test_PV_22_begin_atomic_first_set_is_scrubbed(body: str, expected: str) -> None:
    for option, text in (("", ""), (" SET x TO zqs64", " set x to ?")):
        got = norm(f"CREATE FUNCTION f() RETURNS int LANGUAGE sql{option} BEGIN ATOMIC {body} END")
        assert got == (
            f"create function f() returns int language sql{text} begin atomic {expected} end"
        )


def test_PV_22_nested_bodies_do_not_exhaust_the_stack() -> None:
    sql = "create function f() begin atomic " * 1_900 + "set app.k = zqs64"
    got = normalize(sql)
    assert not got.truncated
    assert got.text.endswith("begin atomic set app.k = ?")


PAD = "select 1 " + "x" * MAX_INPUT_CHARS


@pytest.mark.parametrize(
    "opened",
    [
        "select x from t where id in (1, 2",
        "select x from t where id = any (array[1, 2",
        "insert into t values (1), (2",
        "insert into t values (1), (1), (2",
        "select x from t where (a, b) in ((1, 2), (3",
        "select x from t where id in (1, 2, (3",
    ],
)
def test_FP_39_semicolon_ends_list_before_cut(opened: str) -> None:
    ended = normalize(f"{opened}; drop table t; {PAD}")
    assert ended.truncated
    assert ended.multi_statement
    assert "; drop table t; select ?" in ended.text

    cut = normalize(f"{opened}, {'3, ' * MAX_INPUT_CHARS}")
    assert cut.truncated
    assert len(cut.text) < 80  # collapsed to its first element or row


def test_FP_39_the_same_list_with_no_semicolon_collapses() -> None:
    sql = "select x from t where id in (1, 2" + ", 3" * MAX_INPUT_CHARS
    assert normalize(sql).text == "select x from t where id in(?" + CUT


def test_FP_40_c4_on_arrays_and_non_collapsible_lists() -> None:
    bound = ", ".join(f"${k}::INTEGER" for k in range(1, 20_000))
    array = normalize(f"select x from t where id = any (array[{bound}])")
    assert array.text == "select x from t where id = any(array[?::integer" + CUT

    mixed = normalize("select x from t where id in (t.a, " + "1, " * MAX_INPUT_CHARS)
    assert mixed.text.startswith("select x from t where id in(t.a, ?, ?, ?")
    assert mixed.truncated

    failed = normalize("select x from t where id in (1, 2, 'a'%s, " + "1, " * MAX_INPUT_CHARS)
    assert failed.text == "select x from t where id in(?, ?, ? ?" + CUT


# Each shape is a head, a unit repeated to the size, and a tail at the very end.
BD_19_SHAPES = {
    "%(": ("", "%(", ""),
    "$%(": ("", "$%(", ""),
    "%(a": ("", "%(a", ""),
    "%( then )x": ("", "%(", ")x"),
    "$%( then )x": ("", "$%(", ")x"),
    "E string": ("E'", "%(", "'"),
    "E string continuation": ("E'a'\n'", "%(", "'"),
}


def bd_19_input(shape: str, size: int) -> str:
    head, unit, tail = BD_19_SHAPES[shape]
    room = size - len(head) - len(tail)
    return head + (unit * (room // len(unit) + 1))[:room] + tail


@pytest.mark.parametrize("shape", BD_19_SHAPES)
def test_BD_19_percent_paren_runs_are_linear(shape: str) -> None:
    assert broken_bounds(normalize, lambda size: bd_19_input(shape, size)) == []


def test_BD_19_the_rule_fails_a_per_position_search() -> None:
    """The control: a search for ``)`` from every ``%(`` is quadratic, and the rule says so."""
    named = re.compile(r"%\([^)]*\)s")

    def per_position(text: str) -> int:
        return sum(1 for m in re.finditer(r"%\(", text) if named.match(text, m.start()))

    assert broken_bounds(per_position, lambda size: bd_19_input("%(", size), calls=2)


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
