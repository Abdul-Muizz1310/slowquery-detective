"""Spec 08 section 6: fingerprint scheme 2. Cases FP-01 to FP-35, BD-01, BD-02, PV-03 to PV-05."""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Iterator
from importlib import import_module
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slowquery_detective.core.fingerprint import (
    FINGERPRINT_SCHEME,
    Fingerprint,
    fingerprint,
    is_explainable,
    replace_literals,
)
from slowquery_detective.core.sqltext import TRUNCATED_SUFFIX, normalize
from tests.golden_statements import (
    DIALECTS,
    GOLDEN,
    any_array,
    compile_for,
    in_list,
    multi_insert,
    statements,
)

# ``slowquery_detective.core.fingerprint`` is also the function's name on the package.
module = import_module("slowquery_detective.core.fingerprint")


@pytest.fixture(autouse=True)
def _cold_caches() -> Iterator[None]:
    module.clear_caches()
    yield
    module.clear_caches()


def fid(sql: str) -> str:
    return fingerprint(sql).id


def canon(sql: str) -> str:
    return fingerprint(sql).canonical_sql


class Spy:
    """Counts calls to a function and passes them on."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, target: Any, name: str) -> None:
        self.calls = 0
        real = getattr(target, name)

        def _spy(*args: Any, **kwargs: Any) -> Any:
            self.calls += 1
            return real(*args, **kwargs)

        monkeypatch.setattr(target, name, _spy)


@pytest.fixture()
def parses(monkeypatch: pytest.MonkeyPatch) -> Spy:
    return Spy(monkeypatch, sqlglot, "parse_one")


@pytest.fixture()
def tokenizer_runs(monkeypatch: pytest.MonkeyPatch) -> Spy:
    return Spy(monkeypatch, module, "normalize")


# --------------------------------------------------------------------------
# One statement shape, one id
# --------------------------------------------------------------------------


def test_FP_01_literal_values_do_not_change_the_id() -> None:
    a = fingerprint("SELECT * FROM users WHERE id = 1 AND name = 'ann'")
    b = fingerprint("SELECT * FROM users WHERE id = 99.5 AND name = 'bob'")
    assert a == b
    assert a.canonical_sql == "select * from users where id = ? and name = ?"
    assert (a.path, a.kind, a.truncated) == ("ast", "select", False)


@pytest.mark.parametrize("driver", DIALECTS)
def test_FP_02_FP_03_in_lists_of_every_length_share_one_id(driver: str) -> None:
    ids = {fid(compile_for(driver, in_list(n))) for n in (1, 2, 3, 10, 100, 1_000)}
    assert ids == {fid(compile_for("asyncpg", in_list(3)))}


@pytest.mark.parametrize("driver", DIALECTS)
def test_FP_04_multi_row_inserts_share_one_id(driver: str) -> None:
    prints = {fingerprint(compile_for(driver, multi_insert(n))) for n in (1, 2, 50)}
    assert len(prints) == 1
    assert prints.pop().kind == "insert"


@pytest.mark.parametrize("driver", DIALECTS)
def test_FP_05_any_array_lists_share_one_id(driver: str) -> None:
    assert len({fid(compile_for(driver, any_array(n))) for n in (1, 2, 50)}) == 1


def test_FP_06_literal_lists_collapse() -> None:
    assert fid("SELECT a FROM t WHERE id IN (1, 2, 3)") == fid("SELECT a FROM t WHERE id IN (4)")


def test_FP_07_lists_with_a_column_or_a_subquery_stay() -> None:
    collapsed = fid("SELECT a FROM t WHERE id IN (1, 2)")
    column = fingerprint("SELECT a FROM t WHERE id IN (1, users.id)")
    subquery = fingerprint("SELECT a FROM t WHERE id IN (SELECT 1)")
    assert "in (?, users.id)" in column.canonical_sql
    assert "in (select ?)" in subquery.canonical_sql
    assert len({collapsed, column.id, subquery.id}) == 3


def test_FP_08_function_arity_is_structure() -> None:
    assert fid("SELECT coalesce($1, $2)") != fid("SELECT coalesce($1)")


@pytest.mark.parametrize(
    "calls",
    [
        ["sha256(a)", "sha384(a)", "sha512(a)"],
        ["regexp_like(a, ?, ?)", "regexp_like(a, ?)"],
        ["log10(a)", "log(?, a)", "log(a)"],
        ["strpos(a, ?)", "position(? in a)"],
        ["date_add(a, cast(? as interval))", "date_add(a, cast(? as interval), ?)"],
        ["now()", "current_timestamp"],
        ["char_length(a)", "length(a)"],
        ["initcap(a)", "initcap(a, ?)"],
        ["ceil(a)", "ceiling(a)", "floor(a)"],
        ["string_agg(a, ?)", "string_agg(a, ? order by b)", "string_agg(distinct a, ?)"],
        ["json_agg(a)", "json_agg(a order by b)", "jsonb_agg(a)"],
        ["date_part(?, a)", "extract(year from a)"],
        ["chr(a)", "decode(a, ?)", "convert(a, ?, ?)"],
    ],
    ids=lambda calls: calls[0],
)
def test_FP_08_a_call_keeps_its_name_and_arguments(calls: list[str]) -> None:
    prints = [fingerprint(f"SELECT {call} FROM t") for call in calls]
    assert [fp.canonical_sql for fp in prints] == [f"select {call} from t" for call in calls]
    assert all(fp.path == "ast" for fp in prints)
    assert fid("SELECT a FROM t WHERE regexp_like(a, $1, 'i')") != fid(
        "SELECT a FROM t WHERE a ~ $1"
    )


def test_FP_09_rows_that_differ_do_not_collapse() -> None:
    text = canon("INSERT INTO t (a, b) VALUES ($1, DEFAULT), ($2, $3)")
    assert text == "insert into t (a, b) values (?, default), (?, ?)"


def test_FP_10_type_modifiers_are_structure() -> None:
    a = fingerprint("SELECT $1::NUMERIC(10, 2)")
    b = fingerprint("SELECT $1::NUMERIC(12, 2)")
    assert "(10, 2)" in a.canonical_sql
    assert a.id != b.id


def test_FP_11_the_four_placeholder_styles_give_one_id() -> None:
    forms = ["$1", "%s", "%(name)s", ":name"]
    assert len({fid(f"SELECT a FROM t WHERE id = {form}") for form in forms}) == 1
    assert "?" not in canon("SELECT x::int FROM t")
    assert canon("SELECT arr[1:n] FROM t").count("?") == 1  # the bound `n` is a name


def test_FP_12_quoted_identifiers_keep_their_case() -> None:
    assert fid("SELECT * FROM USERS") == fid("select * from users")
    assert fid('SELECT "UserId" FROM t') != fid("SELECT userid FROM t")
    assert '"UserId"' in canon('SELECT "UserId" FROM t')


def test_FP_13_comments_do_not_change_the_id() -> None:
    plain = "SELECT a FROM t WHERE b = '-- x'"
    commented = "/* a /* b */ */ SELECT a -- c\nFROM t /* d */ WHERE b = '-- x'"
    assert fid(plain) == fid(commented)
    assert canon(plain) == "select a from t where b = ?"


def test_FP_14_whitespace_and_a_trailing_semicolon_do_not_change_the_id() -> None:
    assert fid("SELECT a FROM t") == fid("  SELECT\n\ta\r\nFROM   t ; ")
    assert fid("SELECT a FROM t WHERE b=-1") == fid("SELECT a FROM t WHERE b = -1")


def test_FP_15_is_forms_keep_their_keyword() -> None:
    text = canon("SELECT a FROM t WHERE b IS NULL AND c IS NOT NULL AND d IS TRUE AND e = true")
    assert "b is null" in text
    assert "c is not null" in text
    assert "d is true" in text
    assert text.endswith("e = ?")


def test_FP_16_order_direction_is_structure_and_limits_are_not() -> None:
    assert fid("SELECT a FROM t ORDER BY a DESC") != fid("SELECT a FROM t ORDER BY a ASC")
    assert fid("SELECT a FROM t LIMIT 10") == fid("SELECT a FROM t LIMIT 20")


def test_FP_17_the_id_formula() -> None:
    fp = fingerprint("SELECT a FROM t WHERE id = 1")
    digest = hashlib.sha256(b"slowquery-fingerprint/2\n" + fp.canonical_sql.encode("utf-8"))
    assert fp.id == digest.hexdigest()[:16]
    assert FINGERPRINT_SCHEME == 2


# --------------------------------------------------------------------------
# Goldens
# --------------------------------------------------------------------------


def golden() -> dict[str, Any]:
    data = json.loads(GOLDEN.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


@pytest.mark.parametrize("key", statements(), ids="-".join)
def test_FP_18_FP_35_golden_entry(key: tuple[str, str]) -> None:
    """The recorded text and the text SQLAlchemy compiles now give the recorded id."""
    [entry] = [e for e in golden()["entries"] if (e["name"], e["driver"]) == key]
    for sql in (entry["statement"], statements()[key]):
        fp = fingerprint(sql)
        assert (fp.canonical_sql, fp.id) == (entry["canonical_sql"], entry["id"])


def test_FP_18_the_golden_file_matches_the_scheme_and_the_statements() -> None:
    data = golden()
    assert data["scheme"] == FINGERPRINT_SCHEME
    assert {(e["name"], e["driver"]) for e in data["entries"]} == set(statements())
    assert len(data["entries"]) == len(statements())


@pytest.mark.parametrize("key", statements(), ids="-".join)
def test_FP_19_canonical_text_form(key: tuple[str, str]) -> None:
    text = canon(statements()[key])
    outside = "".join(text.split('"')[::2])  # every other piece is inside a quoted identifier
    assert outside == outside.lower()
    for sign in ("$", "%(", "%s", "'"):
        assert sign not in outside


# --------------------------------------------------------------------------
# Kinds, paths and the parsed query
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "kind"),
    [
        ("SELECT 1", "select"),
        ("(SELECT 1)", "select"),
        ("WITH a AS (SELECT 1) SELECT * FROM a", "select"),
        ("VALUES (1), (2)", "select"),
        ("TABLE t", "select"),
        ("INSERT INTO t VALUES (1)", "insert"),
        ("UPDATE t SET a = 1", "update"),
        ("DELETE FROM t", "delete"),
        ("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = 1", "merge"),
        ("WITH a AS (INSERT INTO t VALUES (1) RETURNING id) SELECT * FROM a", "insert"),
        ("WITH a AS (SELECT 1) DELETE FROM t", "delete"),
        (
            "WITH a AS (WITH b AS (INSERT INTO t VALUES (1) RETURNING id) SELECT * FROM b), "
            "c AS (DELETE FROM u RETURNING id) SELECT * FROM a, c",
            "insert",  # depth first: `b` is read before `c`
        ),
        ("CALL f(1)", "utility"),
        ("DO $$ select 1 $$", "utility"),
        ("VACUUM t", "utility"),
        ("SET x = 1", "utility"),
        ("SHOW x", "utility"),
        ("SELECT 1; SELECT 2", "utility"),
        ("-- only a comment", "utility"),
    ],
)
def test_FP_23_kinds(sql: str, kind: str) -> None:
    fp = fingerprint(sql)
    assert fp.kind == kind
    assert (fp.path == "keyword") == (kind == "utility")
    assert (fp.query is not None) == (fp.path == "ast" and kind == "select")
    assert is_explainable(fp) == (fp.path == "ast" and kind == "select")


@pytest.mark.parametrize("target", ["n", "TEMP n", "UNLOGGED n"])
def test_FP_23_select_into_makes_no_explain_job(target: str) -> None:
    fp = fingerprint(f"SELECT * INTO {target} FROM t WHERE a = $1")
    assert (fp.kind, fp.path, fp.query) == ("select", "cheap", None)
    assert not is_explainable(fp)


@pytest.mark.parametrize(
    "clause", ["FOR UPDATE", "FOR NO KEY UPDATE", "FOR SHARE", "FOR KEY SHARE", "FOR UPDATE NOWAIT"]
)
def test_FP_24_locking_selects_are_not_explainable(clause: str) -> None:
    fp = fingerprint(f"SELECT a FROM t WHERE id = 1 {clause}")
    assert (fp.path, fp.kind) == ("ast", "select")
    assert fp.query is not None
    assert fp.query.locking
    assert not is_explainable(fp)
    nested = fingerprint(f"SELECT a FROM (SELECT a FROM t {clause}) s")
    assert not is_explainable(nested)
    plain = fingerprint("SELECT a FROM t WHERE id = 1").query
    assert plain is not None
    assert not plain.locking


def test_FP_25_the_ast_cap_is_8192_normalized_characters(parses: Spy) -> None:
    def statement(size: int) -> str:
        head, tail = "select a from t where ", " is null"
        return head + "b" * (size - len(head) - len(tail)) + tail

    under, over = statement(8_192), statement(8_193)
    assert len(normalize(over).text) == 8_193
    assert fingerprint(under).path == "ast"
    assert parses.calls == 1
    fp = fingerprint(over)
    assert (fp.path, fp.kind, fp.query) == ("cheap", "select", None)
    assert not is_explainable(fp)
    assert parses.calls == 1


def test_FP_26_an_unterminated_string_at_the_cut_leaves_no_literal() -> None:
    sql = "SELECT a FROM t WHERE b = '" + "secret" * 12_000 + "'"
    assert len(sql) > 70_000
    fp = fingerprint(sql)
    assert fp.truncated
    assert fp.path == "cheap"
    assert fp.canonical_sql == "select a from t where b = ?" + TRUNCATED_SUFFIX


def test_FP_27_long_canonical_texts_are_stored_cut_and_hashed_whole() -> None:
    columns = ", ".join(f"c{k}" for k in range(4_000))
    a = fingerprint(f"SELECT {columns}, x FROM t")
    b = fingerprint(f"SELECT {columns}, y FROM t")
    assert a.canonical_sql == b.canonical_sql
    assert len(a.canonical_sql) == 16_384
    assert a.canonical_sql.endswith(TRUNCATED_SUFFIX)
    assert a.truncated
    assert b.truncated
    assert a.id != b.id


@pytest.mark.parametrize(
    ("sql", "kind"),
    [
        ("SELECT FROM WHERE id = 5 AND", "select"),
        ("INSERT INTO t (a VALUES (1", "insert"),
        ("UPDATE t SET WHERE", "update"),
    ],
)
def test_FP_28_dml_that_does_not_parse_takes_the_cheap_path(sql: str, kind: str) -> None:
    fp = fingerprint(sql)
    assert (fp.path, fp.kind, fp.query, fp.truncated) == ("cheap", kind, None, False)
    assert fp.canonical_sql == normalize(sql).text


@pytest.mark.parametrize(
    "boom", [None, RecursionError("deep"), ValueError("a sqlglot bug")], ids=repr
)
def test_FP_28_a_parser_failure_of_any_kind_takes_the_cheap_path(
    boom: Exception | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _parse(*_: object, **__: object) -> None:
        if boom is not None:
            raise boom

    monkeypatch.setattr(sqlglot, "parse_one", _parse)
    assert fingerprint("SELECT a FROM t WHERE id = 1") == Fingerprint(
        id=hashlib.sha256(b"slowquery-fingerprint/2\nselect a from t where id = ?").hexdigest()[
            :16
        ],
        canonical_sql="select a from t where id = ?",
        kind="select",
        path="cheap",
        query=None,
        truncated=False,
    )


@pytest.mark.parametrize(
    ("args", "error"),
    [
        ((None, "postgres"), TypeError),
        ((42, "postgres"), TypeError),
        ((b"select 1", "postgres"), TypeError),
        (("", "postgres"), ValueError),
        (("   \n", "postgres"), ValueError),
        (("select 1", "mysql"), ValueError),
    ],
)
def test_FP_29_invalid_input_raises(args: tuple[Any, Any], error: type[Exception]) -> None:
    sql, dialect = args
    with pytest.raises(error):
        fingerprint(sql, dialect=dialect)


def test_FP_31_the_transform_replaces_literals_and_keeps_the_modifier() -> None:
    tree = sqlglot.parse_one(
        "select a, 'x', 7, $$y$$, e'z', x'1F', cast(b as numeric(10, 2)) "
        "from t where c in (1, 2) and d in (cast(1 as int), cast(2 as int)) and e is null",
        read="postgres",
    )
    out = replace_literals(tree)
    assert out.sql(dialect="postgres") == (
        "SELECT a, ?, ?, ?, ?, ?, CAST(b AS DECIMAL(10, 2)) FROM t "
        "WHERE c IN (?) AND d IN (CAST(? AS INT)) AND e IS NULL"
    )
    assert [str(x) for x in out.find_all(exp.Literal)] == ["10", "2"]


def test_FP_32_a_cold_select_parses_once_and_sets_the_query(parses: Spy) -> None:
    fp = fingerprint("SELECT a FROM t WHERE id = 1")
    assert parses.calls == 1
    assert fp.query is not None


def test_FP_33_unicode_identifiers_stay_and_tagged_strings_go() -> None:
    text = canon("SELECT größe, 番目, fn_É(x) FROM tëst WHERE a = $tag$gehéim$tag$")
    assert text == "select größe, 番目, fn_É(x) from tëst where a = ?"


def test_FP_34_deep_nesting_takes_the_cheap_path() -> None:
    fp = fingerprint("SELECT " + "(" * 3_000 + "1" + ")" * 3_000)
    assert (fp.path, fp.kind) == ("cheap", "select")


@pytest.mark.parametrize(
    ("opener", "closer", "depth", "path"),
    [
        ("array[", "]", 6, "ast"),
        ("array[", "]", 7, "cheap"),
        ("array[", "]", 200, "cheap"),
        ("(array[", "])", 7, "cheap"),
        ("varchar(", ")", 6, "ast"),
        ("varchar(", ")", 7, "cheap"),
        ("varchar(", ")", 200, "cheap"),
        ("time(lower(array[", "]))", 4, "cheap"),
        ("lower(", ")", 20, "ast"),
        ("decode(a, b, ", ")", 18, "ast"),
        ("strpos(a, ", ")", 18, "ast"),
    ],
)
def test_FP_34_nested_calls_and_arrays_stay_cheap_to_read(
    opener: str, closer: str, depth: int, path: str
) -> None:
    start = time.perf_counter()
    fp = fingerprint("SELECT " + opener * depth + "1" + closer * depth)
    assert time.perf_counter() - start < 1.0
    assert fp.path == path


def test_FP_34_brackets_side_by_side_are_not_nested() -> None:
    assert fingerprint("SELECT " + ", ".join(["array[1]", "a[1]"] * 20) + " FROM t").path == "ast"


# --------------------------------------------------------------------------
# sqlglot's readings that would break the canonical form
# --------------------------------------------------------------------------


def test_FP_19_a_slice_that_starts_with_a_colon_takes_the_cheap_path() -> None:
    """sqlglot reads ``a[: n]`` as a named placeholder and would write ``a[%(n)s]``."""
    fp = fingerprint("SELECT a[:n] FROM t")
    assert (fp.path, fp.canonical_sql) == ("cheap", "select a[: n] from t")
    assert fp.id != fid("SELECT a[$1] FROM t")


def test_FP_19_an_interval_placeholder_is_not_quoted() -> None:
    """sqlglot writes ``INTERVAL '?'``; the statement's own quotes are gone, so these go too."""
    assert canon("SELECT now() - interval '1 day'").endswith("- interval ?")
    assert canon("SELECT interval '1' day") == "select interval ? day"


# --------------------------------------------------------------------------
# The tokenizer's cases through fingerprint(): PV-03, PV-05, PV-20, FP-36 to FP-38
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ("VACUUM ANALYZE orders", "VACUUM ANALYZE users"),
        ("CALL refresh_a()", "CALL refresh_b()"),
        ("REFRESH MATERIALIZED VIEW mv_a", "REFRESH MATERIALIZED VIEW mv_b"),
        ("SELECT d ?| x FROM t", "SELECT d ? | x FROM t"),
        ("SELECT a[:n] FROM t", "SELECT a[$1] FROM t"),
    ],
)
def test_PV_03_FP_36_different_statements_have_different_ids(a: str, b: str) -> None:
    assert fid(a) != fid(b)


@pytest.mark.parametrize(
    "forms",
    [
        [
            "SELECT 1 FROM t WHERE a=%s",
            "SELECT 1 FROM t WHERE a = %s",
            "SELECT 1 FROM t WHERE a=%(n)s",
        ],
        ["SELECT a %% %(n)s FROM t", "SELECT a % $1 FROM t"],
        ["SELECT arr[1 :n] FROM t", "SELECT arr[1:n] FROM t"],
        [
            "SELECT a FROM t WHERE (a, b) IN (($1, $2), ($3, $4))",
            "SELECT a FROM t WHERE (a, b) IN (($1, $2))",
        ],
        [
            "SELECT a FROM t WHERE id IN (" + ", ".join(f"${k}" for k in range(1, n)) + ")"
            for n in (20_000, 30_000)
        ],
    ],
    ids=["placeholders", "modulo", "slices", "rows", "lists-over-the-cap"],
)
def test_FP_36_FP_38_equivalent_forms_have_one_id(forms: list[str]) -> None:
    assert len({fid(sql) for sql in forms}) == 1


def test_FP_37_a_glued_first_word_is_a_utility_statement() -> None:
    assert fingerprint("select1 * from t").kind == "utility"
    assert fingerprint("; select 1") == fingerprint("select 1")


@pytest.mark.parametrize(
    "literal",
    [
        "'s3cr3t'",
        "E'a\\'s3cr3t'",
        "B'0101'",
        "X'5E'",
        "N's3cr3t'",
        "U&'s3cr3t'",
        "$$s3cr3t$$",
        "$t$s3cr3t$t$",
        "'a'\n's3cr3t'",
        "0x5F",
        "5_555",
        "5e5",
        ".5",
    ],
)
def test_PV_05_no_literal_form_survives_in_the_canonical_text(literal: str) -> None:
    for template in ("SELECT a FROM t WHERE b = {}", "UPDATE t SET b = {}", "CALL f({})"):
        text = canon(template.format(literal))
        assert "s3cr3t" not in text
        assert not set("0123456789'") & set(text), text


@pytest.mark.parametrize("sql", ["SELECT 'a'%s, 'secret'", "SELECT 'secret", "SELECT 1E'secret'"])
def test_PV_20_a_cut_statement_is_never_explainable(sql: str) -> None:
    fp = fingerprint(sql)
    assert (fp.path, fp.truncated) == ("cheap", True)
    assert not is_explainable(fp)
    assert "secret" not in fp.canonical_sql


UTILITY = [
    "ALTER ROLE app WITH PASSWORD 'x'",
    "CREATE ROLE r PASSWORD 'x'",
    "CREATE USER u WITH ENCRYPTED PASSWORD 'x'",
    "CALL f('x')",
    "DO $$ begin end $$",
    "VACUUM t",
    "ANALYZE t",
    "SET x = 'y'",
    "SHOW x",
    "RESET x",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
    "COPY t FROM '/tmp/x'",
    "LISTEN c",
    "NOTIFY c, 'x'",
    "PREPARE p AS SELECT 1",
    "EXECUTE p(1)",
    "COMMENT ON TABLE t IS 'x'",
    "CREATE TABLE t (a int DEFAULT 5)",
]


def test_PV_04_utility_statements_never_reach_sqlglot(
    parses: Spy, monkeypatch: pytest.MonkeyPatch
) -> None:
    others = [Spy(monkeypatch, sqlglot, name) for name in ("parse", "tokenize", "transpile")]
    assert len(UTILITY) == 20
    for sql in UTILITY:
        fp = fingerprint(sql)
        assert (fp.path, fp.kind) == ("keyword", "utility")
        assert fp.canonical_sql == normalize(sql).text
    assert parses.calls + sum(spy.calls for spy in others) == 0


# --------------------------------------------------------------------------
# Caches: FP-30, BD-01, BD-02
# --------------------------------------------------------------------------


def test_FP_30_repeats_skip_the_work(parses: Spy, tokenizer_runs: Spy) -> None:
    one = fingerprint("SELECT a FROM t WHERE id IN (1, 2)")
    assert fingerprint("SELECT a FROM t WHERE id IN (1, 2)") is one
    assert (tokenizer_runs.calls, parses.calls) == (1, 1)
    assert fingerprint("SELECT a FROM t WHERE id IN (1, 2, 3)") is one
    assert (tokenizer_runs.calls, parses.calls) == (2, 1)
    # The second length now has a front entry of its own.
    assert fingerprint("SELECT a FROM t WHERE id IN (1, 2, 3)") is one
    assert (tokenizer_runs.calls, parses.calls) == (2, 1)


def test_BD_01_the_front_cache_holds_1024_statements(tokenizer_runs: Spy) -> None:
    sqls = [f"SELECT a FROM t{k}" for k in range(1_025)]
    for sql in sqls:
        fingerprint(sql)
    assert tokenizer_runs.calls == 1_025
    fingerprint(sqls[1])
    assert tokenizer_runs.calls == 1_025  # still held
    fingerprint(sqls[0])
    assert tokenizer_runs.calls == 1_026  # the least recently used one was evicted
    fingerprint(sqls[1])
    assert tokenizer_runs.calls == 1_026  # the read above moved it to the recent end


def test_BD_01_a_long_statement_is_keyed_by_its_digest() -> None:
    long = "SELECT a FROM t WHERE b = '" + "x" * 5_000 + "'"
    assert module.cache_key(long) == hashlib.sha256(long.encode("utf-8")).digest()
    at_the_limit = "x" * 4_096
    assert module.cache_key(at_the_limit) == at_the_limit
    assert isinstance(module.cache_key(at_the_limit + "x"), bytes)
    assert len(module.cache_key("\ud800" * 5_000)) == 32  # a lone surrogate is still text


def test_BD_02_the_normalized_cache_holds_8_mib_in_lru_order() -> None:
    def entry(size: int) -> Fingerprint:
        return Fingerprint("0" * 16, "é" * (size // 2), "utility", "keyword", None, False)

    mib = 1_024 * 1_024
    cache = module.FingerprintCache(max_entries=2_048, max_bytes=8 * mib)
    for name in "abcdefgh":
        cache.put(name, entry(mib))
    assert cache.total_bytes == 8 * mib
    assert cache.get("a") is not None  # now the most recent
    cache.put("i", entry(mib))
    assert cache.total_bytes == 8 * mib
    assert cache.get("b") is None
    assert cache.get("a") is not None
    cache.put("a", entry(2))  # replacing an entry returns its bytes, so nothing is evicted
    assert cache.total_bytes == 7 * mib + 2
    assert len(cache) == 8
    cache.clear()
    assert (cache.total_bytes, len(cache)) == (0, 0)


def test_BD_02_the_normalized_cache_evicts_on_the_entry_count_too() -> None:
    cache = module.FingerprintCache(max_entries=2, max_bytes=None)
    fp = Fingerprint("0" * 16, "x", "utility", "keyword", None, False)
    for name in "abc":
        cache.put(name, fp)
    assert [cache.get(name) is fp for name in "abc"] == [False, True, True]


def test_BD_02_the_module_caches_have_the_stated_limits() -> None:
    limits = [(c.max_entries, c.max_bytes) for c in (module.FRONT_CACHE, module.NORMALIZED_CACHE)]
    assert limits == [(1_024, None), (2_048, 8 * 1_024 * 1_024)]
    big = "SELECT " + ", ".join(f"{'c' * 60}_{{0}}_{k}" for k in range(240)) + " FROM t"
    for k in range(600):
        fingerprint(big.format(k))
    assert module.NORMALIZED_CACHE.total_bytes <= 8 * 1_024 * 1_024
    assert len(module.NORMALIZED_CACHE) < 600
