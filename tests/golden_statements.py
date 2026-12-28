"""The statements behind ``tests/golden/fingerprints.json`` (spec 08, section 6.4).

Each SQLAlchemy construct is compiled at test time for the asyncpg and the
psycopg dialect, with ``IN`` lists expanded as at execution. The two drivers
cast bound values differently, so an entry belongs to one driver.

Regenerate the file after a change that raises ``FINGERPRINT_SCHEME`` or moves
the locked sqlglot::

    uv run python -m tests.golden_statements
"""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql as pg
from sqlalchemy.dialects.postgresql import asyncpg, psycopg

GOLDEN = Path(__file__).parent / "golden" / "fingerprints.json"
DIALECTS: dict[str, sa.Dialect] = {"asyncpg": asyncpg.dialect(), "psycopg": psycopg.dialect()}

metadata = sa.MetaData()
users = sa.Table(
    "users",
    metadata,
    sa.Column("id", sa.Integer, primary_key=True),
    sa.Column("email", sa.String),
    sa.Column("active", sa.Boolean),
    sa.Column("created_at", sa.DateTime(timezone=True)),
)
orders = sa.Table(
    "orders",
    metadata,
    sa.Column("id", sa.BigInteger, primary_key=True),
    sa.Column("user_id", sa.Integer),
    sa.Column("status", sa.String),
    sa.Column("total", sa.Numeric(10, 2)),
    sa.Column("doc", pg.JSONB),
)


def in_list(size: int) -> sa.Select[Any]:
    return sa.select(users.c.id, users.c.email).where(users.c.id.in_(range(1, size + 1)))


def multi_insert(rows: int) -> pg.Insert:
    return pg.insert(orders).values(
        [{"id": k, "user_id": k, "status": "new", "total": Decimal("1.50")} for k in range(rows)]
    )


def any_array(size: int) -> sa.Select[Any]:
    return sa.select(users.c.id).where(users.c.id == sa.any_(pg.array(range(1, size + 1))))


def _upsert() -> pg.Insert:
    insert = pg.insert(users).values(id=1, email="a@x.test", active=True)
    return insert.on_conflict_do_update(
        index_elements=[users.c.id], set_={"email": insert.excluded.email}
    ).returning(users.c.id)


def _cte() -> sa.Select[Any]:
    recent = sa.select(orders.c.user_id).where(orders.c.total > Decimal("9.99")).cte("recent")
    return sa.select(users.c.email).join(recent, recent.c.user_id == users.c.id)


CONSTRUCTS: dict[str, sa.sql.ClauseElement] = {
    "in_list": in_list(3),
    "multi_row_insert": multi_insert(2),
    "any_array": any_array(2),
    "join_order_limit": sa.select(users.c.email, orders.c.total)
    .join(orders, orders.c.user_id == users.c.id)
    .where(orders.c.status == "paid", users.c.active.is_(True))
    .order_by(orders.c.total.desc().nulls_last(), users.c.id)
    .limit(20)
    .offset(40),
    "numeric_and_null": sa.select(orders.c.id).where(
        orders.c.total >= Decimal("5.00"), orders.c.status.is_not(None)
    ),
    "between_like_case": sa.select(
        sa.case((orders.c.total > 10, "big"), else_="small"), sa.func.lower(orders.c.status)
    ).where(orders.c.total.between(1, 2), orders.c.status.like("pa%")),
    "exists": sa.select(users.c.id).where(
        sa.exists().where(orders.c.user_id == users.c.id, orders.c.status == "paid")
    ),
    "group_having": sa.select(orders.c.status, sa.func.count(), sa.func.sum(orders.c.total))
    .group_by(orders.c.status)
    .having(sa.func.count() > 5),
    "modulo": sa.select(users.c.id % 7),
    "json_path": sa.select(orders.c.doc["a"].astext).where(orders.c.doc.contains({"a": 1})),
    "for_update": sa.select(orders.c.id).where(orders.c.id == 5).with_for_update(skip_locked=True),
    "update": sa.update(users).where(users.c.id == 5).values(email="b@x.test", active=False),
    "delete": sa.delete(orders).where(orders.c.user_id == 5),
    "upsert": _upsert(),
    "cte": _cte(),
}

HAND_WRITTEN: dict[str, str] = {
    "role_password": "ALTER ROLE app WITH PASSWORD 'hunter2-secret'",
    "call": "CALL charge_card('4111111111111111', 'tok_live')",
    "set_value": "SET LOCAL app.tenant = 'acme'",
    "quoted_identifiers": 'SELECT "UserId", u."Naïve ""x""" FROM "App"."Users" u WHERE "UserId" = 7',
    "interval_and_cast": (
        "SELECT date_trunc('day', created_at), total::numeric(12, 2) FROM orders "
        "WHERE created_at > now() - interval '7 days'"
    ),
    "slice": "SELECT tags[1:3] FROM posts WHERE id = 1",
    "slice_open": "SELECT tags[:n] FROM posts",
    "data_modifying_cte": "WITH d AS (DELETE FROM jobs WHERE id = 1 RETURNING id) SELECT id FROM d",
    "union": "SELECT id FROM a WHERE x = 1 UNION ALL SELECT id FROM b WHERE y = 'z' ORDER BY id",
    "window": "SELECT id, row_number() OVER (PARTITION BY user_id ORDER BY id DESC) FROM orders",
    "unparseable": "SELECT FROM WHERE id = 5 AND",
}


def compile_for(driver: str, statement: sa.sql.ClauseElement) -> str:
    """The text the driver receives, as SQLAlchemy compiles it now."""
    compiled = statement.compile(
        dialect=DIALECTS[driver], compile_kwargs={"render_postcompile": True}
    )
    return str(compiled)


def statements() -> dict[tuple[str, str], str]:
    """``(name, driver)`` to statement text, for every golden entry."""
    found = {
        (name, driver): compile_for(driver, construct)
        for name, construct in CONSTRUCTS.items()
        for driver in DIALECTS
    }
    return found | {(name, "hand"): sql for name, sql in HAND_WRITTEN.items()}


def main() -> None:
    from slowquery_detective.core.fingerprint import FINGERPRINT_SCHEME, fingerprint

    entries = []
    for (name, driver), sql in sorted(statements().items()):
        fp = fingerprint(sql)
        entries.append(
            {
                "name": name,
                "driver": driver,
                "statement": sql,
                "id": fp.id,
                "canonical_sql": fp.canonical_sql,
            }
        )
    payload = {"scheme": FINGERPRINT_SCHEME, "entries": entries}
    text = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
    GOLDEN.write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()
