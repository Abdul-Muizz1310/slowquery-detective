"""The index candidates of the lab cases (spec 08, sections 9.2 and 19.3) and their DDL."""

from __future__ import annotations

from slowquery_detective.core.ddl import IndexCandidate, IndexKey

LAB_1 = IndexCandidate(schema_name="lab", table="customers", keys=(IndexKey(column="email"),))
LAB_2 = IndexCandidate(
    schema_name="lab",
    table="orders",
    keys=(
        IndexKey(column="customer_id"),
        IndexKey(column="status"),
        IndexKey(column="created_at", descending=True),
    ),
)
LAB_5 = IndexCandidate(
    schema_name="lab", table="customers", keys=(IndexKey(column="email", function="lower"),)
)
RENDERED = {
    LAB_1: 'CREATE INDEX CONCURRENTLY IF NOT EXISTS "ix_customers_email" ON "lab"."customers" '
    'USING btree ("email");',
    LAB_2: "CREATE INDEX CONCURRENTLY IF NOT EXISTS "
    '"ix_orders_customer_id_status_created_at_desc" ON "lab"."orders" '
    'USING btree ("customer_id", "status", "created_at" DESC);',
    LAB_5: 'CREATE INDEX CONCURRENTLY IF NOT EXISTS "ix_customers_lower_email" '
    'ON "lab"."customers" USING btree ((lower("email")));',
}
