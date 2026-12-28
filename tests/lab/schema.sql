-- The lab data of spec 08, section 19.2. Deterministic: no random(), and statistics that
-- read every row, so plans and costs repeat on one Postgres version.
CREATE SCHEMA lab;
CREATE TABLE lab.customers (
    id bigint PRIMARY KEY,
    email text NOT NULL,
    country text NOT NULL,
    created_at timestamptz NOT NULL
);
CREATE TABLE lab.orders (
    id bigint PRIMARY KEY,
    customer_id bigint NOT NULL,              -- no index and no foreign key, on purpose
    status text NOT NULL,
    total_cents integer NOT NULL,
    created_at timestamptz NOT NULL
);
INSERT INTO lab.customers
SELECT g,
       'c' || g || '@lab.test',
       CASE WHEN g % 1000 = 0 THEN 'NZ' WHEN g % 4 = 0 THEN 'US' WHEN g % 4 = 1 THEN 'DE'
            WHEN g % 4 = 2 THEN 'IN' ELSE 'BR' END,
       timestamptz '2026-01-01 00:00:00+00' + g * interval '7 minutes'
FROM generate_series(1, 50000) AS g;
INSERT INTO lab.orders
SELECT g,
       1 + (g::bigint * 7919) % 50000,
       CASE WHEN g % 100 < 4 THEN 'cancelled' WHEN g % 100 < 14 THEN 'pending'
            WHEN g % 100 < 40 THEN 'shipped' ELSE 'paid' END,
       100 + (g * 37) % 50000,
       timestamptz '2026-01-01 00:00:00+00' + g * interval '1 minute'
FROM generate_series(1, 500000) AS g;
ALTER TABLE lab.customers ALTER COLUMN email SET STATISTICS 10000,
                          ALTER COLUMN country SET STATISTICS 10000;
ALTER TABLE lab.orders ALTER COLUMN customer_id SET STATISTICS 10000,
                       ALTER COLUMN status SET STATISTICS 10000,
                       ALTER COLUMN created_at SET STATISTICS 10000;
ANALYZE lab.customers;
ANALYZE lab.orders;
