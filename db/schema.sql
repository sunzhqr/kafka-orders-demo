CREATE TABLE IF NOT EXISTS orders (
    order_uid text primary key,
    date_created timestamptz not null,
    payload jsonb not null,
    created_at timestamptz not null default now()
);

CREATE INDEX IF NOT EXISTS idx_orders_date_crewated ON orders (date_created DESC);
CREATE INDEX IF NOT EXISTS idx_orders_payload_gin ON orders USING gin (payload);

CREATE USER orders WITH PASSWORD 'orders';
GRANT ALL PRIVILEGES ON DATABASE ordersdb TO orders;
GRANT ALL ON SCHEMA public TO orders;
