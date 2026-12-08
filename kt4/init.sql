CREATE TABLE IF NOT EXISTS orders (
    order_uid  TEXT PRIMARY KEY,
    data       JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
