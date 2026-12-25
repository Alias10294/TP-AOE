CREATE TABLE IF NOT EXISTS orders (
    order_id UUID PRIMARY KEY,
    customer_id VARCHAR(128) NOT NULL CHECK (length(trim(customer_id)) > 0),
    amount NUMERIC(14, 2) NOT NULL CHECK (amount > 0),
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS ledger_entries (
    order_id UUID PRIMARY KEY REFERENCES orders(order_id),
    customer_id VARCHAR(128) NOT NULL,
    amount NUMERIC(14, 2) NOT NULL CHECK (amount > 0),
    event_created_at TIMESTAMPTZ NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    worker_id VARCHAR(253) NOT NULL,
    kafka_partition INTEGER NOT NULL CHECK (kafka_partition >= 0),
    kafka_offset BIGINT NOT NULL CHECK (kafka_offset >= 0)
);

CREATE INDEX IF NOT EXISTS ledger_entries_worker_idx ON ledger_entries(worker_id);
