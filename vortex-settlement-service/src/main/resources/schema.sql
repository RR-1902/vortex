-- Vortex Settlement Service — PostgreSQL 18.7 ACID Double-Entry Ledger Schema
-- Fixed-point NUMERIC(20, 8) / BIGINT minor-unit safe ledger with strict non-negative invariants.

CREATE TABLE IF NOT EXISTS accounts (
    account_id BIGINT NOT NULL,
    asset VARCHAR(16) NOT NULL,
    available NUMERIC(20, 0) NOT NULL CHECK (available >= 0),
    locked NUMERIC(20, 0) NOT NULL CHECK (locked >= 0),
    version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (account_id, asset)
);

CREATE TABLE IF NOT EXISTS trades (
    trade_id BIGINT PRIMARY KEY,
    event_id VARCHAR(128) NOT NULL UNIQUE,
    symbol_id INTEGER NOT NULL,
    buy_order_id BIGINT NOT NULL,
    sell_order_id BIGINT NOT NULL,
    buyer_account_id BIGINT NOT NULL,
    seller_account_id BIGINT NOT NULL,
    price NUMERIC(20, 0) NOT NULL CHECK (price > 0),
    quantity NUMERIC(20, 0) NOT NULL CHECK (quantity > 0),
    base_asset VARCHAR(16) NOT NULL,
    quote_asset VARCHAR(16) NOT NULL,
    executed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id BIGSERIAL PRIMARY KEY,
    trade_id BIGINT REFERENCES trades(trade_id),
    account_id BIGINT NOT NULL,
    asset VARCHAR(16) NOT NULL,
    bucket VARCHAR(16) NOT NULL CHECK (bucket IN ('AVAILABLE', 'LOCKED')),
    delta NUMERIC(20, 0) NOT NULL,
    reason VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_account_asset ON ledger_entries (account_id, asset);
CREATE INDEX IF NOT EXISTS idx_ledger_entries_trade_id ON ledger_entries (trade_id);

-- Idempotent Kafka consumer guard: inserted in the SAME transaction as balance & ledger updates.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id VARCHAR(128) PRIMARY KEY,
    event_type VARCHAR(32) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Removed in ADR 0014: outbox_events was written for every trade and never read (Redis follows the Kafka
-- event stream instead). Databases created from an earlier version of this file still have it; dropping the
-- table also drops its index idx_outbox_unpublished.
DROP TABLE IF EXISTS outbox_events;

-- Remaining unspent hold per order. Placed when the engine logs the order (ORDER_HOLD), reduced by each
-- trade in the same transaction as the settlement, released to available when the order finishes.
CREATE TABLE IF NOT EXISTS order_holds (
    order_id BIGINT PRIMARY KEY,
    account_id BIGINT NOT NULL,
    asset VARCHAR(16) NOT NULL,
    remaining NUMERIC(20, 0) NOT NULL CHECK (remaining >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ADR 0018 (third review, H1): the amount an ORDER_HOLD locked, so that a redelivered ORDER_HOLD can be compared
-- with what was applied the first time. NULL on rows written before the column existed (not compared).
ALTER TABLE order_holds ADD COLUMN IF NOT EXISTS amount NUMERIC(20, 0);

-- ADR 0018 (third review, M1): what each deposit was. The deposit's processed_events key is "deposit:<eventId>",
-- so a deposit id can never be mistaken for an engine event id (or the reverse); this row is what a redelivered
-- deposit is compared with before Redis is credited again.
CREATE TABLE IF NOT EXISTS deposits (
    event_id VARCHAR(128) PRIMARY KEY,
    account_id BIGINT NOT NULL,
    asset VARCHAR(16) NOT NULL,
    amount NUMERIC(20, 0) NOT NULL CHECK (amount > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ADR 0018 (third review, M2): the identity of each topic a consumer group of the ledger reads. Kafka deletes a
-- group's committed offsets together with a deleted topic, so a recreated topic is otherwise indistinguishable
-- from a first start; the settlement service refuses to start when the topic id differs from the one recorded.
CREATE TABLE IF NOT EXISTS consumer_topics (
    group_id VARCHAR(255) NOT NULL,
    topic VARCHAR(255) NOT NULL,
    topic_id VARCHAR(64) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (group_id, topic)
);
