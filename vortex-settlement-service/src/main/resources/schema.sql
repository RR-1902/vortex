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

-- Transactional Outbox for reliable post-commit Redis balance cache synchronization.
CREATE TABLE IF NOT EXISTS outbox_events (
    outbox_id BIGSERIAL PRIMARY KEY,
    aggregate_type VARCHAR(32) NOT NULL,
    aggregate_id VARCHAR(64) NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    payload JSONB NOT NULL,
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;

-- Remaining unspent hold per order. Placed when the engine logs the order (ORDER_HOLD), reduced by each
-- trade in the same transaction as the settlement, released to available when the order finishes.
CREATE TABLE IF NOT EXISTS order_holds (
    order_id BIGINT PRIMARY KEY,
    account_id BIGINT NOT NULL,
    asset VARCHAR(16) NOT NULL,
    remaining NUMERIC(20, 0) NOT NULL CHECK (remaining >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
