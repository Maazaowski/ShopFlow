-- Orders and order_items tables.
-- Demonstrates:
--   - Foreign key constraints (referential integrity)
--   - Check constraints (status enum enforcement at DB level)
--   - Composite index (user_id + created_at) for the "list my orders" query
--   - Partial index (only pending orders) — smaller index, faster pending queries

CREATE TABLE IF NOT EXISTS orders (
    id          UUID        PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id     UUID        NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    status      TEXT        NOT NULL DEFAULT 'pending'
                            CHECK (status IN ('pending','confirmed','processing','shipped','delivered','cancelled')),
    total_price NUMERIC(12,2) NOT NULL CHECK (total_price >= 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Composite index: covers "WHERE user_id = ? ORDER BY created_at DESC"
-- Postgres can use this index for both filtering and sorting simultaneously.
CREATE INDEX idx_orders_user_created ON orders (user_id, created_at DESC);

-- Partial index: only indexes pending/processing orders.
-- Much smaller than a full index on status; ideal when most orders are delivered.
CREATE INDEX idx_orders_active ON orders (user_id, status)
    WHERE status IN ('pending', 'confirmed', 'processing');

CREATE TABLE IF NOT EXISTS order_items (
    id         BIGSERIAL PRIMARY KEY,
    order_id   UUID      NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    product_id TEXT      NOT NULL,
    name       TEXT      NOT NULL,
    quantity   INT       NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(10,2) NOT NULL CHECK (unit_price >= 0)
);

-- Index for fetching all items of an order
CREATE INDEX idx_order_items_order ON order_items (order_id);

CREATE TRIGGER orders_updated_at
    BEFORE UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();
