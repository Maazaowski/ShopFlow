DROP TRIGGER IF EXISTS orders_updated_at ON orders;
DROP INDEX IF EXISTS idx_order_items_order;
DROP INDEX IF EXISTS idx_orders_active;
DROP INDEX IF EXISTS idx_orders_user_created;
DROP TABLE IF EXISTS order_items;
DROP TABLE IF EXISTS orders;
