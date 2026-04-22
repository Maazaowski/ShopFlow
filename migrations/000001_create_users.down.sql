DROP TRIGGER IF EXISTS users_updated_at ON users;
DROP FUNCTION IF EXISTS update_updated_at;
DROP INDEX IF EXISTS idx_users_email;
DROP TABLE IF EXISTS users;
