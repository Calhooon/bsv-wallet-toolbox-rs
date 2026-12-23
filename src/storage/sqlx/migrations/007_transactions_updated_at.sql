-- 007: an index on transactions(updated_at)
--
-- No read of this line seeks it: the stable line's does.
--
-- The stable line's migration of this name, byte for byte its statement, so
-- a store of either line holds the same index. IF NOT EXISTS: applied on
-- migrate() AND on make_available().

CREATE INDEX IF NOT EXISTS idx_transactions_updated_at ON transactions(updated_at);
