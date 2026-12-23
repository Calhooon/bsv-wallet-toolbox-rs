-- 007: an index on transactions(updated_at)
--
-- The spender search's mark (stored_spenders.rs, mark_of) reads the highest
-- transaction id and the newest updated_at of the store's transactions. With
-- no index on updated_at that read walks every row of transactions, whose
-- rows hold whole transactions and their input BEEFs. With this index each
-- half of the mark is a seek: the read does not grow with the store.
--
-- The stable line's migration of this name, byte for byte its statement, so
-- a store of either line holds the same index. IF NOT EXISTS: applied on
-- migrate() AND on make_available().

CREATE INDEX IF NOT EXISTS idx_transactions_updated_at ON transactions(updated_at);
