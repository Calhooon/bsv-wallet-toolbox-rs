-- 009: the broadcast memory's old accepted rows read handed
--
-- Rows written by earlier versions for the members of a batch hold
-- 'accepted' for every member, whatever the answer named. This line reads
-- a provider's 'accepted' as a take (a word about that transaction), so
-- every 'accepted' row a store holds before this pass is turned 'handed'
-- (the transaction was handed to the provider, no word about it): ONE pass
-- a store, behind a done-marker, the row 'broadcast_memory_handed_pass' of
-- monitor_state (migration 004's key and value table; no new table or
-- column).
--
-- The runner reads the marker ahead of the write: when the marker is there
-- nothing is written (an open of a store that has run the pass takes no
-- write lock). When it is absent, both statements run in ONE write
-- transaction (BEGIN IMMEDIATE), so the marker is written in the same write
-- as the turn; a store with no 'accepted' row gets the marker too.
-- Afterwards the pass never runs again: a row written 'accepted' after it
-- is this line's own, from a word that named its txid, and is never
-- touched. seen_at is kept. Each statement also carries the marker's
-- absence in its own condition.

UPDATE broadcast_seen
SET status = 'handed'
WHERE status = 'accepted'
  AND NOT EXISTS (SELECT 1 FROM monitor_state WHERE key = 'broadcast_memory_handed_pass');

INSERT INTO monitor_state (key, value, updated_at)
SELECT 'broadcast_memory_handed_pass', 1, strftime('%Y-%m-%dT%H:%M:%f+00:00', 'now')
WHERE NOT EXISTS (SELECT 1 FROM monitor_state WHERE key = 'broadcast_memory_handed_pass');
