-- 010: the records a wallet needs to get going again by itself
--
-- Five tables of records, every one empty when this has run, and the floor.
-- No existing column or row is touched; outputs gets one index. There are no
-- foreign keys, as in 002 to 005.
--
-- A MISSING ROW AND A NULL ARE "NOT KNOWN", never "no": an earlier version of
-- this crate that writes to the store leaves none of these rows. So no column
-- of a fact has a default, and a version writes only what stays true whatever
-- else writes the store. The reads: recovery_reads.rs. This version feeds
-- tx_inputs and action_records.posted (recovery_records.rs) and one kind of
-- action_relations; spends.rs reads the first and the last, no rule the
-- second yet.
--
-- A txid here is lower case, checked by the table, so a read is a plain "="
-- on the index whichever way another table spells its own: lower() goes on the
-- other side. Words (kind, state, status, cause) are open text: a new one
-- needs no migration. No row carries the time it was made or changed: no read
-- asks it, and it would cost every payment. An index on a column that is empty
-- for nearly every row holds the rows that have it.
--
-- tx_inputs: what a transaction spends, one row an input, keyed by the coin
-- ("who else spends this coin", any number of them). There is no index by
-- txid: what a transaction spends is in its own bytes, and a read that starts
-- from the transaction takes its inputs from them and comes here by the key
-- (a store that no longer holds the bytes answers "not known" where the coin
-- has no row). vin is the input's place in the transaction's own bytes. The
-- rows of a transaction are written when its bytes are stored, all in one
-- write, and only from bytes that hash to the txid. A coin with no row here is
-- never a "no": only the bytes, where they are held, say that. An action
-- with no bytes yet has no row: its coins are outputs.spent_by, and nothing is
-- guessed. A NULL vin is a transaction somebody NAMED as the coin's spender
-- and whose bytes are not held: a coin holds as many of those as were named,
-- and none is a "yes". A row with an empty source_txid is a note that the
-- bytes of the txid could not be read, or are not read yet (unread_bytes.rs,
-- whole_index.rs).
--
-- spenders: a transaction that is not the wallet's own and spends one of its
-- coins, or is said to. raw_tx is NULL where its bytes are not held here.
-- proven: 1 its proof met a header when last checked, 0 a check found that it
-- does not. status is its word now, prior_status the word it returns to,
-- height and merkle_root where its proof stood. The status index: the pass
-- over the spenders that still wait.
--
-- action_relations: what an action was made to do to another transaction, by
-- kind, with the word the caller gave. holds: 1 it does, 0 it does not. Found
-- by the action, and by the other txid ("who replaces this").
-- names:<vout> is a coin of the other transaction that an action not signed yet
-- names and the store held no row of (spends.rs).
--
-- output_marks: whether a coin is held out of offer, one row a coin. held: 1
-- it is, 0 it was let go. kind says how the mark was written (by a proof, or
-- by a word), state where it stands, spender_txid and height the spender the
-- mark rests on and its block; the other spenders named are rows of
-- tx_inputs. asks counts the searches made for a spender, refusals the
-- refused spends since the coin was offered again. Found by the coin, by the
-- spender ("what did this proof close"), and by state (the marks that wait).
--
-- action_records: what is known of one action beside its row in transactions.
--   txid             the txid the row was written for
--   posted           its signed bytes went to a broadcaster, alone or inside
--                    another's bundle; written before they leave, and found
--                    by the txid. Not written for a transaction this store
--                    holds a checked proof of: it was mined, so the proof is
--                    the "yes" and the read takes it from there. The write
--                    that takes such a proof away writes it
--   bytes_returned   its signed bytes were given to a caller; this version
--                    does not write it
--                    These two answer yes or not known, never no.
--   taken, take_word a broadcaster took it, and the word it was taken at
--   spends_received  it spends a received coin with no proof
--   over_unproven    it arrived over an ancestor with no proof
--   void_by_word     it was ended by a word, with no evidence
--   ended            it ended; then ended_from (the status it returns to if
--                    what ended it is undone), end_cause, end_detail,
--                    ended_by_txid, ended_height, ended_at. They outlive the
--                    request. Found by ended_by_txid: "what did this
--                    transaction end", when its block is reorganised out.
--   offers, last_offer_at
--                    how often it was offered to the network again
--   asks             how often its proof was asked for once it had ended
--
-- writer_floor: one row, the lowest generation of this crate that may write
-- to the store. A version from this one on reads it when it opens the store
-- (writer_floor.rs); an earlier one does not know it.
--
-- idx_outputs_spent_by: the coins an action spends, read when it is aborted,
-- retired, or listed with its inputs. The spent coins alone, so no read of
-- the unspent ones is planned over it.

CREATE TABLE IF NOT EXISTS tx_inputs (
    source_txid TEXT NOT NULL CHECK (source_txid = lower(source_txid)),
    source_vout INTEGER NOT NULL,
    txid TEXT NOT NULL CHECK (txid = lower(txid)),
    vin INTEGER,
    PRIMARY KEY (source_txid, source_vout, txid)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS spenders (
    txid TEXT PRIMARY KEY CHECK (txid = lower(txid)),
    raw_tx BLOB,
    status TEXT NOT NULL,
    prior_status TEXT,
    proven INTEGER,
    height INTEGER,
    merkle_root TEXT
);

CREATE INDEX IF NOT EXISTS idx_spenders_status ON spenders(status);

CREATE TABLE IF NOT EXISTS action_relations (
    transaction_id INTEGER NOT NULL,
    other_txid TEXT NOT NULL CHECK (other_txid = lower(other_txid)),
    kind TEXT NOT NULL,
    holds INTEGER NOT NULL,
    caller_word TEXT,
    PRIMARY KEY (transaction_id, other_txid, kind)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_action_relations_other ON action_relations(other_txid);

CREATE TABLE IF NOT EXISTS output_marks (
    output_id INTEGER PRIMARY KEY,
    held INTEGER NOT NULL,
    kind TEXT NOT NULL,
    state TEXT NOT NULL,
    spender_txid TEXT CHECK (spender_txid = lower(spender_txid)),
    height INTEGER,
    asks INTEGER,
    refusals INTEGER
);

CREATE INDEX IF NOT EXISTS idx_output_marks_spender ON output_marks(spender_txid)
    WHERE spender_txid IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_output_marks_state ON output_marks(state);

CREATE TABLE IF NOT EXISTS action_records (
    transaction_id INTEGER PRIMARY KEY,
    txid TEXT CHECK (txid = lower(txid)),
    posted INTEGER,
    bytes_returned INTEGER,
    taken INTEGER,
    take_word TEXT,
    spends_received INTEGER,
    over_unproven INTEGER,
    void_by_word INTEGER,
    ended INTEGER,
    ended_from TEXT,
    end_cause TEXT,
    end_detail TEXT,
    ended_by_txid TEXT CHECK (ended_by_txid = lower(ended_by_txid)),
    ended_height INTEGER,
    ended_at DATETIME,
    offers INTEGER,
    last_offer_at DATETIME,
    asks INTEGER
);

CREATE INDEX IF NOT EXISTS idx_action_records_txid ON action_records(txid);

CREATE INDEX IF NOT EXISTS idx_action_records_ended_by ON action_records(ended_by_txid)
    WHERE ended_by_txid IS NOT NULL;

CREATE TABLE IF NOT EXISTS writer_floor (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    generation INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_outputs_spent_by ON outputs(spent_by)
    WHERE spent_by IS NOT NULL;
