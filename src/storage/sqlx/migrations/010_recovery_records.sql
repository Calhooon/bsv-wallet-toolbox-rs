-- 010: the records a wallet needs to get going again by itself
--
-- Five tables of records, every one empty when this has run. Nothing of this version
-- reads or writes them, so no answer changes; a later version fills them
-- with no migration of its own. No existing table, column or row is touched.
--
-- An absent row and a NULL both mean "not recorded", never "no". Every
-- column of words is open text: a new word needs no migration. There are no
-- foreign keys, as in 002 to 005.
--
-- tx_inputs: what a transaction spends, one row an input, found by the
-- outpoint. A row is keyed by the transaction's txid when it was read from
-- its bytes, or by the action (transactions.transaction_id) while that
-- action has no txid yet: exactly one of the two is set, and the write that
-- signs the action replaces its rows by rows of the txid. The other txids
-- at the same outpoint are the transactions it competes with.
--
-- spenders: a transaction that is not the wallet's own and spends one of
-- its coins, or is said to. raw_tx is NULL where the bytes are not held here:
-- proven_txs holds them, or they have not been fetched yet. status is its
-- word now, prior_status the word it returns to, height and merkle_root
-- where its proof stood when last checked.
--
-- action_relations: what an action was made to do to another transaction, or
-- another did to it, by the kind of the relation, with the word the caller
-- gave for it. The other side is a txid, which every store of a sync knows
-- alike.
--
-- output_marks: why a coin is held out of offer. kind says how the mark was
-- written (by a proof, or by a word), state where it stands now, and
-- spender_txid and height name the spender and its block when known. asks
-- counts the searches made for a spender, refusals the refused spends since
-- the coin was offered again.
--
-- action_records: what is known of one action beside its row in
-- transactions.
--   post_record        whether its bytes were ever posted
--   bytes_returned_at  when its bytes were given to the caller
--   take_word          the word a broadcaster took it at
--   spends_received    1: it spends a received coin with no proof
--   over_unproven      1: it arrived over an ancestor with no proof
--   void_by_word       1: it was ended by a word, with no evidence
--   ended_from, end_cause, end_detail, ended_by_txid, ended_height, ended_at
--                      the status it had before it ended and returns to if
--                      what ended it is undone, why it ended, the
--                      transaction that ended it, the chain's height and the
--                      time; they outlive the request
--   offers, last_offer_at
--                      how often it was offered to the network again
--   asks               how often its proof was asked for once it had ended
--
-- writer_floor: one row, the lowest generation of this crate that may write
-- to the store. The write that makes these tables fills it and puts on every
-- table the triggers that read it (writer_floor.rs).

CREATE TABLE IF NOT EXISTS tx_inputs (
    tx_input_id INTEGER PRIMARY KEY AUTOINCREMENT,
    txid TEXT,
    transaction_id INTEGER,
    vin INTEGER NOT NULL,
    source_txid TEXT NOT NULL,
    source_vout INTEGER NOT NULL,
    CHECK ((txid IS NULL) <> (transaction_id IS NULL)),
    UNIQUE (txid, vin),
    UNIQUE (transaction_id, vin)
);

CREATE INDEX IF NOT EXISTS idx_tx_inputs_outpoint ON tx_inputs(source_txid, source_vout);

CREATE TABLE IF NOT EXISTS spenders (
    txid TEXT PRIMARY KEY,
    raw_tx BLOB,
    status TEXT NOT NULL,
    prior_status TEXT,
    height INTEGER,
    merkle_root TEXT,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_spenders_status ON spenders(status);

CREATE TABLE IF NOT EXISTS action_relations (
    transaction_id INTEGER NOT NULL,
    other_txid TEXT NOT NULL,
    kind TEXT NOT NULL,
    caller_word TEXT,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (transaction_id, other_txid, kind)
);

CREATE INDEX IF NOT EXISTS idx_action_relations_other ON action_relations(other_txid);

CREATE TABLE IF NOT EXISTS output_marks (
    output_id INTEGER PRIMARY KEY,
    spender_txid TEXT,
    kind TEXT NOT NULL,
    state TEXT NOT NULL,
    height INTEGER,
    asks INTEGER NOT NULL DEFAULT 0,
    refusals INTEGER NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_output_marks_spender ON output_marks(spender_txid);

CREATE TABLE IF NOT EXISTS action_records (
    transaction_id INTEGER PRIMARY KEY,
    post_record TEXT,
    bytes_returned_at DATETIME,
    take_word TEXT,
    spends_received INTEGER,
    over_unproven INTEGER,
    void_by_word INTEGER,
    ended_from TEXT,
    end_cause TEXT,
    end_detail TEXT,
    ended_by_txid TEXT,
    ended_height INTEGER,
    ended_at DATETIME,
    offers INTEGER NOT NULL DEFAULT 0,
    last_offer_at DATETIME,
    asks INTEGER NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS writer_floor (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    generation INTEGER NOT NULL
);
