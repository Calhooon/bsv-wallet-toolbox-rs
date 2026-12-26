PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE proven_txs (
    proven_tx_id INTEGER PRIMARY KEY AUTOINCREMENT,
    txid TEXT NOT NULL UNIQUE,
    height INTEGER NOT NULL,
    idx INTEGER NOT NULL,
    block_hash TEXT NOT NULL,
    merkle_root TEXT NOT NULL,
    merkle_path BLOB NOT NULL,
    raw_tx BLOB NOT NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE proven_tx_reqs (
    proven_tx_req_id INTEGER PRIMARY KEY AUTOINCREMENT,
    proven_tx_id INTEGER REFERENCES proven_txs(proven_tx_id),
    status TEXT NOT NULL DEFAULT 'unknown',
    attempts INTEGER NOT NULL DEFAULT 0,
    notified INTEGER NOT NULL DEFAULT 0,
    txid TEXT NOT NULL UNIQUE,
    batch TEXT,
    history TEXT NOT NULL DEFAULT '{}',
    notify TEXT NOT NULL DEFAULT '{}',
    raw_tx BLOB NOT NULL,
    input_beef BLOB,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE users (
    user_id INTEGER PRIMARY KEY AUTOINCREMENT,
    identity_key TEXT NOT NULL UNIQUE,
    active_storage TEXT NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
INSERT INTO users VALUES(1,'034ddce357c66dc84fda1d81a55a6752ce8a440da08ad8a863b501f12292b68178','0247ff63637ff0d37e437108e0dbe52f2cca65bfa13c265801593617f48ed66af8','2026-12-25T14:10:33.338608+00:00','2026-12-25T14:10:33.338608+00:00');
INSERT INTO users VALUES(2,'0247ff63637ff0d37e437108e0dbe52f2cca65bfa13c265801593617f48ed66af8','0247ff63637ff0d37e437108e0dbe52f2cca65bfa13c265801593617f48ed66af8','2026-12-25T14:10:40.747543+00:00','2026-12-25T14:10:40.747543+00:00');
CREATE TABLE certificates (
    certificate_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    serial_number TEXT NOT NULL,
    type TEXT NOT NULL,
    certifier TEXT NOT NULL,
    subject TEXT NOT NULL,
    verifier TEXT,
    revocation_outpoint TEXT NOT NULL,
    signature TEXT NOT NULL,
    is_deleted INTEGER NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(user_id, type, certifier, serial_number)
);
CREATE TABLE certificate_fields (
    certificate_field_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    certificate_id INTEGER NOT NULL REFERENCES certificates(certificate_id),
    field_name TEXT NOT NULL,
    field_value TEXT NOT NULL,
    master_key TEXT NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(field_name, certificate_id)
);
CREATE TABLE output_baskets (
    basket_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    name TEXT NOT NULL,
    number_of_desired_utxos INTEGER NOT NULL DEFAULT 6,
    minimum_desired_utxo_value INTEGER NOT NULL DEFAULT 10000,
    is_deleted INTEGER NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(name, user_id)
);
INSERT INTO output_baskets VALUES(1,1,'default',6,10000,0,'2026-12-25T14:10:33.338608+00:00','2026-12-25T14:10:33.338608+00:00');
INSERT INTO output_baskets VALUES(2,2,'default',6,10000,0,'2026-12-25T14:10:40.747543+00:00','2026-12-25T14:10:40.747543+00:00');
CREATE TABLE transactions (
    transaction_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    proven_tx_id INTEGER REFERENCES proven_txs(proven_tx_id),
    status TEXT NOT NULL,
    reference TEXT NOT NULL UNIQUE,
    is_outgoing INTEGER NOT NULL,
    satoshis INTEGER NOT NULL DEFAULT 0,
    version INTEGER,
    lock_time INTEGER,
    description TEXT NOT NULL,
    txid TEXT,
    input_beef BLOB,
    raw_tx BLOB,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE commissions (
    commission_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    transaction_id INTEGER NOT NULL UNIQUE REFERENCES transactions(transaction_id),
    satoshis INTEGER NOT NULL,
    key_offset TEXT NOT NULL,
    is_redeemed INTEGER NOT NULL DEFAULT 0,
    locking_script BLOB NOT NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE outputs (
    output_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    transaction_id INTEGER NOT NULL REFERENCES transactions(transaction_id),
    basket_id INTEGER REFERENCES output_baskets(basket_id),
    spendable INTEGER NOT NULL DEFAULT 0,
    change INTEGER NOT NULL DEFAULT 0,
    vout INTEGER NOT NULL,
    satoshis INTEGER NOT NULL,
    provided_by TEXT NOT NULL,
    purpose TEXT NOT NULL,
    type TEXT NOT NULL,
    output_description TEXT,
    txid TEXT,
    sender_identity_key TEXT,
    derivation_prefix TEXT,
    derivation_suffix TEXT,
    custom_instructions TEXT,
    spent_by INTEGER REFERENCES transactions(transaction_id),
    sequence_number INTEGER,
    spending_description TEXT,
    script_length INTEGER,
    script_offset INTEGER,
    locking_script BLOB,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(transaction_id, vout, user_id)
);
CREATE TABLE output_tags (
    output_tag_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    tag TEXT NOT NULL,
    is_deleted INTEGER NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(tag, user_id)
);
CREATE TABLE output_tags_map (
    output_tag_map_id INTEGER PRIMARY KEY AUTOINCREMENT,
    output_tag_id INTEGER NOT NULL REFERENCES output_tags(output_tag_id),
    output_id INTEGER NOT NULL REFERENCES outputs(output_id),
    is_deleted INTEGER NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(output_tag_id, output_id)
);
CREATE TABLE tx_labels (
    tx_label_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    label TEXT NOT NULL,
    is_deleted INTEGER NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(label, user_id)
);
CREATE TABLE tx_labels_map (
    tx_label_map_id INTEGER PRIMARY KEY AUTOINCREMENT,
    tx_label_id INTEGER NOT NULL REFERENCES tx_labels(tx_label_id),
    transaction_id INTEGER NOT NULL REFERENCES transactions(transaction_id),
    is_deleted INTEGER NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(tx_label_id, transaction_id)
);
CREATE TABLE monitor_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event TEXT NOT NULL,
    details TEXT,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE settings (
    settings_id INTEGER PRIMARY KEY AUTOINCREMENT,
    storage_identity_key TEXT NOT NULL,
    storage_name TEXT NOT NULL,
    chain TEXT NOT NULL,
    dbtype TEXT NOT NULL,
    max_output_script INTEGER NOT NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
INSERT INTO settings VALUES(1,'0247ff63637ff0d37e437108e0dbe52f2cca65bfa13c265801593617f48ed66af8','bsv-wallet-cli','mainnet','SQLite',10000,'2026-12-25T14:10:33.247950+00:00','2026-12-25T14:10:33.247950+00:00');
CREATE TABLE sync_states (
    sync_state_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    storage_identity_key TEXT NOT NULL DEFAULT '',
    storage_name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'unknown',
    init INTEGER NOT NULL DEFAULT 0,
    ref_num TEXT NOT NULL UNIQUE,
    sync_map TEXT NOT NULL,
    when_last_sync_started DATETIME,
    satoshis INTEGER,
    error_local TEXT,
    error_other TEXT,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE broadcast_seen (
    txid TEXT NOT NULL,
    provider TEXT NOT NULL,
    status TEXT NOT NULL,
    seen_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (txid, provider)
);
CREATE TABLE broadcast_prefs (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE locked_input_checks (
    output_id INTEGER PRIMARY KEY,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_verdict TEXT,
    last_checked_at DATETIME,
    next_check_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE monitor_state (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL,
    text_value TEXT,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE proof_root_checks (
    txid TEXT PRIMARY KEY,
    height INTEGER NOT NULL,
    merkle_root TEXT NOT NULL,
    checked_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
PRAGMA writable_schema=ON;
CREATE TABLE IF NOT EXISTS sqlite_sequence(name,seq);
DELETE FROM sqlite_sequence;
INSERT INTO sqlite_sequence VALUES('settings',1);
INSERT INTO sqlite_sequence VALUES('users',2);
INSERT INTO sqlite_sequence VALUES('output_baskets',2);
CREATE INDEX idx_proven_txs_block_hash ON proven_txs(block_hash);
CREATE INDEX idx_proven_tx_reqs_status ON proven_tx_reqs(status);
CREATE INDEX idx_proven_tx_reqs_batch ON proven_tx_reqs(batch);
CREATE INDEX idx_proven_tx_reqs_txid ON proven_tx_reqs(txid);
CREATE INDEX idx_transactions_status ON transactions(status);
CREATE INDEX idx_transactions_txid ON transactions(txid);
CREATE INDEX idx_commissions_transaction_id ON commissions(transaction_id);
CREATE INDEX idx_outputs_spendable ON outputs(spendable);
CREATE INDEX idx_output_tags_map_output_id ON output_tags_map(output_id);
CREATE INDEX idx_tx_labels_map_transaction_id ON tx_labels_map(transaction_id);
CREATE INDEX idx_monitor_events_event ON monitor_events(event);
CREATE INDEX idx_sync_states_status ON sync_states(status);
CREATE INDEX idx_sync_states_ref_num ON sync_states(ref_num);
CREATE INDEX idx_broadcast_seen_txid ON broadcast_seen(txid);
CREATE INDEX idx_locked_input_checks_next ON locked_input_checks(next_check_at);
CREATE INDEX idx_transactions_updated_at ON transactions(updated_at);
PRAGMA writable_schema=OFF;
COMMIT;
