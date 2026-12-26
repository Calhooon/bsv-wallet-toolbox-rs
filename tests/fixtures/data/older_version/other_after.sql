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
INSERT INTO proven_txs VALUES(1,'67abb49bdd44ec0799794cd35fb0aa8b7f6f65e1cb7dbb9f945acd00357fae14',620548,0,'14508459b221041eab257d2baaa7459775ba748246c8403609eb708f0e57e74b','67abb49bdd44ec0799794cd35fb0aa8b7f6f65e1cb7dbb9f945acd00357fae14',x'fe047809000101000214ae7f3500cd5a949fbb7dcbe1656f7f8baab05fd34c799907ec44dd9bb4ab67',x'0100000001a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1000000000100ffffffff011c250000000000001976a914abb4a3864fbf5f047abfe8015e1600a7cc80295888ac00000000','2026-12-26T00:04:36.843949+00:00','2026-12-26T00:04:36.843949+00:00');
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
INSERT INTO proven_tx_reqs VALUES(1,NULL,'nosend',0,0,'01660c9629d922e67a659b0db2dc22b036f05c477a8a2274a5e049a89584fe73',NULL,'{}','{"transactionIds":[2]}',x'010000000114ae7f3500cd5a949fbb7dcbe1656f7f8baab05fd34c799907ec44dd9bb4ab67000000006b48304502210087b5ca38c3843cc1f0a288a8d3394050a6a99e86baca874f137d4c957bf140b302207ac5914291b87f42b8afc6121675d42ad079c09228904959864a226e4b962925412103dd655367e5f850a9b3071761ba6f77d54a0565011437415aac1cbe8a76926dfbfeffffff02e8030000000000001976a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac1d210000000000001976a914636bf1d256dc7c667195c279566dcc1ddb58c9e788ac00000000',x'0200beef01fe047809000101000214ae7f3500cd5a949fbb7dcbe1656f7f8baab05fd34c799907ec44dd9bb4ab670101000100000001a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1000000000100ffffffff011c250000000000001976a914abb4a3864fbf5f047abfe8015e1600a7cc80295888ac00000000','2026-12-26T00:04:36.849884+00:00','2026-12-26T00:04:36.849884+00:00');
CREATE TABLE users (
    user_id INTEGER PRIMARY KEY AUTOINCREMENT,
    identity_key TEXT NOT NULL UNIQUE,
    active_storage TEXT NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
INSERT INTO users VALUES(1,'034f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa','034f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa','2026-12-26T00:04:36.838934+00:00','2026-12-26T00:04:36.838934+00:00');
INSERT INTO users VALUES(2,'036360e856310ce5d294e8be33fc807077dc56ac80d95d9cd4ddbd21325eff73f7','034f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa','2026-12-26T00:04:36.858912+00:00','2026-12-26T00:04:36.858912+00:00');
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
INSERT INTO output_baskets VALUES(1,1,'default',6,10000,0,'2026-12-26T00:04:36.838934+00:00','2026-12-26T00:04:36.838934+00:00');
INSERT INTO output_baskets VALUES(2,2,'default',6,10000,0,'2026-12-26T00:04:36.858912+00:00','2026-12-26T00:04:36.858912+00:00');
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
INSERT INTO transactions VALUES(1,1,1,'completed','cbc1b5ec-1242-499b-9b8c-c6c15bc919e6',0,9500,1,0,'a payment in','67abb49bdd44ec0799794cd35fb0aa8b7f6f65e1cb7dbb9f945acd00357fae14',x'0101010114ae7f3500cd5a949fbb7dcbe1656f7f8baab05fd34c799907ec44dd9bb4ab670200beef01fe047809000101000214ae7f3500cd5a949fbb7dcbe1656f7f8baab05fd34c799907ec44dd9bb4ab670101000100000001a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1000000000100ffffffff011c250000000000001976a914abb4a3864fbf5f047abfe8015e1600a7cc80295888ac00000000',x'0100000001a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1000000000100ffffffff011c250000000000001976a914abb4a3864fbf5f047abfe8015e1600a7cc80295888ac00000000','2026-12-26T00:04:36.843709+00:00','2026-12-26T00:04:36.843709+00:00');
INSERT INTO transactions VALUES(2,1,NULL,'nosend','1HvfGOZZrOi5oczd',1,-1023,1,0,'a payment out','01660c9629d922e67a659b0db2dc22b036f05c477a8a2274a5e049a89584fe73',NULL,x'010000000114ae7f3500cd5a949fbb7dcbe1656f7f8baab05fd34c799907ec44dd9bb4ab67000000006b48304502210087b5ca38c3843cc1f0a288a8d3394050a6a99e86baca874f137d4c957bf140b302207ac5914291b87f42b8afc6121675d42ad079c09228904959864a226e4b962925412103dd655367e5f850a9b3071761ba6f77d54a0565011437415aac1cbe8a76926dfbfeffffff02e8030000000000001976a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac1d210000000000001976a914636bf1d256dc7c667195c279566dcc1ddb58c9e788ac00000000','2026-12-26T00:04:36.845945+00:00','2026-12-26T00:04:36.849751+00:00');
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
INSERT INTO outputs VALUES(1,1,1,1,0,1,0,9500,'storage','receive','P2PKH',NULL,'67abb49bdd44ec0799794cd35fb0aa8b7f6f65e1cb7dbb9f945acd00357fae14','037962d45b38e8bcf82fa8efa8432a01f20c9a53e24c7d3f11df197cb8e70926da','cmVjZWl2ZWQtcHJlZml4','cmVjZWl2ZWQtc3VmZml4',NULL,2,NULL,NULL,25,NULL,x'76a914abb4a3864fbf5f047abfe8015e1600a7cc80295888ac','2026-12-26T00:04:36.844224+00:00','2026-12-26T00:04:36.846114+00:00');
INSERT INTO outputs VALUES(2,1,2,NULL,0,0,0,1000,'you','','custom','a payment','01660c9629d922e67a659b0db2dc22b036f05c477a8a2274a5e049a89584fe73',NULL,NULL,NULL,NULL,NULL,NULL,NULL,25,163,x'76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac','2026-12-26T00:04:36.846196+00:00','2026-12-26T00:04:36.849818+00:00');
INSERT INTO outputs VALUES(3,1,2,1,0,1,1,8477,'storage','change','P2PKH','','01660c9629d922e67a659b0db2dc22b036f05c477a8a2274a5e049a89584fe73',NULL,'1weyBFZdvDiJ31lGxKOjlg==','UMX2GrE2bmSUbJB7qV4HXw==',NULL,NULL,NULL,NULL,25,197,x'76a914636bf1d256dc7c667195c279566dcc1ddb58c9e788ac','2026-12-26T00:04:36.846245+00:00','2026-12-26T00:04:36.849853+00:00');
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
INSERT INTO settings VALUES(1,'034f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa','wallet','mainnet','SQLite',10000,'2026-12-26T00:04:36.834417+00:00','2026-12-26T00:04:36.834417+00:00');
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
INSERT INTO broadcast_seen VALUES('67abb49bdd44ec0799794cd35fb0aa8b7f6f65e1cb7dbb9f945acd00357fae14','chain','mined','2026-12-26 00:04:36');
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
INSERT INTO monitor_state VALUES('max_acceptable_proof_height',4294967295,NULL,'2026-12-26 00:04:36');
CREATE TABLE proof_root_checks (
    txid TEXT PRIMARY KEY,
    height INTEGER NOT NULL,
    merkle_root TEXT NOT NULL,
    checked_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
INSERT INTO proof_root_checks VALUES('67abb49bdd44ec0799794cd35fb0aa8b7f6f65e1cb7dbb9f945acd00357fae14',620548,'67abb49bdd44ec0799794cd35fb0aa8b7f6f65e1cb7dbb9f945acd00357fae14','2026-12-26T00:04:36.844080+00:00');
PRAGMA writable_schema=ON;
CREATE TABLE IF NOT EXISTS sqlite_sequence(name,seq);
DELETE FROM sqlite_sequence;
INSERT INTO sqlite_sequence VALUES('settings',1);
INSERT INTO sqlite_sequence VALUES('users',2);
INSERT INTO sqlite_sequence VALUES('output_baskets',2);
INSERT INTO sqlite_sequence VALUES('proven_txs',1);
INSERT INTO sqlite_sequence VALUES('transactions',2);
INSERT INTO sqlite_sequence VALUES('outputs',3);
INSERT INTO sqlite_sequence VALUES('proven_tx_reqs',1);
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
