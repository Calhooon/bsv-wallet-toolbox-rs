//! Tests for the `review_status()` method on StorageSqlx (MonitorStorage trait).
//!
//! These tests verify the checks performed by review_status:
//! 1. Mark transactions as 'failed' when their proven_tx_req is 'invalid'
//! 2. (REMOVED) Blind release of outputs from failed txs — replaced by UTXO-verified rollback
//! 3. Mark transactions completed when proof exists (proven_tx_req completed with proven_tx_id)

mod held_bytes;

#[cfg(feature = "sqlite")]
mod review_status {
    use std::sync::Arc;

    use bsv_wallet_toolbox_rs::{AuthId, MonitorStorage, StorageSqlx, WalletStorageWriter};
    use chrono::Utc;

    /// Helper: set up an in-memory storage with migrations and a test user.
    async fn setup_storage() -> (Arc<StorageSqlx>, AuthId) {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"0".repeat(64))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();
        let auth = AuthId::with_user_id(&identity_key, user.user_id);
        (Arc::new(storage), auth)
    }

    /// Helper: insert a transaction directly via SQL and return its transaction_id.
    async fn insert_transaction(
        storage: &StorageSqlx,
        user_id: i64,
        txid: &str,
        status: &str,
    ) -> i64 {
        let now = Utc::now();
        let reference = uuid::Uuid::new_v4().to_string();
        let result = sqlx::query(
            r#"
            INSERT INTO transactions (user_id, txid, status, reference, description, satoshis,
                                      version, lock_time, is_outgoing, created_at, updated_at)
            VALUES (?, ?, ?, ?, 'test tx', -1000, 1, 0, 1, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(txid)
        .bind(status)
        .bind(reference)
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .unwrap();
        result.last_insert_rowid()
    }

    /// Helper: insert a proven_tx_req directly via SQL.
    async fn insert_proven_tx_req(
        storage: &StorageSqlx,
        txid: &str,
        status: &str,
        proven_tx_id: Option<i64>,
    ) -> i64 {
        let now = Utc::now();
        let result = sqlx::query(
            r#"
            INSERT INTO proven_tx_reqs (txid, status, proven_tx_id, attempts, history, notified, notify, raw_tx, created_at, updated_at)
            VALUES (?, ?, ?, 0, '{}', 0, '{}', X'01000000', ?, ?)
            "#,
        )
        .bind(txid)
        .bind(status)
        .bind(proven_tx_id)
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .unwrap();
        result.last_insert_rowid()
    }

    /// Helper: insert an output with an optional spent_by reference.
    #[allow(clippy::too_many_arguments)]
    async fn insert_output(
        storage: &StorageSqlx,
        user_id: i64,
        transaction_id: i64,
        txid: &str,
        vout: i32,
        satoshis: i64,
        spendable: bool,
        spent_by: Option<i64>,
    ) -> i64 {
        let now = Utc::now();
        let result = sqlx::query(
            r#"
            INSERT INTO outputs (user_id, transaction_id, txid, vout, satoshis, script_length, script_offset,
                                 type, provided_by, purpose, spendable, change, locking_script,
                                 created_at, updated_at, spent_by)
            VALUES (?, ?, ?, ?, ?, 25, 0, 'P2PKH', 'you', 'change', ?, 0,
                    X'76a914000000000000000000000000000000000000000088ac', ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(transaction_id)
        .bind(txid)
        .bind(vout)
        .bind(satoshis)
        .bind(spendable)
        .bind(now)
        .bind(now)
        .bind(spent_by)
        .execute(storage.writer())
        .await
        .unwrap();
        result.last_insert_rowid()
    }

    // =========================================================================
    // Test 1: Check 1 — Mark transactions as failed when proven_tx_req is invalid
    // =========================================================================

    #[tokio::test]
    async fn test_review_status_marks_tx_failed_when_req_invalid() {
        let (storage, auth) = setup_storage().await;
        let user_id = auth.user_id.unwrap();
        let txid = "aa".repeat(32);

        // Insert a transaction with status 'unproven'
        insert_transaction(&storage, user_id, &txid, "unproven").await;

        // Insert a proven_tx_req with status 'invalid' for the same txid
        insert_proven_tx_req(&storage, &txid, "invalid", None).await;

        // Verify initial state: transaction is 'unproven'
        let row: (String,) = sqlx::query_as("SELECT status FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(row.0, "unproven", "precondition: tx should be unproven");

        // Run review_status (MonitorStorage trait method — no auth needed)
        let result = MonitorStorage::review_status(storage.as_ref())
            .await
            .unwrap();

        // Verify the log mentions marking transactions as failed
        assert!(
            result.log.contains("failed"),
            "Log should mention failed transactions, got: {}",
            result.log
        );

        // Verify: transaction status is now 'failed'
        let row: (String,) = sqlx::query_as("SELECT status FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            row.0, "failed",
            "Transaction should be marked 'failed' when proven_tx_req is 'invalid'"
        );
    }

    // =========================================================================
    // Test 2: Check 2 — Release outputs spent by failed transactions
    // =========================================================================

    #[tokio::test]
    /// Verify that review_status NO LONGER blindly releases outputs from failed txs.
    ///
    /// The old behavior (blanket `UPDATE outputs SET spendable=1 WHERE spent_by IN
    /// (failed txs)`) was removed because it creates a double-spend feedback loop:
    /// inputs consumed on-chain by competing transactions would be re-marked as
    /// spendable, causing the wallet to re-spend them endlessly.
    ///
    /// Inputs from failed txs are now only restored via UTXO-verified rollback paths
    /// in update_transaction_status_after_broadcast and the release rule
    /// (`retire_undeliverable_tx`); abort_abandoned no longer ages out `sending` (0.7.3).
    async fn test_review_status_releases_outputs_from_failed_tx() {
        let (storage, auth) = setup_storage().await;
        let user_id = auth.user_id.unwrap();

        // Create a "source" transaction that produced the output
        let source_txid = "bb".repeat(32);
        let source_tx_id = insert_transaction(&storage, user_id, &source_txid, "completed").await;

        // Create a "spending" transaction that is already failed
        let spending_txid = "cc".repeat(32);
        let spending_tx_id = insert_transaction(&storage, user_id, &spending_txid, "failed").await;

        // Insert an output from source_tx that was locked by the failed spending_tx
        // (spendable=0, spent_by=spending_tx_id)
        insert_output(
            &storage,
            user_id,
            source_tx_id,
            &source_txid,
            0,
            5000,
            false, // not spendable — locked by spending tx
            Some(spending_tx_id),
        )
        .await;

        // Verify precondition: output is locked
        let row: (bool, Option<i64>) =
            sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE txid = ? AND vout = 0")
                .bind(&source_txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert!(!row.0, "precondition: output should not be spendable");
        assert_eq!(
            row.1,
            Some(spending_tx_id),
            "precondition: output should be locked by spending tx"
        );

        // Run review_status
        let result = MonitorStorage::review_status(storage.as_ref())
            .await
            .unwrap();

        // Verify the log does NOT mention releasing outputs (blanket release removed)
        assert!(
            !result.log.contains("Released"),
            "review_status should no longer blindly release outputs from failed txs, got: {}",
            result.log
        );

        // Verify: output remains locked (NOT released by review_status)
        let row: (bool, Option<i64>) =
            sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE txid = ? AND vout = 0")
                .bind(&source_txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert!(
            !row.0,
            "Output should remain locked — review_status no longer blindly releases"
        );
        assert_eq!(
            row.1,
            Some(spending_tx_id),
            "Output spent_by should still reference the failed tx"
        );
    }

    // =========================================================================
    // Test 3: Check 3 — Mark transactions completed when proof exists
    // =========================================================================

    /// Helper: insert a proven_txs row (the proof record) and return its proven_tx_id.
    async fn insert_proven_tx(storage: &StorageSqlx, txid: &str) -> i64 {
        let now = Utc::now();
        let result = sqlx::query(
            r#"
            INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at)
            VALUES (?, 850000, 0, ?, ?, X'deadbeef', X'01000000', ?, ?)
            "#,
        )
        .bind(txid)
        .bind("b".repeat(64))
        .bind("a".repeat(64))
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .unwrap();
        result.last_insert_rowid()
    }

    // =========================================================================
    // Test: UTXO selection excludes 'sending' parent transactions
    // =========================================================================

    #[tokio::test]
    async fn test_sending_tx_change_outputs_excluded_from_utxo_selection() {
        let (storage, auth) = setup_storage().await;
        let user_id = auth.user_id.unwrap();

        let now = Utc::now();

        // Get or create the default basket
        let existing: Option<(i64,)> = sqlx::query_as(
            "SELECT basket_id FROM output_baskets WHERE name = 'default' AND user_id = ?",
        )
        .bind(user_id)
        .fetch_optional(storage.pool())
        .await
        .unwrap();
        let basket_id = match existing {
            Some(row) => row,
            None => {
                sqlx::query("INSERT INTO output_baskets (user_id, name, is_deleted, created_at, updated_at) VALUES (?, 'default', 0, ?, ?)")
                    .bind(user_id)
                    .bind(now)
                    .bind(now)
                    .execute(storage.writer())
                    .await
                    .unwrap();
                sqlx::query_as(
                    "SELECT basket_id FROM output_baskets WHERE name = 'default' AND user_id = ?",
                )
                .bind(user_id)
                .fetch_one(storage.pool())
                .await
                .unwrap()
            }
        };

        // Create a transaction in 'sending' status (stuck broadcast)
        let sending_txid = "ee".repeat(32);
        let sending_tx_id = insert_transaction(&storage, user_id, &sending_txid, "sending").await;

        // Create a change output from the sending transaction (this is the phantom)
        sqlx::query(
            r#"INSERT INTO outputs (user_id, transaction_id, basket_id, txid, vout, satoshis,
                                    script_length, script_offset, type, provided_by, purpose,
                                    spendable, change, locking_script, created_at, updated_at)
               VALUES (?, ?, ?, ?, 1, 50000, 25, 0, 'P2PKH', 'you', 'change', 1, 1,
                       X'76a914000000000000000000000000000000000000000088ac', ?, ?)"#,
        )
        .bind(user_id)
        .bind(sending_tx_id)
        .bind(basket_id.0)
        .bind(&sending_txid)
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .unwrap();

        // Create a completed transaction with a change output (this should be selectable)
        let good_txid = "ff".repeat(32);
        let good_tx_id = insert_transaction(&storage, user_id, &good_txid, "completed").await;

        sqlx::query(
            r#"INSERT INTO outputs (user_id, transaction_id, basket_id, txid, vout, satoshis,
                                    script_length, script_offset, type, provided_by, purpose,
                                    spendable, change, locking_script, created_at, updated_at)
               VALUES (?, ?, ?, ?, 1, 30000, 25, 0, 'P2PKH', 'you', 'change', 1, 1,
                       X'76a914000000000000000000000000000000000000000088ac', ?, ?)"#,
        )
        .bind(user_id)
        .bind(good_tx_id)
        .bind(basket_id.0)
        .bind(&good_txid)
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .unwrap();

        // Query change outputs the same way create_action does (excluding 'sending')
        let rows: Vec<(i64, String)> = sqlx::query_as(
            r#"SELECT o.satoshis, o.txid
               FROM outputs o
               JOIN transactions t ON o.transaction_id = t.transaction_id
               WHERE o.user_id = ? AND o.basket_id = ? AND o.change = 1
                 AND o.spent_by IS NULL AND o.spendable = 1
                 AND t.status IN ('completed', 'unproven')
               ORDER BY o.satoshis ASC"#,
        )
        .bind(user_id)
        .bind(basket_id.0)
        .fetch_all(storage.pool())
        .await
        .unwrap();

        // Only the completed tx's output should be selected
        assert_eq!(
            rows.len(),
            1,
            "Should find exactly 1 selectable change output"
        );
        assert_eq!(rows[0].0, 30000, "Should select the completed tx output");
        assert_eq!(
            rows[0].1, good_txid,
            "Selected output should be from completed tx"
        );
    }

    // =========================================================================
    // Test: abort_abandoned leaves 'sending' transactions to the chain
    // =========================================================================

    #[tokio::test]
    /// Until 0.7.3 abort_abandoned failed a stale 'sending' transaction,
    /// released its inputs on an `is_utxo` hint and wrote off its change. A
    /// 'sending' transaction was handed to the broadcasters and may mine; it
    /// is re-asked on the cadence and retired only by the host's explicit act
    /// (bsv-stack-lean #65). Its change stays out of coin selection while it
    /// is 'sending' (`test_sending_tx_change_outputs_excluded_from_utxo_selection`).
    async fn test_abort_abandoned_leaves_sending_status() {
        use bsv_wallet_toolbox_rs::WalletStorageProvider;

        let (storage, auth) = setup_storage().await;
        let user_id = auth.user_id.unwrap();

        // Configure mock services so is_utxo returns true (default mock behavior)
        let mock = bsv_wallet_toolbox_rs::services::mock::MockWalletServices::builder().build();
        storage.set_services(Arc::new(mock));

        // Create a 'sending' transaction that's old enough to be abandoned
        let old_time = Utc::now() - chrono::Duration::hours(1);
        let txid = "ab".repeat(32);
        let reference = uuid::Uuid::new_v4().to_string();
        let result = sqlx::query(
            r#"INSERT INTO transactions (user_id, txid, status, reference, description, satoshis,
                                          version, lock_time, is_outgoing, created_at, updated_at)
               VALUES (?, ?, 'sending', ?, 'stuck sending tx', -1000, 1, 0, 1, ?, ?)"#,
        )
        .bind(user_id)
        .bind(&txid)
        .bind(&reference)
        .bind(old_time)
        .bind(old_time)
        .execute(storage.writer())
        .await
        .unwrap();
        let tx_id = result.last_insert_rowid();

        // Verify it exists as 'sending'
        let row: (String,) = sqlx::query_as("SELECT status FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(row.0, "sending");

        // Create an input UTXO that was locked by the sending tx
        let source_txid = "cd".repeat(32);
        let source_tx_id = insert_transaction(&storage, user_id, &source_txid, "completed").await;
        insert_output(
            &storage,
            user_id,
            source_tx_id,
            &source_txid,
            0,
            100_000,
            false, // locked by spending tx
            Some(tx_id),
        )
        .await;

        // Create a change output from the sending tx (phantom)
        insert_output(
            &storage, user_id, tx_id, &txid, 1, 90_000,
            true, // marked spendable — this is the bug
            None,
        )
        .await;

        // Run abort_abandoned with a 5-minute timeout (tx is 1 hour old, should be caught)
        MonitorStorage::abort_abandoned(storage.as_ref(), std::time::Duration::from_secs(300))
            .await
            .unwrap();

        // The transaction is still 'sending'
        let row: (String,) = sqlx::query_as("SELECT status FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            row.0, "sending",
            "a stale sending transaction is not aged out"
        );

        // Its change is untouched
        let row: (bool,) =
            sqlx::query_as("SELECT spendable FROM outputs WHERE txid = ? AND vout = 1")
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert!(row.0, "the change row is not rewritten");

        // Its input stays locked by it
        let row: (bool, Option<i64>) =
            sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE txid = ? AND vout = 0")
                .bind(&source_txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert!(!row.0, "the input is not released");
        assert_eq!(
            row.1,
            Some(tx_id),
            "the input stays locked by the sending tx"
        );
    }

    // =========================================================================
    // Test 3: Check 3 — Mark transactions completed when proof exists
    // =========================================================================

    #[tokio::test]
    async fn test_review_status_syncs_completed_proof() {
        let (storage, auth) = setup_storage().await;
        let user_id = auth.user_id.unwrap();
        let txid = crate::held_bytes::txid(0xdd);

        // Insert a transaction with status 'unproven'
        insert_transaction(&storage, user_id, &txid, "unproven").await;

        // Insert a proven_txs record (the actual proof) to satisfy the FK
        // constraint: a path that computes its root, and the record of that
        // root's check, as the store's funnel writes it.
        let proven_tx_id = insert_proven_tx(&storage, &txid).await;
        let path = bsv_rs::transaction::MerklePath::from_coinbase_txid(
            bsv_rs::Txid::from_hex(&txid).unwrap(),
            850_000,
        );
        sqlx::query("UPDATE proven_txs SET merkle_path = ? WHERE proven_tx_id = ?")
            .bind(path.to_binary().unwrap())
            .bind(proven_tx_id)
            .execute(storage.writer())
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO proof_root_checks (txid, height, merkle_root, checked_at) \
             VALUES (?, 850000, ?, ?)",
        )
        .bind(&txid)
        .bind(
            path.compute_root(Some(bsv_rs::Txid::from_hex(&txid).unwrap()))
                .unwrap()
                .to_string(),
        )
        .bind(Utc::now())
        .execute(storage.writer())
        .await
        .unwrap();

        // Insert a proven_tx_req with status 'completed' and proven_tx_id set
        // (simulating that a proof was found and stored)
        insert_proven_tx_req(&storage, &txid, "completed", Some(proven_tx_id)).await;

        crate::held_bytes::hold_txid(&storage, &txid).await;
        // Verify initial state
        let row: (String,) = sqlx::query_as("SELECT status FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(row.0, "unproven", "precondition: tx should be unproven");

        // Run review_status
        let result = MonitorStorage::review_status(storage.as_ref())
            .await
            .unwrap();

        // Verify the log mentions updating statuses
        assert!(
            result.log.contains("completed"),
            "Log should mention completed transactions, got: {}",
            result.log
        );

        // Verify: transaction status is now 'completed'
        let row: (String,) = sqlx::query_as("SELECT status FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            row.0, "completed",
            "Transaction should be marked 'completed' when proven_tx_req has proof"
        );
    }
}
