#[cfg(test)]
mod tests {
    use super::super::*;

    /// The announce of a transaction no row holds the bytes of opens no
    /// write; one whose request alone lacks them opens the one that rights it.
    #[tokio::test]
    async fn an_announce_with_no_bytes_to_send_opens_no_write() {
        for (in_action, writes) in [(false, 0), (true, 1)] {
            let store = StorageSqlx::in_memory().await.unwrap();
            store.migrate("test", &"0".repeat(64)).await.unwrap();
            let raw = crate::proof_leaf::tx_of_len(65, 1);
            let txid = crate::proof_leaf::txid_of(&raw);
            let (user, _) = store.find_or_insert_user("02aa").await.unwrap();
            let action = "INSERT INTO transactions (user_id, status, reference, is_outgoing, \
                 satoshis, txid, description, raw_tx) VALUES (?, 'unproven', 'r', 1, 1, ?, 'd', ?)";
            let action = sqlx::query(action).bind(user.user_id).bind(&txid);
            let action = action.bind(in_action.then(|| raw.clone()));
            action.execute(store.writer()).await.unwrap();
            let request = "INSERT INTO proven_tx_reqs (txid, status, raw_tx) \
                 VALUES (?, 'unmined', x'010203')";
            let request = sqlx::query(request).bind(&txid);
            request.execute(store.writer()).await.unwrap();

            let before = store.writer_acquires();
            let built = store.beef_to_announce(&txid).await;
            assert_eq!(store.writer_acquires() - before, writes, "{in_action}");
            let kept: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM proven_tx_reqs")
                .fetch_one(store.pool())
                .await
                .unwrap();
            if in_action {
                assert_eq!(kept, raw);
            } else {
                assert!(matches!(built, Err(Error::NotFound { .. })), "{built:?}");
                assert_eq!(kept, [1, 2, 3]);
            }
        }
    }

    /// Every statement the migration list runs at open is a schema
    /// statement with its own `IF NOT EXISTS` (no write lock on a store that
    /// has it) or a data statement with a read ahead of it, built from its
    /// own condition, whose `SET` clause holds no `WHERE`. A new data
    /// statement the guard cannot read fails here.
    #[test]
    fn every_migration_statement_is_if_not_exists_or_guarded() {
        use crate::storage::sqlx::broadcast_seen::{data_statement_guard, migration_statements};
        for (name, sql) in MIGRATIONS {
            // 009 runs as one write behind its marker's read (`handed_pass`).
            if *name == crate::storage::sqlx::handed_pass::MIGRATION_009_NAME {
                continue;
            }
            for statement in migration_statements(sql) {
                let upper = statement.to_ascii_uppercase();
                let schema = upper.starts_with("CREATE TABLE IF NOT EXISTS ")
                    || upper.starts_with("CREATE INDEX IF NOT EXISTS ");
                if schema {
                    continue;
                }
                let guard = data_statement_guard(&statement).unwrap_or_else(|| {
                    panic!("{name}: neither IF NOT EXISTS nor guarded: {statement}")
                });
                let (_, condition) = statement.split_once("WHERE").unwrap();
                assert!(
                    guard.ends_with(&format!("WHERE {})", condition.trim())),
                    "{name}: {guard}"
                );
            }
        }
    }

    /// A tracker that answers every root valid.
    struct AnyRoot;

    #[async_trait]
    impl ChainTracker for AnyRoot {
        async fn is_valid_root_for_height(
            &self,
            _root: &str,
            _height: u32,
        ) -> std::result::Result<bool, bsv_rs::transaction::ChainTrackerError> {
            Ok(true)
        }

        async fn current_height(
            &self,
        ) -> std::result::Result<u32, bsv_rs::transaction::ChainTrackerError> {
            Ok(1)
        }
    }

    /// One store, two handles (bsv-wallet-cli #44: one store per file per
    /// process): the chain tracker, the services, the settings and the
    /// identity set through one handle are seen through the other, cleared
    /// as well; the two hold one broadcast memory and one writer.
    #[tokio::test]
    async fn the_tracker_services_and_settings_set_on_one_handle_are_seen_by_the_other() {
        let a = StorageSqlx::in_memory().await.unwrap();
        let b = a.clone();
        assert!(b.get_chain_tracker().await.is_none());
        assert!(b.get_services().is_err());

        let tracker: Arc<dyn ChainTracker> = Arc::new(AnyRoot);
        a.set_chain_tracker(tracker.clone()).await;
        let seen = b.get_chain_tracker().await.expect("set through a");
        assert!(Arc::ptr_eq(&seen, &tracker));
        b.clear_chain_tracker().await;
        assert!(a.get_chain_tracker().await.is_none(), "cleared through b");

        let services: Arc<dyn WalletServices> =
            Arc::new(crate::services::mock::MockWalletServices::new());
        b.set_services(services.clone());
        assert!(Arc::ptr_eq(&a.get_services().unwrap(), &services));

        a.migrate("shared", &"02".repeat(33)).await.unwrap();
        assert_eq!(b.storage_identity_key(), "02".repeat(33));
        assert_eq!(b.storage_name(), "shared");
        assert_eq!(b.get_settings().storage_name, "shared");
        let copy = b.get_settings();
        a.make_available().await.unwrap();
        b.make_available().await.unwrap();
        assert_eq!(copy.storage_identity_key, "02".repeat(33));
        assert_eq!(a.get_settings(), b.get_settings());

        assert!(Arc::ptr_eq(
            &a.sqlx_broadcast_memory(),
            &b.sqlx_broadcast_memory()
        ));
        let held = a.writer().acquire().await.unwrap();
        assert_eq!(b.writer().num_idle(), 0, "one writer connection");
        drop(held);
    }

    /// Review 4 G7 of #44: `get_settings`, `storage_identity_key` and
    /// `storage_name` lent references out of their locks through `unsafe`,
    /// so with shared handles a second handle's `make_available` (or
    /// `migrate`) could free a value another was reading. They return owned
    /// copies now, taken under the lock. Two handles: one replaces the
    /// settings, the identity and the name with changing values, over and
    /// over, while four threads read them through the other; every value
    /// read is one that was written, whole.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reads_through_one_handle_race_make_available_through_another() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("g7.db").to_string_lossy().to_string();
        let a = StorageSqlx::open(&path).await.unwrap();
        let b = a.clone();
        let name = |i: usize| format!("store-{}", i % 7);
        let key = |i: usize| format!("{:02x}", i % 5).repeat(33);
        a.migrate(&name(0), &key(0)).await.unwrap();
        a.make_available().await.unwrap();

        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let b = b.clone();
                let done = Arc::clone(&done);
                std::thread::spawn(move || {
                    let names: HashSet<String> = (0..7).map(name).collect();
                    let keys: HashSet<String> = (0..5).map(key).collect();
                    let mut reads = 0u64;
                    while !done.load(std::sync::atomic::Ordering::SeqCst) {
                        let settings = b.get_settings();
                        assert!(names.contains(&settings.storage_name), "{settings:?}");
                        assert!(keys.contains(&settings.storage_identity_key));
                        assert!(names.contains(&b.storage_name()));
                        assert!(keys.contains(&b.storage_identity_key()));
                        reads += 1;
                    }
                    reads
                })
            })
            .collect();

        for i in 1..300 {
            if i % 10 == 0 {
                a.migrate(&name(i), &key(i)).await.unwrap();
            } else {
                sqlx::query("UPDATE settings SET storage_name = ?, updated_at = ?")
                    .bind(name(i))
                    .bind(Utc::now())
                    .execute(a.writer())
                    .await
                    .unwrap();
            }
            a.make_available().await.unwrap();
            b.make_available().await.unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        for reader in readers {
            assert!(reader.join().expect("a reader saw a whole value") > 0);
        }
    }

    /// Review 2 F4 of #44: a begin that fails for anything but busy keeps
    /// the `Database error:` prefix these sites answered before #44. The
    /// pool's one connection is already inside a transaction, so SQLite
    /// refuses `BEGIN IMMEDIATE` (code 1, not busy).
    #[tokio::test]
    async fn a_non_busy_begin_failure_is_a_database_error() {
        let in_a_transaction = SqlitePoolOptions::new()
            .max_connections(1)
            .after_connect(|conn, _meta| {
                Box::pin(async move {
                    sqlx::query("BEGIN").execute(&mut *conn).await?;
                    Ok(())
                })
            })
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let err = match begin_immediate(&in_a_transaction).await {
            Ok(_) => panic!("a transaction within a transaction"),
            Err(e) => e,
        };
        assert!(matches!(err, Error::DatabaseError(_)), "{err:?}");
        assert!(err.to_string().starts_with("Database error: "), "{err}");
        assert!(
            err.to_string()
                .contains("cannot start a transaction within a transaction"),
            "{err}"
        );
    }

    /// The begin/commit mapping: busy is `StoreBusy`, anything else
    /// `DatabaseError` with the error's text.
    #[test]
    fn a_begin_or_commit_error_is_store_busy_only_when_busy() {
        let err = write_tx_error(sqlx::Error::PoolTimedOut);
        assert!(
            matches!(
                err,
                Error::StoreBusy {
                    reason: StoreBusyReason::WriterNotAcquired
                }
            ),
            "{err:?}"
        );
        let err = write_tx_error(sqlx::Error::Protocol("a broken pipe".to_string()));
        assert!(matches!(err, Error::DatabaseError(_)), "{err:?}");
        assert!(err.to_string().starts_with("Database error: "), "{err}");
        assert!(err.to_string().contains("a broken pipe"), "{err}");
    }

    /// Only a timeout acquiring the WRITER is busy: a reader pool of one,
    /// held, and a second read times out on the reader pool. That is the
    /// plain SQLx error, not `StoreBusy`.
    #[tokio::test]
    async fn a_reader_pool_timeout_is_not_store_busy() {
        let store = StorageSqlx::connect(
            "sqlite::memory:",
            1,
            Some(std::time::Duration::from_millis(200)),
        )
        .await
        .unwrap();
        let _held = store.pool().acquire().await.unwrap();

        let err = store.find_user("02ab").await.unwrap_err();
        assert!(matches!(err, Error::SqlxError(_)), "{err:?}");
        assert!(!err.to_string().starts_with("Store busy"), "{err}");
        assert!(err.to_string().contains("pool timed out"), "{err}");
    }

    /// The writer's single-statement path: with the writer held, a
    /// single-statement write waits the ceiling and answers
    /// `StoreBusy` (`WriterNotAcquired`) at its acquire.
    #[tokio::test]
    async fn the_writer_not_acquired_for_one_statement_is_store_busy() {
        let store = StorageSqlx::in_memory().await.unwrap();
        let held = store.write_tx().await.unwrap();

        let started = std::time::Instant::now();
        let err = store.log_monitor_event("busy", None).await.unwrap_err();
        assert!(
            started.elapsed() >= std::time::Duration::from_millis(4500),
            "it waited the ceiling"
        );
        assert!(
            matches!(
                err,
                Error::StoreBusy {
                    reason: StoreBusyReason::WriterNotAcquired
                }
            ),
            "{err:?}"
        );
        held.rollback().await.unwrap();
    }

    // =============================================================================
    // Services Integration Tests
    // =============================================================================

    #[tokio::test]
    async fn test_get_services_without_set_returns_error() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // get_services without set_services should return error
        let result = storage.get_services();
        assert!(result.is_err());
        match result {
            Err(Error::InvalidOperation(msg)) => {
                assert!(
                    msg.contains("setServices"),
                    "Error message should mention setServices: {}",
                    msg
                );
            }
            Err(e) => panic!("Expected InvalidOperation error, got: {}", e),
            Ok(_) => panic!("Expected error, got Ok"),
        }
    }

    #[tokio::test]
    async fn test_set_and_get_services() {
        use crate::services::{Chain, Services};

        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // Create a services instance
        let services = Arc::new(
            Services::with_options(Chain::Main, crate::services::arcade_test_options()).unwrap(),
        );

        // Set services
        storage.set_services(services.clone());

        // Get services should now work
        let retrieved = storage.get_services();
        assert!(retrieved.is_ok());

        // Verify we can call a method on the retrieved services
        let retrieved_services = retrieved.unwrap();
        let script_hash = retrieved_services.hash_output_script(&[0x76, 0xa9]);
        assert!(!script_hash.is_empty());
    }

    #[tokio::test]
    async fn test_set_services_replaces_previous() {
        use crate::services::{Chain, Services};

        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // Set first services instance
        let services1 = Arc::new(
            Services::with_options(Chain::Main, crate::services::arcade_test_options()).unwrap(),
        );
        storage.set_services(services1);

        // Verify first services
        let retrieved1 = storage.get_services().unwrap();
        let hash1 = retrieved1.hash_output_script(&[0x76]);

        // Set second services instance (replaces first)
        let services2 = Arc::new(
            Services::with_options(Chain::Test, crate::services::arcade_test_options()).unwrap(),
        );
        storage.set_services(services2);

        // Get services again - should still work (services were replaced)
        let retrieved2 = storage.get_services().unwrap();
        let hash2 = retrieved2.hash_output_script(&[0x76]);

        // Both should produce the same hash (hash_output_script is deterministic)
        assert_eq!(hash1, hash2);
    }

    // =============================================================================
    // TrxToken / Transaction Scope Tests
    // =============================================================================

    #[tokio::test]
    async fn test_begin_transaction() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let token = storage.begin_transaction().await.unwrap();
        assert!(token.id() > 0);
    }

    #[tokio::test]
    async fn test_commit_transaction() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let token = storage.begin_transaction().await.unwrap();
        let result = storage.commit_transaction(token).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_rollback_transaction() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let token = storage.begin_transaction().await.unwrap();
        let result = storage.rollback_transaction(token).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_trx_token_uniqueness() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let token1 = storage.begin_transaction().await.unwrap();
        let token2 = storage.begin_transaction().await.unwrap();
        assert_ne!(token1.id(), token2.id());
        storage.commit_transaction(token1).await.unwrap();
        storage.commit_transaction(token2).await.unwrap();
    }

    #[tokio::test]
    async fn test_commit_invalid_token() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let bogus_token = TrxToken::new();
        let result = storage.commit_transaction(bogus_token).await;
        assert!(result.is_err());
        match result {
            Err(Error::InvalidOperation(msg)) => {
                assert!(
                    msg.contains("Unknown transaction token"),
                    "Error should mention unknown token: {}",
                    msg
                );
            }
            Err(e) => panic!("Expected InvalidOperation error, got: {}", e),
            Ok(_) => panic!("Expected error for invalid token"),
        }
    }

    #[tokio::test]
    async fn test_rollback_invalid_token() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();
        let bogus_token = TrxToken::new();
        let result = storage.rollback_transaction(bogus_token).await;
        assert!(result.is_err());
        match result {
            Err(Error::InvalidOperation(msg)) => {
                assert!(
                    msg.contains("Unknown transaction token"),
                    "Error should mention unknown token: {}",
                    msg
                );
            }
            Err(e) => panic!("Expected InvalidOperation error, got: {}", e),
            Ok(_) => panic!("Expected error for invalid token"),
        }
    }

    struct ReviewStatusSeed<'a> {
        status: &'a str,
        request_status: Option<&'a str>,
        // Outputs in vout order: (spendable, index of the spending transaction).
        outputs: &'a [(bool, Option<usize>)],
    }

    async fn seed_review_status(
        description: &str,
        transactions: &[ReviewStatusSeed<'_>],
    ) -> (StorageSqlx, Vec<i64>) {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("review-status", &"0".repeat(64))
            .await
            .unwrap();
        let (user, _) = storage.find_or_insert_user(&"a".repeat(66)).await.unwrap();
        let seeded_at = Utc::now() - chrono::Duration::days(1);
        let mut transaction_ids = Vec::with_capacity(transactions.len());

        for (index, transaction) in transactions.iter().enumerate() {
            let txid = format!("{:064x}", index + 1);
            let transaction_id = sqlx::query(
                "INSERT INTO transactions (user_id, txid, status, reference, description, \
                 is_outgoing, created_at, updated_at) \
                 VALUES (?, ?, ?, ?, ?, 1, ?, ?)",
            )
            .bind(user.user_id)
            .bind(&txid)
            .bind(transaction.status)
            .bind(format!("review-status-{index}"))
            .bind(description)
            .bind(seeded_at)
            .bind(seeded_at)
            .execute(storage.writer())
            .await
            .unwrap()
            .last_insert_rowid();
            transaction_ids.push(transaction_id);

            if let Some(req_status) = transaction.request_status {
                sqlx::query(
                    "INSERT INTO proven_tx_reqs (txid, status, raw_tx, created_at, updated_at) \
                     VALUES (?, ?, X'01000000', ?, ?)",
                )
                .bind(&txid)
                .bind(req_status)
                .bind(seeded_at)
                .bind(seeded_at)
                .execute(storage.writer())
                .await
                .unwrap();
            }
        }

        // Every id is available before resolving forward spender references.
        for (index, transaction) in transactions.iter().enumerate() {
            for (vout, &(spendable, spent_by)) in transaction.outputs.iter().enumerate() {
                sqlx::query(
                    "INSERT INTO outputs (user_id, transaction_id, vout, satoshis, provided_by, \
                     purpose, type, spendable, spent_by, created_at, updated_at) \
                     VALUES (?, ?, ?, 1000, 'storage', 'change', 'P2PKH', ?, ?, ?, ?)",
                )
                .bind(user.user_id)
                .bind(transaction_ids[index])
                .bind(i64::try_from(vout).unwrap())
                .bind(spendable)
                .bind(spent_by.map(|spender| transaction_ids[spender]))
                .bind(seeded_at)
                .bind(seeded_at)
                .execute(storage.writer())
                .await
                .unwrap();
            }
        }

        (storage, transaction_ids)
    }

    type ReviewOutputState = (i64, bool, Option<i64>, String);

    async fn review_output_state(storage: &StorageSqlx) -> Vec<ReviewOutputState> {
        sqlx::query_as(
            "SELECT transaction_id, spendable, spent_by, CAST(updated_at AS TEXT) \
             FROM outputs ORDER BY output_id",
        )
        .fetch_all(storage.pool())
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn review_status_voids_created_outputs_of_newly_failed_transactions() {
        let (storage, transaction_ids) = seed_review_status(
            "review status regression",
            &[
                ReviewStatusSeed {
                    status: "completed",
                    request_status: None,
                    // Consumed inputs must keep their locks and timestamps.
                    outputs: &[(false, Some(1)), (false, Some(2))],
                },
                ReviewStatusSeed {
                    status: "sending",
                    request_status: Some("invalid"),
                    // Clear every created output, including an existing spent_by.
                    outputs: &[(true, None), (false, Some(5))],
                },
                ReviewStatusSeed {
                    status: "sending",
                    request_status: Some("invalid"),
                    outputs: &[(true, Some(5))],
                },
                // A live request is outside this transition.
                ReviewStatusSeed {
                    status: "unproven",
                    request_status: Some("unmined"),
                    outputs: &[(true, None)],
                },
                // An older failure's spendable output is swept (#175).
                ReviewStatusSeed {
                    status: "failed",
                    request_status: Some("invalid"),
                    outputs: &[(true, None)],
                },
                // What spends an output of theirs, ended before.
                ReviewStatusSeed {
                    status: "failed",
                    request_status: Some("invalid"),
                    outputs: &[],
                },
            ],
        )
        .await;
        let newly_failed = &transaction_ids[1..3];
        let older_failure = transaction_ids[4];

        const TRANSACTION_STATE: &str = "SELECT status, CAST(updated_at AS TEXT) \
            FROM transactions ORDER BY transaction_id";
        let before = review_output_state(&storage).await;

        let review = MonitorStorage::review_status(&storage).await.unwrap();
        assert!(review.log.contains("Marked 2 transactions as failed"));
        assert!(review
            .log
            .contains("Voided 1 outputs created by failed transactions"));
        let transactions: Vec<(String, String)> = sqlx::query_as(TRANSACTION_STATE)
            .fetch_all(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            transactions
                .iter()
                .map(|row| row.0.as_str())
                .collect::<Vec<_>>(),
            [
                "completed",
                "failed",
                "failed",
                "unproven",
                "failed",
                "failed"
            ]
        );

        let after = review_output_state(&storage).await;
        assert_eq!(after.len(), before.len());
        for (original, current) in before.iter().zip(&after) {
            if let Some(index) = transaction_ids
                .iter()
                .position(|id| *id == original.0)
                .filter(|index| (1..3).contains(index))
            {
                assert!(
                    !current.1,
                    "a newly failed transaction's created output must be void"
                );
                assert_eq!(
                    current.2, original.2,
                    "a void output must keep spent_by unchanged"
                );
                assert_eq!(current.3, transactions[index].1);
                assert_ne!(current.3, original.3, "the output timestamp must advance");
            } else if original.0 == older_failure {
                assert!(!current.1, "an older failure's created output must be void");
                assert_eq!(current.2, original.2);
                assert_ne!(current.3, original.3, "the output timestamp must advance");
            } else {
                assert_eq!(
                    current, original,
                    "consumed inputs and unrelated outputs stay unchanged"
                );
            }
        }

        let again = MonitorStorage::review_status(&storage).await.unwrap();
        assert_eq!(again.log, "No status mismatches found\n");
        let unchanged = review_output_state(&storage).await;
        assert_eq!(unchanged, after, "a repeat pass must not rewrite outputs");

        // An output-write failure must roll back the status write too.
        sqlx::query("UPDATE transactions SET status = 'sending' WHERE transaction_id = ?")
            .bind(newly_failed[0])
            .execute(storage.writer())
            .await
            .unwrap();
        let before_failure: Vec<(String, String)> = sqlx::query_as(TRANSACTION_STATE)
            .fetch_all(storage.pool())
            .await
            .unwrap();
        sqlx::query(
            "CREATE TRIGGER reject_review_output_update BEFORE UPDATE OF spendable ON outputs \
             BEGIN SELECT RAISE(ABORT, 'injected output failure'); END",
        )
        .execute(storage.writer())
        .await
        .unwrap();
        let error = MonitorStorage::review_status(&storage).await.unwrap_err();
        assert!(error.to_string().contains("injected output failure"));
        let after_failure: Vec<(String, String)> = sqlx::query_as(TRANSACTION_STATE)
            .fetch_all(storage.pool())
            .await
            .unwrap();
        assert_eq!(
            after_failure, before_failure,
            "the failed pass must roll back"
        );
    }

    #[tokio::test]
    async fn review_status_newly_failed_root_retires_a_descendant_nobody_took() {
        let (storage, transaction_ids) = seed_review_status(
            "review status descendant regression",
            &[
                ReviewStatusSeed {
                    status: "completed",
                    request_status: None,
                    outputs: &[(false, Some(1))],
                },
                ReviewStatusSeed {
                    status: "sending",
                    request_status: Some("invalid"),
                    outputs: &[(false, Some(2))],
                },
                ReviewStatusSeed {
                    status: "sending",
                    request_status: Some("unsent"),
                    outputs: &[(true, None)],
                },
            ],
        )
        .await;
        let descendant_id = transaction_ids[2];

        let review = MonitorStorage::review_status(&storage).await.unwrap();
        let descendant: (String, bool) = sqlx::query_as(
            "SELECT t.status, o.spendable FROM transactions t \
             JOIN outputs o ON o.transaction_id = t.transaction_id \
             WHERE t.transaction_id = ?",
        )
        .bind(descendant_id)
        .fetch_one(storage.pool())
        .await
        .unwrap();
        println!("descendant={descendant:?}; log={}", review.log);
        assert_eq!(
            descendant,
            ("failed".to_string(), false),
            "a descendant nobody took ends with the root check 1 fails, in its write"
        );
        assert!(review.log.contains("Marked 1 transactions as failed"));
    }

    #[tokio::test]
    async fn review_status_heals_failed_beside_spendable_left_by_an_earlier_release() {
        // A store as 0.13.0 left it: transactions failed by an earlier pass
        // whose created outputs kept `spendable = 1` (#175).
        let (storage, transaction_ids) = seed_review_status(
            "review status upgrade",
            &[
                ReviewStatusSeed {
                    status: "completed",
                    request_status: None,
                    // Inputs the failures consumed stay as they are.
                    outputs: &[(false, Some(2)), (false, Some(1))],
                },
                ReviewStatusSeed {
                    status: "failed",
                    request_status: Some("invalid"),
                    // spent_by stays: check 4 walks it to the descendants.
                    outputs: &[(true, None), (true, Some(6))],
                },
                ReviewStatusSeed {
                    status: "failed",
                    request_status: Some("doubleSpend"),
                    outputs: &[(true, None)],
                },
                ReviewStatusSeed {
                    status: "failed",
                    request_status: None,
                    outputs: &[(true, None)],
                },
                // A request that can still reconcile blocks the sweep.
                ReviewStatusSeed {
                    status: "failed",
                    request_status: Some("unfail"),
                    outputs: &[(true, None)],
                },
                ReviewStatusSeed {
                    status: "failed",
                    request_status: Some("unmined"),
                    outputs: &[(true, None)],
                },
                ReviewStatusSeed {
                    status: "completed",
                    request_status: Some("completed"),
                    outputs: &[(true, None)],
                },
            ],
        )
        .await;
        let swept = &transaction_ids[1..4];

        let before = review_output_state(&storage).await;

        let review = MonitorStorage::review_status(&storage).await.unwrap();
        assert!(
            review
                .log
                .contains("Voided 4 outputs created by failed transactions"),
            "{}",
            review.log
        );
        let after = review_output_state(&storage).await;
        assert_eq!(after.len(), before.len());
        for (original, current) in before.iter().zip(&after) {
            if swept.contains(&original.0) {
                assert!(!current.1, "a failed creator's output must be void");
                assert_eq!(current.2, original.2, "spent_by must stay");
                assert_ne!(current.3, original.3, "the output timestamp must advance");
            } else {
                assert_eq!(current, original, "every other output stays unchanged");
            }
        }

        let again = MonitorStorage::review_status(&storage).await.unwrap();
        assert!(
            !again.log.contains("Voided"),
            "a repeat pass voids nothing: {}",
            again.log
        );
        let unchanged = review_output_state(&storage).await;
        assert_eq!(unchanged, after, "a repeat pass must not rewrite outputs");
    }
}
