//! Arcade V2 provider tests (all synthetic — no network, no real keys).
//!
//! Covers:
//! - BEEF → EF batch conversion (source-linking, dependency ordering,
//!   already-mined skip, missing-source errors)
//! - Arcade submit against mockito (single `/tx` binary EF, batch `/txs`
//!   octet-stream concat body, headers, fatal status mapping)
//! - SSE stream: replay-on-connect, Last-Event-ID resume
//! - `StorageSqlx::ingest_merkle_proof` (validate → store → complete) and the
//!   push-status storage transitions (`mark_transaction_seen_on_network`,
//!   `mark_transaction_rejected`)

mod held_bytes;

use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{
    Beef, MerklePath, Transaction, TransactionInput, TransactionOutput, BEEF_V1,
};
use bsv_wallet_toolbox_rs::services::{beef_to_ef_batch, Arcade, ArcadeConfig, ArcadeSseClient};

/// EF marker bytes (BRC-30): after the 4-byte version.
const EF_MARKER: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0xEF];

/// P2PKH-style locking script used for synthetic outputs.
const LOCK_HEX: &str = "76a91489abcdefabbaabbaabbaabbaabbaabbaabbaabba88ac";

fn synthetic_tx(source_txid: Option<String>, source_vout: u32, satoshis: u64) -> Transaction {
    Transaction::with_params(
        1,
        vec![TransactionInput {
            source_transaction: None,
            source_txid: Some(
                bsv_rs::Txid::from_hex(&source_txid.unwrap_or_else(|| "00".repeat(32))).unwrap(),
            ),
            source_output_index: source_vout,
            unlocking_script: Some(UnlockingScript::from_hex("00").unwrap()),
            unlocking_script_template: None,
            sequence: 0xFFFFFFFF,
            ..Default::default()
        }],
        vec![TransactionOutput {
            satoshis: Some(satoshis),
            locking_script: LockingScript::from_hex(LOCK_HEX).unwrap(),
            change: false,
        }],
        0,
    )
}

/// Build a BEEF: proven root (coinbase-style BUMP) → unproven parent →
/// unproven child. Returns (beef_binary, root_txid, parent_txid, child_txid).
fn build_three_level_beef() -> (Vec<u8>, String, String, String) {
    let height = 800_000u32;

    let root_tx = synthetic_tx(None, 0xFFFFFFFF, 3_000_000);
    let root_txid = root_tx.id();

    let parent_tx = synthetic_tx(Some(root_txid.clone()), 0, 2_000_000);
    let parent_txid = parent_tx.id();

    let child_tx = synthetic_tx(Some(parent_txid.clone()), 0, 1_000_000);
    let child_txid = child_tx.id();

    let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&root_txid).unwrap(), height);

    let mut beef = Beef::with_version(BEEF_V1);
    let bump_idx = beef.merge_bump(bump);
    // Merge deliberately OUT of dependency order (child first) to prove
    // beef_to_ef_batch re-sorts parents before children.
    beef.merge_transaction(child_tx);
    beef.merge_transaction(parent_tx);
    beef.merge_raw_tx(root_tx.to_binary(), Some(bump_idx))
        .unwrap();

    (
        beef.to_binary().unwrap(),
        root_txid,
        parent_txid,
        child_txid,
    )
}

/// Build a BEEF with a proven parent and one unproven child.
/// Returns (beef_binary, parent_txid, child_txid).
fn build_proven_parent_beef() -> (Vec<u8>, String, String) {
    let height = 800_000u32;

    let parent_tx = synthetic_tx(None, 0xFFFFFFFF, 2_000_000);
    let parent_txid = parent_tx.id();
    let child_tx = synthetic_tx(Some(parent_txid.clone()), 0, 1_000_000);
    let child_txid = child_tx.id();

    let bump =
        MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&parent_txid).unwrap(), height);

    let mut beef = Beef::with_version(BEEF_V1);
    let bump_idx = beef.merge_bump(bump);
    beef.merge_raw_tx(parent_tx.to_binary(), Some(bump_idx))
        .unwrap();
    beef.merge_transaction(child_tx);

    (beef.to_binary().unwrap(), parent_txid, child_txid)
}

// =============================================================================
// beef_to_ef_batch
// =============================================================================

mod ef_conversion {
    use super::*;

    #[test]
    fn proven_parent_skipped_child_converted() {
        let (beef, parent_txid, child_txid) = build_proven_parent_beef();

        let (efs, subject) = beef_to_ef_batch(&beef).expect("conversion succeeds");

        // Only the unproven child is submitted; the proven parent just
        // provides source data.
        assert_eq!(efs.len(), 1, "only the unproven child should be converted");
        assert_eq!(subject, child_txid);

        // EF marker present after the 4-byte version.
        assert_eq!(&efs[0][4..10], EF_MARKER, "EF marker missing");

        // The child's EF must embed the parent's output satoshis (2_000_000 LE)
        // — proof that source-linking pulled from the BEEF's own tx map.
        let sats_le = 2_000_000u64.to_le_bytes();
        assert!(
            efs[0].windows(8).any(|w| w == sats_le),
            "EF should embed parent output satoshis"
        );
        // And the parent's locking script.
        let lock = hex::decode(LOCK_HEX).unwrap();
        assert!(
            efs[0].windows(lock.len()).any(|w| w == lock.as_slice()),
            "EF should embed parent locking script"
        );
        let _ = parent_txid;
    }

    #[test]
    fn dependency_ordering_parent_before_child() {
        let (beef, _root_txid, parent_txid, child_txid) = build_three_level_beef();

        let (efs, subject) = beef_to_ef_batch(&beef).expect("conversion succeeds");

        assert_eq!(efs.len(), 2, "two unproven txs expected");
        assert_eq!(subject, child_txid, "subject is the last-sorted (leaf) tx");

        // First EF must be the parent: its input references the (proven) root,
        // second is the child referencing the parent. Verify by computing the
        // txid embedded in the input of each EF? Simpler: the child's EF embeds
        // the parent's txid bytes (reversed) in its input outpoint.
        let parent_txid_reversed: Vec<u8> = {
            let mut b = hex::decode(&parent_txid).unwrap();
            b.reverse();
            b
        };
        assert!(
            !efs[0]
                .windows(32)
                .any(|w| w == parent_txid_reversed.as_slice()),
            "first EF must be the parent (must not reference the parent txid)"
        );
        assert!(
            efs[1]
                .windows(32)
                .any(|w| w == parent_txid_reversed.as_slice()),
            "second EF must be the child spending the parent"
        );
    }

    #[test]
    fn all_proven_yields_empty_batch() {
        let height = 800_000u32;
        let tx = synthetic_tx(None, 0xFFFFFFFF, 500_000);
        let txid = tx.id();
        let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), height);

        let mut beef = Beef::with_version(BEEF_V1);
        let bump_idx = beef.merge_bump(bump);
        beef.merge_raw_tx(tx.to_binary(), Some(bump_idx)).unwrap();

        let (efs, subject) =
            beef_to_ef_batch(&beef.to_binary().unwrap()).expect("conversion succeeds");
        assert!(efs.is_empty(), "nothing unproven to submit");
        assert_eq!(subject, txid);
    }

    #[test]
    fn missing_source_tx_errors() {
        // Unproven child whose parent is NOT in the BEEF and has no proof.
        let child = synthetic_tx(Some("11".repeat(32)), 0, 1_000);
        let mut beef = Beef::with_version(BEEF_V1);
        beef.merge_transaction(child);

        let err = beef_to_ef_batch(&beef.to_binary().unwrap());
        assert!(err.is_err(), "missing source must be an error");
        let msg = format!("{}", err.unwrap_err());
        assert!(
            msg.contains("not present in BEEF"),
            "error should name the missing source, got: {}",
            msg
        );
    }

    #[test]
    fn garbage_beef_errors() {
        assert!(beef_to_ef_batch(&[0xde, 0xad, 0xbe, 0xef]).is_err());
    }
}

// =============================================================================
// Arcade submit (mockito)
// =============================================================================

mod arcade_submit {
    use super::*;

    #[tokio::test]
    async fn single_unproven_tx_posts_binary_ef_to_tx() {
        let (beef, _parent_txid, child_txid) = build_proven_parent_beef();
        let (efs, _) = beef_to_ef_batch(&beef).unwrap();
        assert_eq!(efs.len(), 1);
        let expected_body = efs[0].clone();

        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/tx")
            .match_header("content-type", "application/octet-stream")
            .match_header("x-callbacktoken", "tok-abc")
            .match_header("x-fullstatusupdates", "true")
            .match_header("x-callbackurl", "https://cb.example/arc-callback")
            .match_body(expected_body)
            .with_status(202)
            .with_header("content-type", "application/json")
            .with_body(format!(
                r#"{{"txid":"{}","status":202,"txStatus":"RECEIVED"}}"#,
                child_txid
            ))
            .create_async()
            .await;

        let config = ArcadeConfig::with_callback_token("tok-abc")
            .with_callback_url("https://cb.example/arc-callback");
        let arcade = Arcade::new(server.url(), Some(config), None).unwrap();

        let result = arcade
            .post_beef(&beef, std::slice::from_ref(&child_txid))
            .await
            .unwrap();

        mock.assert_async().await;
        assert_eq!(result.status, "success");
        assert!(result
            .txid_results
            .iter()
            .any(|r| r.txid == child_txid && r.status == "success"));
    }

    #[tokio::test]
    async fn multiple_unproven_txs_post_concat_ef_to_txs() {
        let (beef, _root, _parent, child_txid) = build_three_level_beef();
        let (efs, _) = beef_to_ef_batch(&beef).unwrap();
        assert_eq!(efs.len(), 2);
        let mut expected_body = Vec::new();
        for ef in &efs {
            expected_body.extend_from_slice(ef);
        }

        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/txs")
            .match_header("content-type", "application/octet-stream")
            .match_header("x-fullstatusupdates", "true")
            .match_body(expected_body)
            .with_status(202)
            .with_header("content-type", "application/json")
            .with_body(r#"{"duplicates":0,"submitted":2,"total":2}"#)
            .create_async()
            .await;

        let arcade = Arcade::new(
            server.url(),
            Some(ArcadeConfig::with_callback_token("tok")),
            None,
        )
        .unwrap();

        let result = arcade
            .post_beef(&beef, std::slice::from_ref(&child_txid))
            .await
            .unwrap();

        mock.assert_async().await;
        assert_eq!(result.status, "success");
        // The summary speaks of no transaction: no entry under any txid.
        assert!(result.txid_results.is_empty(), "{:?}", result.txid_results);
        // The batch summary is surfaced in the result's notes.
        assert!(result.notes.iter().any(|n| n
            .get("what")
            .and_then(|w| w.as_str())
            .unwrap_or_default()
            .contains("submitted=2")));
    }

    #[tokio::test]
    async fn fatal_status_maps_to_double_spend() {
        let (beef, _parent_txid, child_txid) = build_proven_parent_beef();

        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("POST", "/tx")
            .with_status(202)
            .with_header("content-type", "application/json")
            .with_body(format!(
                r#"{{"txid":"{}","status":202,"txStatus":"DOUBLE_SPEND_ATTEMPTED"}}"#,
                child_txid
            ))
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let result = arcade
            .post_beef(&beef, std::slice::from_ref(&child_txid))
            .await
            .unwrap();

        assert_eq!(result.status, "error");
        let r = &result.txid_results[0];
        assert!(
            r.double_spend,
            "DOUBLE_SPEND_ATTEMPTED must set double_spend"
        );
        assert!(!r.service_error, "fatal verdict is not a service error");
        // Definitive: classifies as a (chain-verified) DoubleSpend, never a retry.
        assert!(bsv_wallet_toolbox_rs::storage::is_definitive_rejection(r));
        let outcome =
            bsv_wallet_toolbox_rs::classify_broadcast_results(std::slice::from_ref(&result));
        assert!(
            matches!(
                outcome,
                bsv_wallet_toolbox_rs::BroadcastOutcome::DoubleSpend { .. }
            ),
            "got {:?}",
            outcome
        );
    }

    #[tokio::test]
    async fn fatal_rejected_status_with_its_code_is_a_definitive_rejection() {
        let (beef, _parent_txid, child_txid) = build_proven_parent_beef();

        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("POST", "/tx")
            .with_status(202)
            .with_header("content-type", "application/json")
            .with_body(format!(
                r#"{{"txid":"{}","status":467,"txStatus":"REJECTED"}}"#,
                child_txid
            ))
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let result = arcade
            .post_beef(&beef, std::slice::from_ref(&child_txid))
            .await
            .unwrap();

        assert_eq!(result.status, "error");
        let r = &result.txid_results[0];
        assert_eq!(r.status, "rejected");
        assert!(!r.double_spend);
        assert!(!r.service_error);
        let outcome =
            bsv_wallet_toolbox_rs::classify_broadcast_results(std::slice::from_ref(&result));
        assert!(
            matches!(
                outcome,
                bsv_wallet_toolbox_rs::BroadcastOutcome::InvalidTx { .. }
            ),
            "REJECTED must be a permanent failure, got {:?}",
            outcome
        );
    }

    #[tokio::test]
    async fn a_400_with_465_fee_too_low_is_a_definitive_rejection() {
        let (beef, _parent_txid, child_txid) = build_proven_parent_beef();

        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("POST", "/tx")
            .with_status(400)
            .with_header("content-type", "application/json")
            .with_body(r#"{"type":"error","title":"Fee too low","status":465}"#)
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let result = arcade.post_beef(&beef, &[child_txid]).await.unwrap();

        assert_eq!(result.status, "error");
        let r = &result.txid_results[0];
        assert_eq!(r.status, "400");
        assert!(!r.service_error, "465 is not retryable");
        assert!(r.data.as_deref().unwrap_or("").contains("465"));
        let outcome =
            bsv_wallet_toolbox_rs::classify_broadcast_results(std::slice::from_ref(&result));
        assert!(
            matches!(
                outcome,
                bsv_wallet_toolbox_rs::BroadcastOutcome::InvalidTx { .. }
            ),
            "got {:?}",
            outcome
        );
    }

    #[tokio::test]
    async fn batch_http_rejection_is_a_fault_for_the_subject() {
        // Two unproven txs go through `/txs`; a 4xx refusal of the batch
        // does not say which transaction it refuses: a fault for the
        // subject, not its rejection.
        let (beef, _root, _parent, child_txid) = build_three_level_beef();

        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("POST", "/txs")
            .with_status(422)
            .with_body("unprocessable")
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let result = arcade.post_beef(&beef, &[child_txid]).await.unwrap();
        let r = &result.txid_results[0];
        assert_eq!(r.status, "error");
        assert!(r.service_error);
    }

    #[tokio::test]
    async fn http_error_is_service_error() {
        let (beef, _parent_txid, child_txid) = build_proven_parent_beef();

        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("POST", "/tx")
            .with_status(500)
            .with_body("boom")
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let result = arcade.post_beef(&beef, &[child_txid]).await.unwrap();

        assert_eq!(result.status, "error");
        assert!(
            result.txid_results[0].service_error,
            "5xx must be retryable"
        );
    }

    #[tokio::test]
    async fn all_proven_beef_submits_nothing() {
        // BEEF whose only tx is proven — no HTTP call should happen (no mock
        // registered; any request would hit mockito's implicit 501).
        let height = 800_000u32;
        let tx = synthetic_tx(None, 0xFFFFFFFF, 500_000);
        let txid = tx.id();
        let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), height);
        let mut beef = Beef::with_version(BEEF_V1);
        let bump_idx = beef.merge_bump(bump);
        beef.merge_raw_tx(tx.to_binary(), Some(bump_idx)).unwrap();

        let server = mockito::Server::new_async().await;
        let arcade = Arcade::new(server.url(), None, None).unwrap();

        let result = arcade
            .post_beef(&beef.to_binary().unwrap(), std::slice::from_ref(&txid))
            .await
            .unwrap();
        assert_eq!(result.status, "nothingSent");
        assert!(!result.is_success());
        // No broadcaster answered: no entry under the requested txid (the
        // caller's own proof road decides).
        assert!(result.txid_results.is_empty(), "{:?}", result.txid_results);
        assert!(result
            .notes
            .iter()
            .any(|n| n.get("what").and_then(|v| v.as_str()) == Some("postBeefAllProven")));
    }
}

// =============================================================================
// SSE stream (mockito)
// =============================================================================

mod sse_stream {
    use super::*;

    #[tokio::test]
    async fn connect_replays_all_pending_statuses() {
        let mut server = mockito::Server::new_async().await;
        let body = concat!(
            "id: 100\nevent: status\ndata: {\"txid\":\"aa11\",\"txStatus\":\"SEEN_ON_NETWORK\",\"timestamp\":\"t1\"}\n\n",
            "id: 101\nevent: status\ndata: {\"txid\":\"aa11\",\"txStatus\":\"MINED\",\"timestamp\":\"t2\"}\n\n",
        );
        let mock = server
            .mock("GET", "/events")
            .match_query(mockito::Matcher::UrlEncoded(
                "callbackToken".into(),
                "tok-1".into(),
            ))
            .with_status(200)
            .with_header("content-type", "text/event-stream")
            .with_body(body)
            .create_async()
            .await;

        let mut client = ArcadeSseClient::new(server.url(), "tok-1").unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let delivered = client.stream_once(tx).await.unwrap();

        mock.assert_async().await;
        assert_eq!(delivered, 2);

        let ev1 = rx.recv().await.unwrap();
        assert_eq!(ev1.txid, "aa11");
        assert_eq!(ev1.tx_status, "SEEN_ON_NETWORK");
        assert_eq!(ev1.event_id.as_deref(), Some("100"));

        let ev2 = rx.recv().await.unwrap();
        assert_eq!(ev2.tx_status, "MINED");

        // Channel closed after the stream ended.
        assert!(rx.recv().await.is_none());

        // Last-Event-ID tracked for resume.
        assert_eq!(client.last_event_id.as_deref(), Some("101"));
    }

    #[tokio::test]
    async fn reconnect_sends_last_event_id() {
        let mut server = mockito::Server::new_async().await;

        // First connection: one event with id 7.
        let first = server
            .mock("GET", "/events")
            .match_query(mockito::Matcher::UrlEncoded(
                "callbackToken".into(),
                "tok-2".into(),
            ))
            .with_status(200)
            .with_body(
                "id: 7\nevent: status\ndata: {\"txid\":\"bb\",\"txStatus\":\"RECEIVED\"}\n\n",
            )
            .create_async()
            .await;

        let mut client = ArcadeSseClient::new(server.url(), "tok-2").unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        client.stream_once(tx).await.unwrap();
        first.assert_async().await;
        let _ = rx.recv().await.unwrap();

        // Second connection MUST carry Last-Event-ID: 7.
        let second = server
            .mock("GET", "/events")
            .match_query(mockito::Matcher::UrlEncoded(
                "callbackToken".into(),
                "tok-2".into(),
            ))
            .match_header("last-event-id", "7")
            .with_status(200)
            .with_body("id: 8\nevent: status\ndata: {\"txid\":\"bb\",\"txStatus\":\"SEEN_ON_NETWORK\"}\n\n")
            .create_async()
            .await;

        let (tx2, mut rx2) = tokio::sync::mpsc::channel(16);
        let delivered = client.stream_once(tx2).await.unwrap();
        second.assert_async().await;
        assert_eq!(delivered, 1);
        let ev = rx2.recv().await.unwrap();
        assert_eq!(ev.tx_status, "SEEN_ON_NETWORK");
        assert_eq!(client.last_event_id.as_deref(), Some("8"));
    }

    #[tokio::test]
    async fn keepalive_comments_and_unknown_frames_ignored() {
        let mut server = mockito::Server::new_async().await;
        let body = concat!(
            ": keep-alive\n\n",
            "id: 1\nevent: status\ndata: not-json-at-all\n\n",
            "id: 2\nevent: status\ndata: {\"txid\":\"cc\",\"txStatus\":\"SEEN_ON_NETWORK\"}\n\n",
        );
        let _mock = server
            .mock("GET", "/events")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body(body)
            .create_async()
            .await;

        let mut client = ArcadeSseClient::new(server.url(), "tok-3").unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let delivered = client.stream_once(tx).await.unwrap();

        assert_eq!(delivered, 1, "only the valid JSON frame is delivered");
        let ev = rx.recv().await.unwrap();
        assert_eq!(ev.txid, "cc");
        // Unparseable frame's id still advances Last-Event-ID resume point.
        assert_eq!(client.last_event_id.as_deref(), Some("2"));
    }
}

// =============================================================================
// ingest_merkle_proof + push-status transitions (sqlite)
// =============================================================================

#[cfg(feature = "sqlite")]
mod proof_ingestion {
    use bsv_rs::transaction::{MerklePath, MockChainTracker};
    use bsv_wallet_toolbox_rs::storage::StorageSqlx;
    use bsv_wallet_toolbox_rs::{MonitorStorage, ProofIngestOutcome, WalletStorageWriter};
    use std::sync::Arc;

    /// In-memory storage with migrations run.
    async fn setup_storage() -> StorageSqlx {
        let storage = StorageSqlx::in_memory().await.expect("in_memory storage");
        let storage_key = "02".to_string() + &"ab".repeat(32);
        storage
            .migrate("test-arcade", &storage_key)
            .await
            .expect("migrate");
        storage.make_available().await.expect("make_available");
        // The proof LAG gate is closed on a fresh database; these tests pin
        // the ingest itself, so the gate is open here.
        bsv_wallet_toolbox_rs::MonitorStorage::set_max_acceptable_proof_height(&storage, u32::MAX)
            .await
            .expect("open the proof gate");
        storage
    }

    /// Insert a user + proven_tx_req + transaction for `txid` in the given statuses.
    async fn seed_tx(storage: &StorageSqlx, txid: &str, req_status: &str, tx_status: &str) {
        let identity_key = "02".to_string() + &"cd".repeat(32);
        let (user, _) = storage
            .find_or_insert_user(&identity_key)
            .await
            .expect("find_or_insert_user");
        let now = chrono::Utc::now();

        sqlx::query(
            r#"
            INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, created_at, updated_at)
            VALUES (?, ?, 0, '{}', 0, '{}', X'01000000', ?, ?)
            "#,
        )
        .bind(txid)
        .bind(req_status)
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .expect("insert proven_tx_req");

        sqlx::query(
            r#"
            INSERT INTO transactions (user_id, txid, status, reference, description, satoshis,
                                      version, lock_time, raw_tx, is_outgoing, created_at, updated_at)
            VALUES (?, ?, ?, ?, 'arcade test tx', -500, 1, 0, X'01000000', 1, ?, ?)
            "#,
        )
        .bind(user.user_id)
        .bind(txid)
        .bind(tx_status)
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .expect("insert transaction");
        crate::held_bytes::hold_txid(storage, txid).await;
    }

    async fn req_status(storage: &StorageSqlx, txid: &str) -> String {
        let (s,): (String,) = sqlx::query_as("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_one(storage.pool())
            .await
            .expect("req status");
        s
    }

    async fn tx_status(storage: &StorageSqlx, txid: &str) -> String {
        let (s,): (String,) = sqlx::query_as("SELECT status FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(storage.pool())
            .await
            .expect("tx status");
        s
    }

    #[tokio::test]
    async fn ingest_happy_path_validates_and_completes() {
        let storage = setup_storage().await;
        let txid = crate::held_bytes::txid(0xa1);
        let height = 850_000u32;
        seed_tx(&storage, &txid, "unmined", "unproven").await;

        // Synthetic BUMP that actually validates: coinbase-style single-tx
        // block, so computed root == txid.
        let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), height);
        let bump_bytes = bump.to_binary().unwrap();
        let root = bump
            .compute_root(Some(bsv_rs::Txid::from_hex(&txid).unwrap()))
            .unwrap()
            .to_string();

        let mut tracker = MockChainTracker::new(height + 1);
        tracker.add_root(height, root.clone());
        storage.set_chain_tracker(Arc::new(tracker)).await;

        let outcome = storage
            .ingest_merkle_proof(&txid, &bump_bytes, height, &"b".repeat(64), None)
            .await
            .expect("ingest ok");

        match outcome {
            ProofIngestOutcome::Ingested(status) => {
                assert_eq!(status.txid, txid);
                assert_eq!(status.block_height, Some(height));
                // No header root supplied → the validated computed root is stored.
                assert_eq!(status.merkle_root.as_deref(), Some(root.as_str()));
            }
            other => panic!("expected Ingested, got {:?}", other),
        }

        // proven_txs row exists with the BUMP binary.
        let (count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM proven_txs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(count, 1);

        assert_eq!(req_status(&storage, &txid).await, "completed");
        assert_eq!(tx_status(&storage, &txid).await, "completed");
    }

    #[tokio::test]
    async fn ingest_rejects_invalid_root() {
        let storage = setup_storage().await;
        let txid = "b".repeat(64);
        let height = 850_000u32;
        seed_tx(&storage, &txid, "unmined", "unproven").await;

        let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), height);

        // Tracker knows a DIFFERENT root for this height.
        let mut tracker = MockChainTracker::new(height + 1);
        tracker.add_root(height, "ff".repeat(32));
        storage.set_chain_tracker(Arc::new(tracker)).await;

        let outcome = storage
            .ingest_merkle_proof(
                &txid,
                &bump.to_binary().unwrap(),
                height,
                &"b".repeat(64),
                None,
            )
            .await
            .expect("ingest call ok");

        assert!(
            matches!(outcome, ProofIngestOutcome::InvalidMerkleRoot { .. }),
            "expected InvalidMerkleRoot, got {:?}",
            outcome
        );

        // NOTHING stored, statuses untouched.
        let (count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM proven_txs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        assert_eq!(count, 0);
        assert_eq!(req_status(&storage, &txid).await, "unmined");
        assert_eq!(tx_status(&storage, &txid).await, "unproven");
    }

    #[tokio::test]
    async fn ingest_rejects_garbage_bump() {
        let storage = setup_storage().await;
        let txid = "c".repeat(64);
        seed_tx(&storage, &txid, "unmined", "unproven").await;

        let outcome = storage
            .ingest_merkle_proof(&txid, &[0xde, 0xad], 850_000, &"b".repeat(64), None)
            .await
            .expect("ingest call ok");

        assert!(
            matches!(outcome, ProofIngestOutcome::InvalidProof(_)),
            "expected InvalidProof, got {:?}",
            outcome
        );
        assert_eq!(req_status(&storage, &txid).await, "unmined");
    }

    #[tokio::test]
    async fn ingest_stores_header_root_when_provided() {
        let storage = setup_storage().await;
        let txid = crate::held_bytes::txid(0xd1);
        let height = 850_000u32;
        seed_tx(&storage, &txid, "unmined", "unproven").await;

        let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), height);
        let root = bump
            .compute_root(Some(bsv_rs::Txid::from_hex(&txid).unwrap()))
            .unwrap()
            .to_string();
        let mut tracker = MockChainTracker::new(height + 1);
        tracker.add_root(height, root.clone());
        storage.set_chain_tracker(Arc::new(tracker)).await;

        let outcome = storage
            .ingest_merkle_proof(
                &txid,
                &bump.to_binary().unwrap(),
                height,
                &"e".repeat(64),
                Some(&root),
            )
            .await
            .expect("ingest ok");
        assert!(matches!(outcome, ProofIngestOutcome::Ingested(_)));

        let (stored_root,): (String,) =
            sqlx::query_as("SELECT merkle_root FROM proven_txs WHERE txid = ?")
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert_eq!(stored_root, root);
    }

    #[tokio::test]
    async fn seen_on_network_lifts_sending_to_spendable() {
        let storage = setup_storage().await;
        let txid = "e".repeat(64);
        seed_tx(&storage, &txid, "sending", "sending").await;

        let updated = storage
            .mark_transaction_seen_on_network(&txid)
            .await
            .expect("mark ok");
        assert!(updated);
        assert_eq!(req_status(&storage, &txid).await, "unmined");
        assert_eq!(tx_status(&storage, &txid).await, "unproven");

        // Idempotent: second call changes nothing.
        let updated_again = storage
            .mark_transaction_seen_on_network(&txid)
            .await
            .expect("mark ok");
        assert!(!updated_again);
    }

    #[tokio::test]
    async fn seen_on_network_never_demotes_completed() {
        let storage = setup_storage().await;
        let txid = "f".repeat(64);
        seed_tx(&storage, &txid, "completed", "completed").await;

        let updated = storage
            .mark_transaction_seen_on_network(&txid)
            .await
            .expect("mark ok");
        assert!(!updated);
        assert_eq!(req_status(&storage, &txid).await, "completed");
        assert_eq!(tx_status(&storage, &txid).await, "completed");
    }

    #[tokio::test]
    async fn rejected_marks_double_spend() {
        let storage = setup_storage().await;
        let txid = "1".repeat(64);
        seed_tx(&storage, &txid, "sending", "sending").await;

        let updated = storage
            .mark_transaction_rejected(&txid, true)
            .await
            .expect("mark ok");
        assert!(updated);
        assert_eq!(req_status(&storage, &txid).await, "doubleSpend");
        assert_eq!(tx_status(&storage, &txid).await, "failed");
    }

    /// A broadcaster took it: another's word is a hint.
    #[tokio::test]
    async fn rejected_leaves_a_payment_a_broadcaster_took() {
        let storage = setup_storage().await;
        let txid = "3".repeat(64);
        seed_tx(&storage, &txid, "unmined", "unproven").await;
        for double_spend in [true, false] {
            let updated = storage
                .mark_transaction_rejected(&txid, double_spend)
                .await
                .expect("mark ok");
            assert!(!updated);
            assert_eq!(req_status(&storage, &txid).await, "unmined");
            assert_eq!(tx_status(&storage, &txid).await, "unproven");
        }
    }

    #[tokio::test]
    async fn rejected_marks_invalid_without_double_spend() {
        let storage = setup_storage().await;
        let txid = "2".repeat(64);
        seed_tx(&storage, &txid, "sending", "sending").await;

        let updated = storage
            .mark_transaction_rejected(&txid, false)
            .await
            .expect("mark ok");
        assert!(updated);
        assert_eq!(req_status(&storage, &txid).await, "invalid");
        // 'sending' is not lifted to failed (only sending/unproven are); it was 'sending'
        assert_eq!(tx_status(&storage, &txid).await, "failed");
    }
}

// =============================================================================
// Arcade reads: merkle path + batch status (mockito)
// =============================================================================

mod arcade_reads {
    use bsv_rs::transaction::MerklePath;
    use bsv_wallet_toolbox_rs::services::{Arcade, ArcadeConfig};

    fn txid_of(byte: &str) -> String {
        byte.repeat(32)
    }

    fn mined_body(txid: &str, height: u32, bump_hex: &str) -> String {
        format!(
            r#"{{"txid":"{}","txStatus":"MINED","blockHeight":{},"blockHash":"{}","merklePath":"{}"}}"#,
            txid,
            height,
            "bb".repeat(32),
            bump_hex
        )
    }

    /// A status document's block hash is handed on only as 64 hexadecimal
    /// characters, lowercased; any other is handed on empty.
    #[tokio::test]
    async fn a_status_documents_block_hash_is_taken_only_as_64_hex_characters() {
        let mut answers = Vec::new();
        for (tag, given) in [("b1", "ZZ".repeat(32)), ("b2", "BB".repeat(32))] {
            let txid = txid_of(tag);
            let height = 850_000u32;
            let bump =
                MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), height);
            let body = format!(
                r#"{{"txid":"{}","txStatus":"MINED","blockHeight":{},"blockHash":"{}","merklePath":"{}"}}"#,
                txid,
                height,
                given,
                bump.to_hex().unwrap()
            );
            let mut server = mockito::Server::new_async().await;
            let _mock = server
                .mock("GET", format!("/tx/{}", txid).as_str())
                .with_status(200)
                .with_header("content-type", "application/json")
                .with_body(body)
                .create_async()
                .await;
            let arcade = Arcade::new(server.url(), None, None).unwrap();
            let result = arcade.get_merkle_path(&txid).await.unwrap();
            answers.push(result.header.expect("header").hash);
        }
        assert_eq!(answers, vec![String::new(), "bb".repeat(32)]);
    }

    #[tokio::test]
    async fn mined_status_document_serves_the_merkle_path() {
        let txid = txid_of("a1");
        let height = 850_000u32;
        let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), height);
        let expected_root = bump
            .compute_root(Some(bsv_rs::Txid::from_hex(&txid).unwrap()))
            .unwrap()
            .to_string();

        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("GET", format!("/tx/{}", txid).as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mined_body(&txid, height, &bump.to_hex().unwrap()))
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let result = arcade.get_merkle_path(&txid).await.unwrap();
        mock.assert_async().await;

        assert_eq!(result.name.as_deref(), Some("ArcadeV2"));
        assert!(result.error.is_none());

        // The BUMP comes back as hex and recomputes the block's merkle root.
        let hex_path = result.merkle_path.expect("merkle path");
        let parsed = MerklePath::from_binary(&hex::decode(&hex_path).unwrap()).unwrap();
        assert_eq!(parsed.block_height, height);
        assert_eq!(
            parsed
                .compute_root(Some(bsv_rs::Txid::from_hex(&txid).unwrap()))
                .unwrap(),
            expected_root
        );

        // The header carries what the document knew plus the recomputed root.
        let header = result.header.expect("header");
        assert_eq!(header.height, height);
        assert_eq!(header.hash, "bb".repeat(32));
        assert_eq!(header.merkle_root, expected_root);
    }

    #[tokio::test]
    async fn status_read_sends_the_configured_auth_headers() {
        let txid = txid_of("a2");
        let height = 850_001u32;
        let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), height);

        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("GET", format!("/tx/{}", txid).as_str())
            .match_header("x-callbacktoken", "tok-read")
            .match_header("authorization", "Bearer squirrel")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mined_body(&txid, height, &bump.to_hex().unwrap()))
            .create_async()
            .await;

        let mut config = ArcadeConfig::with_callback_token("tok-read");
        config.headers = Some(
            [("Authorization".to_string(), "Bearer squirrel".to_string())]
                .into_iter()
                .collect(),
        );
        let arcade = Arcade::new(server.url(), Some(config), None).unwrap();

        let result = arcade.get_merkle_path(&txid).await.unwrap();
        mock.assert_async().await;
        assert!(result.merkle_path.is_some());
    }

    #[tokio::test]
    async fn unmined_status_is_no_proof_yet_not_an_error() {
        let txid = txid_of("a3");

        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("GET", format!("/tx/{}", txid).as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(format!(
                r#"{{"txid":"{}","txStatus":"SEEN_ON_NETWORK"}}"#,
                txid
            ))
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let result = arcade.get_merkle_path(&txid).await.unwrap();

        assert!(result.merkle_path.is_none());
        assert!(result.header.is_none());
        assert!(result.error.is_none(), "SEEN is an answer, not a failure");
        assert_eq!(
            result.notes[0].get("what").and_then(|v| v.as_str()),
            Some("getMerklePathNotMined")
        );
    }

    #[tokio::test]
    async fn missing_transaction_is_no_proof_yet() {
        let txid = txid_of("a4");

        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("GET", format!("/tx/{}", txid).as_str())
            .with_status(404)
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let result = arcade.get_merkle_path(&txid).await.unwrap();

        assert!(result.merkle_path.is_none());
        assert!(result.error.is_none());
        assert_eq!(
            result.notes[0].get("what").and_then(|v| v.as_str()),
            Some("getMerklePathNotFound")
        );
    }

    #[tokio::test]
    async fn server_error_is_no_proof_yet_never_a_hard_error() {
        let txid = txid_of("a5");

        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("GET", format!("/tx/{}", txid).as_str())
            .with_status(503)
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        // Ok(..) with no path: the collection moves on to the next provider.
        let result = arcade.get_merkle_path(&txid).await.unwrap();

        assert!(result.merkle_path.is_none());
        assert!(result.error.is_some());
        assert_eq!(
            result.notes[0].get("what").and_then(|v| v.as_str()),
            Some("getMerklePathServiceError")
        );
    }

    #[tokio::test]
    async fn mined_without_enrichment_yields_no_proof() {
        let txid = txid_of("a6");

        let mut server = mockito::Server::new_async().await;
        let _mock = server
            .mock("GET", format!("/tx/{}", txid).as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(format!(r#"{{"txid":"{}","txStatus":"MINED"}}"#, txid))
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let result = arcade.get_merkle_path(&txid).await.unwrap();

        assert!(result.merkle_path.is_none());
        assert_eq!(
            result.notes[0].get("what").and_then(|v| v.as_str()),
            Some("getMerklePathNoPath")
        );
    }

    #[tokio::test]
    async fn batch_status_carries_proofs_and_reports_unknown_for_404() {
        let mined = txid_of("b1");
        let seen = txid_of("b2");
        let missing = txid_of("b3");
        let height = 851_000u32;
        let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&mined).unwrap(), height);

        let mut server = mockito::Server::new_async().await;
        let _m1 = server
            .mock("GET", format!("/tx/{}", mined).as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mined_body(&mined, height, &bump.to_hex().unwrap()))
            .create_async()
            .await;
        let _m2 = server
            .mock("GET", format!("/tx/{}", seen).as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(format!(
                r#"{{"txid":"{}","txStatus":"SEEN_ON_NETWORK"}}"#,
                seen
            ))
            .create_async()
            .await;
        let _m3 = server
            .mock("GET", format!("/tx/{}", missing).as_str())
            .with_status(404)
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let txids = vec![mined.clone(), seen.clone(), missing.clone()];
        let result = arcade.get_status_for_txids(&txids).await.unwrap();

        assert_eq!(result.status, "success");
        assert_eq!(result.results.len(), 3);

        // Answers come back in the requested order.
        assert_eq!(result.results[0].txid, mined);
        assert_eq!(result.results[0].status, "mined");
        assert_eq!(result.results[0].depth, Some(1));
        assert_eq!(result.results[0].block_height, Some(height));
        assert_eq!(
            result.results[0].merkle_path.as_deref(),
            Some(bump.to_hex().unwrap().as_str())
        );

        assert_eq!(result.results[1].status, "known");
        assert!(result.results[1].merkle_path.is_none());

        assert_eq!(result.results[2].status, "unknown");
    }

    #[tokio::test]
    async fn batch_status_survives_one_failing_txid() {
        let good = txid_of("c1");
        let broken = txid_of("c2");
        let height = 852_000u32;
        let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&good).unwrap(), height);

        let mut server = mockito::Server::new_async().await;
        let _ok = server
            .mock("GET", format!("/tx/{}", good).as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mined_body(&good, height, &bump.to_hex().unwrap()))
            .create_async()
            .await;
        let _bad = server
            .mock("GET", format!("/tx/{}", broken).as_str())
            .with_status(500)
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let txids = vec![good.clone(), broken.clone()];
        let result = arcade.get_status_for_txids(&txids).await.unwrap();

        assert_eq!(
            result.status, "success",
            "one failing txid must not skip the batch"
        );
        assert_eq!(result.results[0].status, "mined");
        assert!(result.results[0].merkle_path.is_some());
        assert_eq!(result.results.len(), 1, "no word about the failing one");
        assert!(result.error.is_some());
    }

    #[tokio::test]
    async fn batch_status_errors_when_nothing_could_be_answered() {
        let one = txid_of("d1");
        let two = txid_of("d2");

        let mut server = mockito::Server::new_async().await;
        let _m = server
            .mock("GET", mockito::Matcher::Any)
            .with_status(500)
            .expect_at_least(2)
            .create_async()
            .await;

        let arcade = Arcade::new(server.url(), None, None).unwrap();
        let result = arcade.get_status_for_txids(&[one, two]).await.unwrap();

        // Silence is not "nothing is mined": the collection must fall through
        // to the next status provider.
        assert_eq!(result.status, "error");
        assert!(result.results.is_empty());
        assert!(result.error.is_some());
    }

    #[tokio::test]
    async fn empty_batch_is_an_empty_success() {
        let arcade = Arcade::new("https://unused.test", None, None).unwrap();
        let result = arcade.get_status_for_txids(&[]).await.unwrap();
        assert_eq!(result.status, "success");
        assert!(result.results.is_empty());
    }
}

// =============================================================================
// Triage that carries the proof: synchronize_transaction_statuses (sqlite)
// =============================================================================

#[cfg(feature = "sqlite")]
mod triage_inline_proofs {
    use bsv_rs::transaction::{MerklePath, MockChainTracker};
    use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
    use bsv_wallet_toolbox_rs::services::{
        GetMerklePathResult, GetStatusForTxidsResult, TxStatusDetail, WalletServices,
    };
    use bsv_wallet_toolbox_rs::storage::StorageSqlx;
    use bsv_wallet_toolbox_rs::{
        BlockHeader, MonitorStorage, WalletStorageProvider, WalletStorageWriter,
    };
    use std::sync::Arc;

    async fn setup_storage() -> StorageSqlx {
        let storage = StorageSqlx::in_memory().await.expect("in_memory storage");
        let storage_key = "02".to_string() + &"ab".repeat(32);
        storage
            .migrate("test-triage", &storage_key)
            .await
            .expect("migrate");
        storage.make_available().await.expect("make_available");
        // The proof LAG gate is closed on a fresh database; these tests pin
        // the triage's inline ingest, so the gate is open here.
        bsv_wallet_toolbox_rs::MonitorStorage::set_max_acceptable_proof_height(&storage, u32::MAX)
            .await
            .expect("open the proof gate");
        storage
    }

    /// Seed an unmined transaction + its proof request.
    async fn seed_unmined(storage: &StorageSqlx, txid: &str) {
        let identity_key = "02".to_string() + &"cd".repeat(32);
        let (user, _) = storage
            .find_or_insert_user(&identity_key)
            .await
            .expect("find_or_insert_user");
        let now = chrono::Utc::now();

        sqlx::query(
            r#"
            INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, created_at, updated_at)
            VALUES (?, 'unmined', 0, '{}', 0, '{}', X'01000000', ?, ?)
            "#,
        )
        .bind(txid)
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .expect("insert proven_tx_req");

        sqlx::query(
            r#"
            INSERT INTO transactions (user_id, txid, status, reference, description, satoshis,
                                      version, lock_time, raw_tx, is_outgoing, created_at, updated_at)
            VALUES (?, ?, 'unproven', ?, 'triage test tx', -500, 1, 0, X'01000000', 1, ?, ?)
            "#,
        )
        .bind(user.user_id)
        .bind(txid)
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .expect("insert transaction");
        crate::held_bytes::hold_txid(storage, txid).await;
    }

    async fn req_status(storage: &StorageSqlx, txid: &str) -> String {
        let (s,): (String,) = sqlx::query_as("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_one(storage.pool())
            .await
            .expect("req status");
        s
    }

    async fn proven_count(storage: &StorageSqlx, txid: &str) -> i64 {
        let (c,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM proven_txs WHERE txid = ?")
            .bind(txid)
            .fetch_one(storage.pool())
            .await
            .expect("proven count");
        c
    }

    /// A "mined" triage answer carrying the proof, the way Arcade's MINED
    /// status document does.
    fn mined_with_proof(txid: &str, height: u32) -> TxStatusDetail {
        let bump = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(txid).unwrap(), height);
        TxStatusDetail {
            txid: txid.to_string(),
            status: "mined".to_string(),
            depth: Some(1),
            merkle_path: Some(bump.to_hex().unwrap()),
            block_height: Some(height),
            block_hash: Some("bb".repeat(32)),
        }
    }

    /// A tracker that accepts each (txid, height) pair's coinbase-style root.
    fn tracker_for(pairs: &[(&str, u32)], tip: u32) -> MockChainTracker {
        let mut tracker = MockChainTracker::new(tip);
        for (txid, height) in pairs {
            let root =
                MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(txid).unwrap(), *height)
                    .compute_root(Some(bsv_rs::Txid::from_hex(txid).unwrap()))
                    .expect("root");
            tracker.add_root(*height, root.to_string());
        }
        tracker
    }

    #[tokio::test]
    async fn two_of_three_mined_with_proofs_complete_without_a_second_lookup() {
        let storage = setup_storage().await;
        let mined_a = crate::held_bytes::txid(0xa2);
        let mined_b = crate::held_bytes::txid(0xb2);
        let mempool = "c".repeat(64);
        let (height_a, height_b) = (860_000u32, 860_001u32);

        for txid in [&mined_a, &mined_b, &mempool] {
            seed_unmined(&storage, txid).await;
        }
        storage
            .set_chain_tracker(Arc::new(tracker_for(
                &[(&mined_a, height_a), (&mined_b, height_b)],
                height_b + 1,
            )))
            .await;

        let mock = Arc::new(
            MockWalletServices::builder()
                .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                    heard: Vec::new(),
                    name: "ArcadeV2".to_string(),
                    status: "success".to_string(),
                    error: None,
                    results: vec![
                        mined_with_proof(&mined_a, height_a),
                        mined_with_proof(&mined_b, height_b),
                        TxStatusDetail::new(&mempool, "known", Some(0)),
                    ],
                }))
                // Any fall-through to the fetch path is a test failure.
                .get_merkle_path_response(MockResponse::Error(
                    MockErrorKind::ServiceError,
                    "getMerklePath must not be called".to_string(),
                ))
                .build(),
        );
        storage.set_services(mock.clone() as Arc<dyn WalletServices>);

        let synchronized = storage
            .synchronize_transaction_statuses()
            .await
            .expect("synchronize");

        assert_eq!(synchronized.len(), 2, "two proofs recorded");
        assert_eq!(proven_count(&storage, &mined_a).await, 1);
        assert_eq!(proven_count(&storage, &mined_b).await, 1);
        assert_eq!(proven_count(&storage, &mempool).await, 0);

        assert_eq!(req_status(&storage, &mined_a).await, "completed");
        assert_eq!(req_status(&storage, &mined_b).await, "completed");
        assert_eq!(req_status(&storage, &mempool).await, "unmined");

        assert_eq!(
            mock.call_count("get_merkle_path"),
            0,
            "the status answer already carried the proofs"
        );
        assert_eq!(mock.call_count("get_status_for_txids"), 1);
    }

    /// A status answer's block hash is stored with its proof only as 64
    /// hexadecimal characters, lowercased; any other is stored empty.
    #[tokio::test]
    async fn a_status_answers_block_hash_is_stored_only_as_64_hex_characters() {
        let storage = setup_storage().await;
        let odd = "4".repeat(64);
        let upper = "5".repeat(64);
        let (height_a, height_b) = (862_000u32, 862_001u32);
        for txid in [&odd, &upper] {
            seed_unmined(&storage, txid).await;
        }
        storage
            .set_chain_tracker(Arc::new(tracker_for(
                &[(&odd, height_a), (&upper, height_b)],
                height_b + 1,
            )))
            .await;
        let mut odd_detail = mined_with_proof(&odd, height_a);
        odd_detail.block_hash = Some("zz".repeat(32));
        let mut upper_detail = mined_with_proof(&upper, height_b);
        upper_detail.block_hash = Some("BB".repeat(32));
        let mock = Arc::new(
            MockWalletServices::builder()
                .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                    heard: Vec::new(),
                    name: "ArcadeV2".to_string(),
                    status: "success".to_string(),
                    error: None,
                    results: vec![odd_detail, upper_detail],
                }))
                .get_merkle_path_response(MockResponse::Error(
                    MockErrorKind::ServiceError,
                    "getMerklePath must not be called".to_string(),
                ))
                .build(),
        );
        storage.set_services(mock.clone() as Arc<dyn WalletServices>);
        storage
            .synchronize_transaction_statuses()
            .await
            .expect("synchronize");
        let mut stored = Vec::new();
        for txid in [&odd, &upper] {
            let (h,): (String,) =
                sqlx::query_as("SELECT block_hash FROM proven_txs WHERE txid = ?")
                    .bind(txid)
                    .fetch_one(storage.pool())
                    .await
                    .expect("proof row");
            stored.push(h);
        }
        assert_eq!(stored, vec![String::new(), "bb".repeat(32)]);
    }

    #[tokio::test]
    async fn one_unanswerable_txid_does_not_skip_the_batch() {
        let storage = setup_storage().await;
        let mined_a = crate::held_bytes::txid(0x11);
        let mined_b = crate::held_bytes::txid(0x12);
        // Arcade's per-txid call failed for this one: reported unknown,
        // never a hard error for the whole batch.
        let unanswered = "3".repeat(64);
        let (height_a, height_b) = (861_000u32, 861_001u32);

        for txid in [&mined_a, &mined_b, &unanswered] {
            seed_unmined(&storage, txid).await;
        }
        storage
            .set_chain_tracker(Arc::new(tracker_for(
                &[(&mined_a, height_a), (&mined_b, height_b)],
                height_b + 1,
            )))
            .await;

        let mock = Arc::new(
            MockWalletServices::builder()
                .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                    heard: Vec::new(),
                    name: "ArcadeV2".to_string(),
                    status: "success".to_string(),
                    error: None,
                    results: vec![
                        mined_with_proof(&mined_a, height_a),
                        mined_with_proof(&mined_b, height_b),
                        TxStatusDetail::new(&unanswered, "unknown", None),
                    ],
                }))
                .get_merkle_path_response(MockResponse::Error(
                    MockErrorKind::ServiceError,
                    "getMerklePath must not be called".to_string(),
                ))
                .build(),
        );
        storage.set_services(mock.clone() as Arc<dyn WalletServices>);

        let synchronized = storage
            .synchronize_transaction_statuses()
            .await
            .expect("synchronize");

        assert_eq!(synchronized.len(), 2, "the batch was not skipped");
        assert_eq!(proven_count(&storage, &mined_a).await, 1);
        assert_eq!(proven_count(&storage, &mined_b).await, 1);
        assert_eq!(req_status(&storage, &unanswered).await, "unmined");
        assert_eq!(mock.call_count("get_merkle_path"), 0);
    }

    #[tokio::test]
    async fn an_invalid_inline_proof_falls_back_to_the_fetch() {
        let storage = setup_storage().await;
        let txid = crate::held_bytes::txid(0x14);
        let other = "5".repeat(64); // the BUMP the status answer lies with
        let height = 862_000u32;

        seed_unmined(&storage, &txid).await;
        // The tracker only knows the honest root for this txid at this height.
        storage
            .set_chain_tracker(Arc::new(tracker_for(&[(&txid, height)], height + 1)))
            .await;

        let honest = MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&txid).unwrap(), height);
        let honest_root = honest
            .compute_root(Some(bsv_rs::Txid::from_hex(&txid).unwrap()))
            .expect("root");

        let mock = Arc::new(
            MockWalletServices::builder()
                .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                    heard: Vec::new(),
                    name: "ArcadeV2".to_string(),
                    status: "success".to_string(),
                    error: None,
                    // Mined, with a BUMP that proves a DIFFERENT transaction.
                    results: vec![TxStatusDetail {
                        txid: txid.clone(),
                        status: "mined".to_string(),
                        depth: Some(1),
                        merkle_path: Some(
                            MerklePath::from_coinbase_txid(
                                bsv_rs::Txid::from_hex(&other).unwrap(),
                                height,
                            )
                            .to_hex()
                            .unwrap(),
                        ),
                        block_height: Some(height),
                        block_hash: Some("bb".repeat(32)),
                    }],
                }))
                .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
                    name: Some("WhatsOnChain".to_string()),
                    merkle_path: Some(honest.to_hex().unwrap()),
                    header: Some(BlockHeader {
                        height,
                        hash: "cc".repeat(32),
                        merkle_root: honest_root.clone().to_string(),
                        ..Default::default()
                    }),
                    error: None,
                    notes: vec![],
                }))
                .build(),
        );
        storage.set_services(mock.clone() as Arc<dyn WalletServices>);

        let synchronized = storage
            .synchronize_transaction_statuses()
            .await
            .expect("synchronize");

        assert_eq!(synchronized.len(), 1);
        assert_eq!(proven_count(&storage, &txid).await, 1);
        assert_eq!(req_status(&storage, &txid).await, "completed");
        assert_eq!(
            mock.call_count("get_merkle_path"),
            1,
            "a rejected inline proof must never leave the wallet worse off"
        );

        // The stored proof is the honest one, not the lie.
        let (stored_root,): (String,) =
            sqlx::query_as("SELECT merkle_root FROM proven_txs WHERE txid = ?")
                .bind(&txid)
                .fetch_one(storage.pool())
                .await
                .unwrap();
        assert_eq!(stored_root, honest_root.to_string());
    }
}
