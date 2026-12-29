//! A proof row the store already holds, beside rows that ask for one.
//!
//! The rule (BRC-237): a transaction that serializes to exactly 64 bytes is
//! never taken as proven by a merkle path, so a proof row of one, held since
//! before the rule, completes and links nothing: not at the proof task's
//! opening step, not at the sync door, whichever of the rows carries the
//! bytes. An honest transaction beside it is completed as before, and one
//! whose bytes this store does not hold (a request or a proof row with
//! empty bytes) is judged by its proof's root, as on the stable line: the
//! bytes are asked of no service. One with no request is completed by the
//! status review, once it has checked the held proof's root.
//!
//! Real SQLite storage, mock services and trackers; nothing touches the
//! network.

#![cfg(feature = "sqlite")]

mod sixty_four;

use std::sync::Arc;

use bsv_rs::transaction::MockChainTracker;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{GetRawTxResult, TxStatusDetail};
use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{BlockHeader, GetMerklePathResult, GetStatusForTxidsResult};
use chrono::{Duration, Utc};

use sixty_four::*;

/// The transaction's status and whether it is linked, the request's status
/// and whether it is linked (`none` with no request).
type Rows = (String, bool, String, bool);

fn rows(tx: &str, tx_linked: bool, req: &str, req_linked: bool) -> Rows {
    (tx.into(), tx_linked, req.into(), req_linked)
}

async fn rows_of(s: &StorageSqlx, txid: &str) -> Rows {
    let (tx, tx_link): (String, Option<i64>) =
        ::sqlx::query_as("SELECT status, proven_tx_id FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(s.writer())
            .await
            .unwrap();
    let (req, req_link): (String, Option<i64>) =
        ::sqlx::query_as("SELECT status, proven_tx_id FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(s.writer())
            .await
            .unwrap()
            .unwrap_or(("none".into(), None));
    (tx, tx_link.is_some(), req, req_link.is_some())
}

/// Services that know nothing of any transaction.
fn silent() -> Arc<MockWalletServices> {
    Arc::new(MockWalletServices::new())
}

/// Services that hold the transaction of `raw`: mined, its path, its bytes.
fn chain_holds(raw: &[u8]) -> Arc<MockWalletServices> {
    chain_answers(raw, Some(raw.to_vec()))
}

/// Services that prove the transaction of `raw` and answer `bytes` for it.
fn chain_answers(raw: &[u8], bytes: Option<Vec<u8>>) -> Arc<MockWalletServices> {
    let txid = txid_of(raw);
    let (path, root) = path_of(&txid);
    let services = MockWalletServices::builder()
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "mock".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![TxStatusDetail {
                txid: txid.clone(),
                status: "mined".to_string(),
                depth: Some(2),
                ..Default::default()
            }],
        }))
        .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
            name: Some("mock".to_string()),
            merkle_path: Some(hex::encode(path.to_binary().unwrap())),
            header: Some(BlockHeader {
                version: 1,
                previous_hash: "0".repeat(64),
                merkle_root: root,
                time: 1_700_000_000,
                bits: 486_604_799,
                nonce: 1,
                hash: "b".repeat(64),
                height: HEIGHT,
            }),
            error: None,
            notes: vec![],
        }))
        .get_raw_tx_response(MockResponse::Success(GetRawTxResult {
            name: "mock".to_string(),
            txid,
            raw_tx: bytes,
            error: None,
            could_not_look: false,
        }))
        .build();
    Arc::new(services)
}

async fn root_record(s: &StorageSqlx, raw: &[u8]) {
    let txid = txid_of(raw);
    exec(
        s,
        &format!(
            "INSERT INTO proof_root_checks (txid,height,merkle_root,checked_at) \
             VALUES ('{txid}',{HEIGHT},'{txid}',datetime('now'))"
        ),
    )
    .await;
}

/// A peer's `completed` transaction row of `txid` naming its proof row,
/// carrying `raw`, newer than any row of the store by its reference.
async fn sync_transaction(s: &StorageSqlx, txid: &str, raw: Option<Vec<u8>>, named: bool) {
    let at = Utc::now() + Duration::days(1);
    let row = TableTransaction {
        transaction_id: 1,
        user_id: 1,
        txid: Some(txid.to_string()),
        status: TransactionStatus::Completed,
        reference: format!("ref-{txid}"),
        description: "synced".to_string(),
        satoshis: 0,
        version: 1,
        lock_time: 0,
        raw_tx: raw,
        input_beef: None,
        is_outgoing: false,
        proof_txid: named.then(|| "1".to_string()),
        created_at: at,
        updated_at: at,
    };
    let (from, to, identity) = ("1".repeat(64), "0".repeat(64), "02".repeat(33));
    let args = RequestSyncChunkArgs {
        from_storage_identity_key: from.clone(),
        to_storage_identity_key: to.clone(),
        identity_key: identity.clone(),
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1000,
        offsets: Vec::new(),
    };
    let chunk = SyncChunk {
        from_storage_identity_key: from,
        to_storage_identity_key: to,
        user_identity_key: identity,
        transactions: Some(vec![row]),
        ..Default::default()
    };
    s.process_sync_chunk(args, chunk).await.unwrap();
}

/// PLACE 1. A store holding a proof row of a transaction of `len` bytes
/// (with a root-check record where `recorded`) beside its `unproven` row
/// and `unmined` request; then one proof task.
async fn proof_task_beside_a_held_row(
    len: usize,
    recorded: bool,
    services: Arc<MockWalletServices>,
) -> Rows {
    let raw = tx_of_len(len, 0x61);
    let s = store(services).await;
    proof_row(&s, &raw).await;
    if recorded {
        root_record(&s, &raw).await;
    }
    transaction_row(&s, &raw, "unproven").await;
    request_row(&s, &raw, "unmined").await;
    s.synchronize_transaction_statuses().await.unwrap();
    let seen = rows_of(&s, &txid_of(&raw)).await;
    println!("PLACE 1, {len} bytes, recorded {recorded}: {seen:?}");
    seen
}

#[tokio::test]
async fn the_proof_task_completes_no_row_beside_a_held_proof_row_of_64_bytes() {
    for recorded in [false, true] {
        assert_eq!(
            proof_task_beside_a_held_row(64, recorded, silent()).await,
            rows("unproven", false, "unmined", false),
            "recorded {recorded}"
        );
    }
}

/// The 65-byte twin completes at once beside a checked proof row, and
/// beside an unchecked one through the same task's own ask.
#[tokio::test]
async fn the_proof_task_completes_the_65_byte_twin_on_a_checked_proof() {
    let done = rows("completed", true, "completed", true);
    assert_eq!(proof_task_beside_a_held_row(65, true, silent()).await, done);
    let raw = tx_of_len(65, 0x61);
    assert_eq!(
        proof_task_beside_a_held_row(65, false, chain_holds(&raw)).await,
        done
    );
    assert_eq!(
        proof_task_beside_a_held_row(65, false, silent()).await,
        rows("unproven", false, "unmined", false),
        "a proof row no tracker was asked about completes nothing by itself"
    );
}

/// PLACE 1, the reader's order: rows completed on the held proof row, a
/// newer copy synced, then the proof task.
#[tokio::test]
async fn a_newer_synced_copy_of_a_64_byte_transaction_stays_unproven_at_the_proof_task() {
    let raw = tx_of_len(64, 0x62);
    let txid = txid_of(&raw);
    let s = store(silent()).await;
    let proof = proof_row(&s, &raw).await;
    transaction_row(&s, &raw, "completed").await;
    exec(
        &s,
        &format!("UPDATE transactions SET proven_tx_id = {proof}"),
    )
    .await;
    sync_transaction(&s, &txid, Some(raw), true).await;
    assert_eq!(
        rows_of(&s, &txid).await,
        rows("unproven", false, "none", false)
    );
    s.synchronize_transaction_statuses().await.unwrap();
    assert_eq!(
        rows_of(&s, &txid).await,
        rows("unproven", false, "unmined", false)
    );
}

/// PLACE 2. A peer's `completed` row that carries no bytes, synced into a
/// store holding a proof row of its txid.
#[tokio::test]
async fn a_synced_row_without_bytes_is_judged_by_the_bytes_the_store_holds() {
    for named in [true, false] {
        for len in [64, 65] {
            let raw = tx_of_len(len, 0x63);
            let txid = txid_of(&raw);
            let s = store(silent()).await;
            proof_row(&s, &raw).await;
            sync_transaction(&s, &txid, None, named).await;
            let (status, linked, _, _) = rows_of(&s, &txid).await;
            println!("PLACE 2, {len} bytes, named {named}: {status} linked {linked}");
            let want = if len == 64 {
                ("unproven", false)
            } else {
                ("completed", named)
            };
            assert_eq!((status.as_str(), linked), want, "{len} bytes, {named}");
        }
    }
}

/// An honest transaction whose bytes this store holds nowhere, its row
/// synced without them. With a request that holds none (what a sync writes)
/// or another transaction's, the proof is asked and stored on its checked
/// root, as on the stable line; with no request none is made and nothing is
/// asked. The bytes are asked of nobody.
#[tokio::test]
async fn an_honest_row_without_bytes_completes_by_its_request_alone() {
    let requests = [
        Some(Vec::new()),
        Some(tx_of_len(65, 0x6e)),
        Some(tx_of_len(64, 0x6e)),
        None,
    ];
    for request in requests {
        let raw = tx_of_len(65, 0x64);
        let txid = txid_of(&raw);
        let services = chain_holds(&raw);
        let s = store(services.clone()).await;
        sync_transaction(&s, &txid, None, true).await;
        if let Some(bytes) = &request {
            request_row(&s, &raw, "unmined").await;
            let bytes = hex::encode(bytes);
            exec(
                &s,
                &format!("UPDATE proven_tx_reqs SET raw_tx = X'{bytes}'"),
            )
            .await;
        }
        assert_eq!(rows_of(&s, &txid).await.0, "unproven");
        for _ in 0..2 {
            s.synchronize_transaction_statuses().await.unwrap();
        }
        let after = rows_of(&s, &txid).await;
        let holds = request.as_ref().map(Vec::len);
        println!("A, not held, request holding {holds:?}: {after:?}");
        let want = if request.is_some() {
            rows("completed", true, "completed", true)
        } else {
            rows("unproven", false, "none", false)
        };
        assert_eq!(after, want, "request holding {holds:?}");
        assert_eq!(services.call_count("get_raw_tx"), 0);
    }
}

/// `listActions` with its inputs, how many actions it answers.
async fn listed(s: &StorageSqlx) -> Result<usize, String> {
    let (user, _) = s.find_or_insert_user(&"02".repeat(33)).await.unwrap();
    let auth = AuthId::with_user_id(user.identity_key, user.user_id);
    let args = bsv_rs::wallet::ListActionsArgs {
        labels: vec![],
        label_query_mode: None,
        include_labels: None,
        include_inputs: Some(true),
        include_input_source_locking_scripts: None,
        include_input_unlocking_scripts: None,
        include_outputs: None,
        include_output_locking_scripts: None,
        limit: None,
        offset: None,
        seek_permission: None,
    };
    s.list_actions(&auth, args)
        .await
        .map(|answer| answer.actions.len())
        .map_err(|e| e.to_string())
}

/// A row without bytes gets no request that holds none: `listActions` with
/// its inputs answers after the proof task as before it.
#[tokio::test]
async fn list_actions_answers_a_row_without_bytes_after_the_proof_task() {
    let raw = tx_of_len(65, 0x68);
    let s = store(silent()).await;
    let spender = transaction_row(&s, &raw, "unproven").await;
    exec(&s, "UPDATE transactions SET raw_tx = NULL").await;
    let source = transaction_row(&s, &tx_of_len(100, 0x69), "completed").await;
    exec(
        &s,
        &format!(
            "INSERT INTO outputs (user_id,transaction_id,spendable,change,vout,satoshis,provided_by,purpose,type,txid,spent_by,created_at,updated_at) \
             VALUES (1,{source},0,0,0,1,'you','','custom','{}',{spender},datetime('now'),datetime('now'))",
            txid_of(&tx_of_len(100, 0x69))
        ),
    )
    .await;
    let before = listed(&s).await;
    s.synchronize_transaction_statuses().await.unwrap();
    let after = listed(&s).await;
    println!("A1: before {before:?}, after {after:?}");
    assert_eq!((before, after), (Ok(2), Ok(2)));
    assert_eq!(rows_of(&s, &txid_of(&raw)).await.2, "none");
}

/// A proof a provider pushes for a transaction this store has no row of
/// writes nothing and asks nothing.
#[tokio::test]
async fn a_pushed_proof_of_a_transaction_not_held_writes_and_asks_nothing() {
    let raw = tx_of_len(65, 0x6a);
    let txid = txid_of(&raw);
    let services = chain_holds(&raw);
    let s = store(services.clone()).await;
    let (path, _) = path_of(&txid);
    let answer = s
        .ingest_push_proof(&txid, &path.to_binary().unwrap(), HEIGHT, &"b".repeat(64))
        .await
        .unwrap();
    let seen = held(&s, &txid).await;
    println!("A2: {answer:?}, held {seen:?}");
    assert!(
        matches!(answer, Some(ProofIngestOutcome::InvalidProof(_))),
        "{answer:?}"
    );
    assert_eq!(seen, (0, 0, None, None, String::new()));
    assert_eq!(services.call_count("get_raw_tx"), 0);
}

/// No service has the bytes: pass after pass none is asked for them, with
/// a request of empty bytes or with none.
#[tokio::test]
async fn no_pass_asks_a_service_for_the_bytes_of_a_row_without_them() {
    for with_request in [true, false] {
        let raw = tx_of_len(65, 0x6b);
        let txid = txid_of(&raw);
        let services = chain_answers(&raw, None);
        let s = store(services.clone()).await;
        sync_transaction(&s, &txid, None, true).await;
        if with_request {
            request_row(&s, &raw, "unmined").await;
            exec(&s, "UPDATE proven_tx_reqs SET raw_tx = X''").await;
        }
        for _ in 0..3 {
            s.synchronize_transaction_statuses().await.unwrap();
        }
        let (raw_asks, path_asks) = (
            services.call_count("get_raw_tx"),
            services.call_count("get_merkle_path"),
        );
        println!("A3, request {with_request}: raw asks {raw_asks}, path asks {path_asks}");
        assert_eq!(raw_asks, 0);
        assert_eq!(path_asks, usize::from(with_request), "asked once at most");
    }
}

/// A request that reads `completed` and names a proof row whose path is
/// another transaction's, of another block or of the same one: no check can
/// complete the honest row on it, so the request asks again and the row
/// completes on its own proof.
#[tokio::test]
async fn an_honest_row_beside_a_proof_row_with_anothers_path_completes() {
    for same_block in [false, true] {
        let raw = tx_of_len(65, 0x6c);
        let txid = txid_of(&raw);
        let s = store(chain_holds(&raw)).await;
        let proof = proof_row(&s, &raw).await;
        let (other, _) = path_of(&txid_of(&tx_of_len(65, 0x6d)));
        let other = hex::encode(other.to_binary().unwrap());
        exec(
            &s,
            &format!("UPDATE proven_txs SET merkle_path = X'{other}'"),
        )
        .await;
        if same_block {
            // The block the services name.
            let hash = "b".repeat(64);
            exec(&s, &format!("UPDATE proven_txs SET block_hash = '{hash}'")).await;
        }
        transaction_row(&s, &raw, "unproven").await;
        request_row(&s, &raw, "completed").await;
        exec(
            &s,
            &format!("UPDATE proven_tx_reqs SET proven_tx_id = {proof}"),
        )
        .await;
        MonitorStorage::review_status(&*s).await.unwrap();
        s.synchronize_transaction_statuses().await.unwrap();
        let after = rows_of(&s, &txid).await;
        println!("A4, same block {same_block}: {after:?}");
        assert_eq!(after, rows("completed", true, "completed", true));
    }
}

/// ITEM 5, the same row beside a proof row that arrived after it, never
/// checked: the bytes are the proof row's.
#[tokio::test]
async fn an_honest_row_without_bytes_beside_a_later_proof_row_completes() {
    let raw = tx_of_len(65, 0x65);
    let txid = txid_of(&raw);
    let s = store(chain_holds(&raw)).await;
    sync_transaction(&s, &txid, None, true).await;
    proof_row(&s, &raw).await;
    let before = rows_of(&s, &txid).await;
    s.synchronize_transaction_statuses().await.unwrap();
    let after = rows_of(&s, &txid).await;
    println!("ITEM 5a, proof row behind: {before:?} then {after:?}");
    assert_eq!(after, rows("completed", true, "completed", true));
}

/// ITEM 5, second case. A held proof row with empty bytes, its root
/// recorded or not, beside an honest `unproven` row that holds the bytes or
/// does not, and a request that asks (`unmined`) or that reads `completed`
/// and names the proof row; proof tasks and status reviews.
#[tokio::test]
async fn an_honest_row_beside_a_proof_row_with_empty_bytes_completes() {
    let mut stuck = Vec::new();
    for recorded in [true, false] {
        for holds_bytes in [true, false] {
            for request in ["unmined", "completed"] {
                let raw = tx_of_len(65, 0x66);
                let txid = txid_of(&raw);
                let s = store(chain_holds(&raw)).await;
                let proof = proof_row(&s, &raw).await;
                exec(&s, "UPDATE proven_txs SET raw_tx = X''").await;
                if recorded {
                    root_record(&s, &raw).await;
                }
                transaction_row(&s, &raw, "unproven").await;
                request_row(&s, &raw, request).await;
                if !holds_bytes {
                    exec(&s, "UPDATE transactions SET raw_tx = NULL").await;
                    exec(&s, "UPDATE proven_tx_reqs SET raw_tx = X''").await;
                }
                if request == "completed" {
                    exec(
                        &s,
                        &format!("UPDATE proven_tx_reqs SET proven_tx_id = {proof}"),
                    )
                    .await;
                }
                for _ in 0..2 {
                    s.synchronize_transaction_statuses().await.unwrap();
                    MonitorStorage::review_status(&*s).await.unwrap();
                }
                let after = rows_of(&s, &txid).await;
                println!(
                    "ITEM 5b, recorded {recorded}, bytes {holds_bytes}, request {request}: {after:?}"
                );
                if after != rows("completed", true, "completed", true) {
                    stuck.push((recorded, holds_bytes, request, after));
                }
            }
        }
    }
    assert!(stuck.is_empty(), "left unproven: {stuck:?}");
}

/// ITEM 5, a request that reads `completed` and names no proof row, beside
/// an honest `unproven` row and a proof row never checked.
#[tokio::test]
async fn an_honest_row_whose_completed_request_names_no_proof_row_completes() {
    let raw = tx_of_len(65, 0x67);
    let txid = txid_of(&raw);
    let s = store(chain_holds(&raw)).await;
    proof_row(&s, &raw).await;
    transaction_row(&s, &raw, "unproven").await;
    request_row(&s, &raw, "completed").await;
    s.synchronize_transaction_statuses().await.unwrap();
    let after = rows_of(&s, &txid).await;
    println!("ITEM 5b, a completed request that names none: {after:?}");
    assert_eq!(after, rows("completed", true, "completed", true));
}

/// An `unproven` row of `len` bytes with no request and no bytes of its
/// own, beside a proof row never checked: one whose bytes are empty, or
/// (`held`) the transaction's. Proof tasks and status reviews, a review
/// first where `review_first`; the tracker confirms every root, refutes
/// every one (`Some(false)`) or is not there (`None`).
async fn no_request_beside_a_held_proof_row(
    len: usize,
    held: bool,
    review_first: bool,
    confirms: Option<bool>,
) -> (Rows, (i64, i64), usize) {
    let raw = tx_of_len(len, 0x6f);
    let txid = txid_of(&raw);
    let services = chain_holds(&raw);
    let s = store(services.clone()).await;
    // The store's tracker confirms every root.
    match confirms {
        Some(true) => {}
        Some(false) => {
            s.set_chain_tracker(Arc::new(MockChainTracker::new(1_000_000)))
                .await;
        }
        None => s.clear_chain_tracker().await,
    }
    proof_row(&s, &raw).await;
    if !held {
        exec(&s, "UPDATE proven_txs SET raw_tx = X''").await;
    }
    transaction_row(&s, &raw, "unproven").await;
    exec(&s, "UPDATE transactions SET raw_tx = NULL").await;
    if review_first {
        MonitorStorage::review_status(&*s).await.unwrap();
    }
    for _ in 0..3 {
        s.synchronize_transaction_statuses().await.unwrap();
        MonitorStorage::review_status(&*s).await.unwrap();
    }
    let (proofs, checks, ..) = self::held(&s, &txid).await;
    let after = rows_of(&s, &txid).await;
    println!("NO REQUEST, {len} bytes, held {held}, review first {review_first}: {after:?}, proofs {proofs}, checks {checks}");
    (after, (proofs, checks), services.call_count("get_raw_tx"))
}

/// An honest `unproven` row with no request, its bytes held nowhere, beside
/// a proof row with empty bytes that was never checked: the status review
/// checks the proof's root, then links and completes the row, as on the
/// stable line. No request is made and no service is asked for the bytes.
#[tokio::test]
async fn an_honest_row_without_a_request_completes_on_its_held_proofs_checked_root() {
    assert_eq!(
        no_request_beside_a_held_proof_row(65, false, false, Some(true)).await,
        (rows("completed", true, "none", false), (1, 1), 0)
    );
}

/// The same row where the root is not confirmed: with no tracker nothing is
/// written.
#[tokio::test]
async fn a_row_without_a_request_waits_where_no_tracker_answers() {
    assert_eq!(
        no_request_beside_a_held_proof_row(65, false, false, None).await,
        (rows("unproven", false, "none", false), (1, 0), 0)
    );
}

/// A root the tracker refutes completes nothing: the proof row goes and a
/// request asks for the proof, as every refuted unchecked proof's does.
#[tokio::test]
async fn a_row_without_a_request_asks_again_where_its_held_proof_is_refuted() {
    let (after, stored, raw_asks) =
        no_request_beside_a_held_proof_row(65, false, false, Some(false)).await;
    assert_eq!(after, rows("unproven", false, "unmined", false));
    assert_eq!((stored, raw_asks), ((0, 0), 0));
}

/// Where a copy of the transaction is held and is 64 bytes long, the review
/// completes nothing on the proof row, whichever task runs first.
#[tokio::test]
async fn a_64_byte_row_without_a_request_completes_on_no_held_proof() {
    for review_first in [true, false] {
        let (after, stored, _) =
            no_request_beside_a_held_proof_row(64, true, review_first, Some(true)).await;
        assert_eq!(after, rows("unproven", false, "unmined", false));
        assert_eq!(stored, (1, 0), "review first {review_first}");
    }
}
