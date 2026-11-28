//! The rule of proof at the places this crate judges a path itself
//! (BRC-237: a transaction that serializes to exactly 64 bytes is never
//! taken as proven by a merkle path), each through its real task or door,
//! each beside its 65-byte twin, proven as today.
//!
//! Real SQLite storage, mock services and trackers; nothing touches the
//! network.

#![cfg(feature = "sqlite")]

mod sixty_four;

use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::TxStatusDetail;
use bsv_wallet_toolbox_rs::{
    BlockHeader, GetMerklePathResult, GetStatusForTxidsResult, MonitorStorage,
};

use sixty_four::*;

/// Services whose status answer calls `txid` mined two deep and whose path
/// answer is its one-transaction path at [`HEIGHT`].
fn chain_holds(txid: &str) -> MockWalletServices {
    let (path, root) = path_of(txid);
    MockWalletServices::builder()
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            name: "mock".to_string(),
            status: "success".to_string(),
            error: None,
            results: vec![TxStatusDetail {
                txid: txid.to_string(),
                status: "mined".to_string(),
                depth: Some(2),
                ..Default::default()
            }],
        }))
        .get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
            name: Some("mock".to_string()),
            merkle_path: Some(hex::encode(path.to_binary())),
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
        .build()
}

/// The proof task over a request of a transaction of `len` bytes, run
/// twice: what the store then holds and how many paths were asked.
async fn proof_task(len: usize) -> ((i64, i64, Option<String>, Option<String>, String), usize) {
    let raw = tx_of_len(len, 0x31);
    let txid = txid_of(&raw);
    let services = std::sync::Arc::new(chain_holds(&txid));
    let s = store(services.clone()).await;
    transaction_row(&s, &raw, "unproven").await;
    request_row(&s, &raw, "unmined").await;
    s.synchronize_transaction_statuses().await.unwrap();
    s.synchronize_transaction_statuses().await.unwrap();
    let held = held(&s, &txid).await;
    let asks = services.call_count("get_merkle_path");
    println!("proof task, {len} bytes: {held:?}, paths asked {asks}");
    (held, asks)
}

/// ITEM 3: the proof task asks no path for a 64-byte transaction's request
/// and stores no proof row; the request keeps its word (never failed), its
/// history says why once, and the transaction stays unproven.
#[tokio::test]
async fn the_proof_task_stores_no_proof_for_a_64_byte_transaction() {
    let ((proofs, checks, tx, req, history), asks) = proof_task(64).await;
    assert_eq!(
        (proofs, checks),
        (0, 0),
        "no proof row, no root-check record"
    );
    assert_eq!(tx.as_deref(), Some("unproven"));
    assert_eq!(
        req.as_deref(),
        Some("unmined"),
        "the request keeps its word"
    );
    assert_eq!(asks, 0, "no path asked");
    assert_eq!(
        history.matches("pathProvesNothing").count(),
        1,
        "one note: {history}"
    );
    assert!(history.contains("sixtyFourByteTransaction"));
}

#[tokio::test]
async fn the_proof_task_proves_the_65_byte_twin_as_today() {
    let ((proofs, checks, tx, req, _), asks) = proof_task(65).await;
    assert_eq!((proofs, checks), (1, 1));
    assert_eq!(tx.as_deref(), Some("completed"));
    assert_eq!(req.as_deref(), Some("completed"));
    assert!(asks >= 1);
}

/// A pushed path (Arcade's inline path, the reorg's re-anchor) for a
/// transaction of `len` bytes, through the funnel every stored proof
/// passes: with no proof row held, or with one held at [`HEIGHT`] and the
/// pushed path one block later (a re-anchor). What the answer says, the
/// proof rows and the height the row then holds.
async fn pushed(len: usize, held_row: bool) -> (String, i64, Option<i64>, Option<String>) {
    let raw = tx_of_len(len, 0x32);
    let txid = txid_of(&raw);
    let s = store(std::sync::Arc::new(MockWalletServices::new())).await;
    transaction_row(&s, &raw, "unproven").await;
    request_row(&s, &raw, "unmined").await;
    if held_row {
        proof_row(&s, &raw).await;
    }
    let path = bsv_rs::transaction::MerklePath::from_coinbase_txid(&txid, HEIGHT + 1);
    let answer = s
        .ingest_push_proof(&txid, &path.to_binary(), HEIGHT + 1, &"c".repeat(64))
        .await
        .unwrap();
    let answer = format!("{answer:?}");
    let (proofs, _, tx, _, _) = held(&s, &txid).await;
    let height: Option<i64> = sqlx::query_scalar("SELECT height FROM proven_txs WHERE txid = ?")
        .bind(&txid)
        .fetch_optional(s.writer())
        .await
        .unwrap();
    println!("pushed, {len} bytes, held row {held_row}: {answer} proofs {proofs} height {height:?} tx {tx:?}");
    (answer, proofs, height, tx)
}

/// ITEM 3: the funnel stores no proof row for a 64-byte transaction.
#[tokio::test]
async fn the_funnel_stores_no_proof_row_for_a_64_byte_transaction() {
    let (answer, proofs, _, tx) = pushed(64, false).await;
    assert!(answer.contains("proves nothing"), "{answer}");
    assert_eq!(proofs, 0);
    assert_eq!(tx.as_deref(), Some("unproven"));
}

/// ITEM 3: nor re-anchors a held one.
#[tokio::test]
async fn the_funnel_re_anchors_no_proof_row_of_a_64_byte_transaction() {
    let (answer, proofs, height, _) = pushed(64, true).await;
    assert!(answer.contains("proves nothing"), "{answer}");
    assert_eq!((proofs, height), (1, Some(i64::from(HEIGHT))));
}

#[tokio::test]
async fn the_funnel_stores_and_re_anchors_the_65_byte_twin_as_today() {
    let (_, proofs, height, tx) = pushed(65, false).await;
    assert_eq!((proofs, height), (1, Some(i64::from(HEIGHT + 1))));
    assert_eq!(tx.as_deref(), Some("completed"));
    let (_, proofs, height, _) = pushed(65, true).await;
    assert_eq!((proofs, height), (1, Some(i64::from(HEIGHT + 1))));
}

/// The status review over a stored proof row of a transaction of `len`
/// bytes that was never checked (stored before migration 005, or merged by
/// a sync), its request `completed` and linked to it, its transaction
/// `unproven`, the store's tracker confirming every root; with `recorded`
/// the row also carries a root-check record (written before this rule).
async fn review(len: usize, recorded: bool) -> (i64, i64, Option<String>, Option<String>, String) {
    let raw = tx_of_len(len, 0x33);
    let txid = txid_of(&raw);
    let s = store(std::sync::Arc::new(MockWalletServices::new())).await;
    transaction_row(&s, &raw, "unproven").await;
    request_row(&s, &raw, "completed").await;
    let proof = proof_row(&s, &raw).await;
    exec(
        &s,
        &format!("UPDATE proven_tx_reqs SET proven_tx_id = {proof}"),
    )
    .await;
    if recorded {
        exec(&s, &format!("INSERT INTO proof_root_checks (txid,height,merkle_root,checked_at) VALUES ('{txid}',{HEIGHT},'{txid}',datetime('now'))")).await;
    }
    s.review_status().await.unwrap();
    let held = held(&s, &txid).await;
    println!("review, {len} bytes, recorded {recorded}: {held:?}");
    held
}

/// ITEM 4: a stored proof row of a 64-byte transaction is not a checked
/// proof: the read check asks nothing and writes no record, and nothing
/// completes on it.
#[tokio::test]
async fn the_review_takes_no_stored_proof_of_a_64_byte_transaction_as_checked() {
    let (proofs, checks, tx, _, _) = review(64, false).await;
    assert_eq!((proofs, checks), (1, 0), "no root-check record written");
    assert_eq!(tx.as_deref(), Some("unproven"));
    let (_, checks, tx, _, _) = review(64, true).await;
    assert_eq!(checks, 1);
    assert_eq!(
        tx.as_deref(),
        Some("unproven"),
        "a record does not make it checked"
    );
}

#[tokio::test]
async fn the_review_completes_the_65_byte_twin_as_today() {
    let (proofs, checks, tx, _, _) = review(65, false).await;
    assert_eq!((proofs, checks), (1, 1));
    assert_eq!(tx.as_deref(), Some("completed"));
    let (_, _, tx, _, _) = review(65, true).await;
    assert_eq!(tx.as_deref(), Some("completed"));
}

/// The proof task over a request that holds no bytes of its own (a row a
/// sync stored with none) beside a transaction row of `len` bytes, run
/// twice: what the store then holds and how many paths were asked.
async fn proof_task_request_without_bytes(
    len: usize,
) -> ((i64, i64, Option<String>, Option<String>, String), usize) {
    let raw = tx_of_len(len, 0x32);
    let txid = txid_of(&raw);
    let services = std::sync::Arc::new(chain_holds(&txid));
    let s = store(services.clone()).await;
    transaction_row(&s, &raw, "unproven").await;
    exec(
        &s,
        &format!(
            "INSERT INTO proven_tx_reqs (txid,status,attempts,history,notified,notify,raw_tx,created_at,updated_at) \
             VALUES ('{txid}','unmined',0,'{{}}',0,'{{}}',X'',datetime('now'),datetime('now'))"
        ),
    )
    .await;
    s.synchronize_transaction_statuses().await.unwrap();
    s.synchronize_transaction_statuses().await.unwrap();
    let held = held(&s, &txid).await;
    let asks = services.call_count("get_merkle_path");
    println!("proof task, request without bytes, {len} bytes: {held:?}, paths asked {asks}");
    (held, asks)
}

/// The proof task reads the bytes the proof-row funnel reads (the
/// request's, else the transaction row's): a request without bytes of its
/// own beside a 64-byte transaction row is asked no path, over two passes;
/// its 65-byte twin is asked and proven as before.
#[tokio::test]
async fn a_request_without_bytes_beside_a_64_byte_transaction_is_asked_no_path() {
    let twin = proof_task_request_without_bytes(65).await;
    let sixty_four = proof_task_request_without_bytes(64).await;
    let ((proofs, _, tx, req, _), asks) = twin;
    assert_eq!(
        (proofs, tx.as_deref(), req.as_deref()),
        (1, Some("completed"), Some("completed"))
    );
    assert!(asks >= 1);
    let ((proofs, checks, tx, req, history), asks) = sixty_four;
    assert_eq!(asks, 0, "no path asked over two passes");
    assert_eq!((proofs, checks), (0, 0));
    assert_eq!(tx.as_deref(), Some("unproven"));
    assert_eq!(
        req.as_deref(),
        Some("unmined"),
        "the request keeps its word"
    );
    assert_eq!(history.matches("pathProvesNothing").count(), 1, "{history}");
}

/// Rows a store already holds are not rewritten: a transaction of `len`
/// bytes held `completed` beside its `completed` request and a proof row
/// linked to both (as an earlier version could store them), put through
/// the status review and two passes of the proof task, the store's tracker
/// confirming every root. What the store then holds and the paths asked.
async fn held_completed(len: usize) -> ((i64, i64, Option<String>, Option<String>, String), usize) {
    let raw = tx_of_len(len, 0x34);
    let txid = txid_of(&raw);
    let services = std::sync::Arc::new(chain_holds(&txid));
    let s = store(services.clone()).await;
    transaction_row(&s, &raw, "completed").await;
    request_row(&s, &raw, "completed").await;
    let proof = proof_row(&s, &raw).await;
    exec(
        &s,
        &format!("UPDATE proven_tx_reqs SET proven_tx_id = {proof}"),
    )
    .await;
    exec(
        &s,
        &format!("UPDATE transactions SET proven_tx_id = {proof}"),
    )
    .await;
    s.review_status().await.unwrap();
    s.synchronize_transaction_statuses().await.unwrap();
    s.synchronize_transaction_statuses().await.unwrap();
    let held = held(&s, &txid).await;
    let asks = services.call_count("get_merkle_path");
    println!("held completed, {len} bytes: {held:?}, paths asked {asks}");
    (held, asks)
}

#[tokio::test]
async fn a_completed_word_and_proof_row_a_store_holds_for_a_64_byte_transaction_stay() {
    for len in [65usize, 64] {
        let ((proofs, checks, tx, req, _), asks) = held_completed(len).await;
        assert_eq!(proofs, 1, "{len} bytes: the proof row stays");
        assert_eq!(tx.as_deref(), Some("completed"), "{len} bytes");
        assert_eq!(req.as_deref(), Some("completed"), "{len} bytes");
        assert_eq!(
            asks, 0,
            "{len} bytes: nothing asked for a completed request"
        );
        if len == 64 {
            assert_eq!(checks, 0, "the read check writes no record for it");
        }
    }
}
