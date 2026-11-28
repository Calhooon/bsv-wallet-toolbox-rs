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
