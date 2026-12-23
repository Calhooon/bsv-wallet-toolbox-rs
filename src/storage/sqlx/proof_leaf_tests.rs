//! A transaction that serializes to exactly 64 bytes is never taken as
//! proven by a merkle path (BRC-237, `crate::proof_leaf`): the witnesses at
//! the proof-row funnel, the proof pass, the stored-proof read check and
//! the checked-proof read. Each has the same shape at 65 bytes beside it,
//! proven as before. The transactions parse (one input with an empty
//! script, one output), the paths are honest and the tracker confirms
//! their roots.

use std::sync::Arc;

use bsv_rs::transaction::{MerklePath, MockChainTracker};
use chrono::Utc;

use super::proof_completion::CheckedProof;
use super::proof_root_checks::{check_unchecked_stored_proof_on, root_checked_on, ReadCheck};
use super::reorg_tests::{
    insert_proven, insert_req, open_gate, proven_row, req_state, seed_completed_tx, seed_user,
    storage,
};
use super::StorageSqlx;
use crate::proof_leaf::{honest_path, tx_of_len, txid_of};
use crate::storage::{MonitorStorage, ProofIngestOutcome};

const HEIGHT: u32 = 900;

/// A parsing transaction of `len` bytes, its txid, its honest path's bytes
/// and root, and a tracker that confirms the root at `HEIGHT`.
fn scene(len: usize) -> (Vec<u8>, String, Vec<u8>, String, MockChainTracker) {
    let raw = tx_of_len(len, 0x42);
    let txid = txid_of(&raw);
    let (path, root) = honest_path(&txid, HEIGHT);
    let mut tracker = MockChainTracker::new(HEIGHT + 6);
    tracker.add_root(HEIGHT, root.clone());
    (raw, txid, path.to_binary().unwrap(), root, tracker)
}

async fn recorded(s: &StorageSqlx, txid: &str, root: &str) -> bool {
    let mut conn = s.pool().acquire().await.unwrap();
    root_checked_on(&mut conn, txid, HEIGHT, root)
        .await
        .unwrap()
}

async fn ingest(len: usize) -> (StorageSqlx, String, String, ProofIngestOutcome) {
    let s = storage().await;
    let (raw, txid, path, root, tracker) = scene(len);
    let (user_id, _) = seed_user(&s).await;
    insert_req(&s, &txid, &raw, "unmined", 0, None, Utc::now()).await;
    let row = seed_completed_tx(&s, user_id, &txid, None, Some(&raw)).await;
    sqlx::query("UPDATE transactions SET status = 'unproven' WHERE transaction_id = ?")
        .bind(row)
        .execute(s.writer())
        .await
        .unwrap();
    open_gate(&s, HEIGHT).await;
    s.set_chain_tracker(Arc::new(tracker)).await;
    let out = s
        .ingest_merkle_proof(&txid, &path, HEIGHT, &"c".repeat(64), None)
        .await
        .unwrap();
    (s, txid, root, out)
}

async fn tx_status(s: &StorageSqlx, txid: &str) -> String {
    sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(s.pool())
        .await
        .unwrap()
}

#[tokio::test]
async fn the_funnel_stores_no_proof_row_for_a_64_byte_transaction() {
    let (s, txid, root, out) = ingest(64).await;
    assert!(
        matches!(&out, ProofIngestOutcome::InvalidProof(why) if why.contains("exactly 64 bytes")),
        "{out:?}"
    );
    assert!(proven_row(&s, &txid).await.is_none(), "no proof row");
    assert!(!recorded(&s, &txid, &root).await, "no root-check record");
    assert_eq!(
        tx_status(&s, &txid).await,
        "unproven",
        "not completed, not failed"
    );
    assert_eq!(req_state(&s, &txid).await.unwrap().0, "unmined");
}

#[tokio::test]
async fn the_funnel_stores_the_proof_row_of_a_65_byte_transaction() {
    let (s, txid, root, out) = ingest(65).await;
    assert!(matches!(out, ProofIngestOutcome::Ingested(_)), "{out:?}");
    assert!(proven_row(&s, &txid).await.is_some());
    assert!(recorded(&s, &txid, &root).await);
    assert_eq!(tx_status(&s, &txid).await, "completed");
    assert_eq!(req_state(&s, &txid).await.unwrap().0, "completed");
}

/// The funnel copies into the proof row the bytes it hashed: a held copy
/// that does not hash to the txid is passed over for the one that does.
#[tokio::test]
async fn the_funnel_stores_the_bytes_it_hashed() {
    let s = storage().await;
    let (raw, txid, path, _, tracker) = scene(65);
    let (user_id, _) = seed_user(&s).await;
    seed_completed_tx(&s, user_id, &txid, None, Some(&tx_of_len(65, 0x43))).await;
    insert_req(&s, &txid, &raw, "unmined", 0, None, Utc::now()).await;
    open_gate(&s, HEIGHT).await;
    s.set_chain_tracker(Arc::new(tracker)).await;
    let out = s
        .ingest_merkle_proof(&txid, &path, HEIGHT, &"c".repeat(64), None)
        .await
        .unwrap();
    assert!(matches!(out, ProofIngestOutcome::Ingested(_)), "{out:?}");
    let stored: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM proven_txs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(s.pool())
        .await
        .unwrap();
    assert_eq!(stored, raw);
}

/// The proof pass over time: the request of a 64-byte transaction is asked
/// of no source and counted no attempt, pass after pass; its history says
/// why once; the request keeps its status and the row stays unproven.
#[tokio::test]
async fn the_proof_pass_asks_nothing_for_a_64_byte_transaction_and_fails_no_row() {
    let s = storage().await;
    let (raw, txid, _, _, tracker) = scene(64);
    let (user_id, _) = seed_user(&s).await;
    insert_req(&s, &txid, &raw, "unmined", 0, None, Utc::now()).await;
    let row = seed_completed_tx(&s, user_id, &txid, None, Some(&raw)).await;
    sqlx::query("UPDATE transactions SET status = 'unproven' WHERE transaction_id = ?")
        .bind(row)
        .execute(s.writer())
        .await
        .unwrap();
    open_gate(&s, HEIGHT).await;
    s.set_chain_tracker(Arc::new(tracker)).await;
    // No services are set: a pass that asked any source would fail here.
    for _ in 0..3 {
        let done = s.synchronize_transaction_statuses().await.unwrap();
        assert!(done.is_empty());
    }
    let (status, attempts, linked, _) = req_state(&s, &txid).await.unwrap();
    assert_eq!((status.as_str(), attempts, linked), ("unmined", 0, None));
    assert_eq!(tx_status(&s, &txid).await, "unproven");
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(s.pool())
        .await
        .unwrap();
    let history: serde_json::Value = serde_json::from_str(&history).unwrap();
    let notes: Vec<_> = history["notes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|n| n["what"] == "pathProvesNothing")
        .collect();
    assert_eq!(notes.len(), 1, "{history}");
    assert_eq!(notes[0]["why"], "sixtyFourByteTransaction");
}

/// A stored, never-checked proof row of `len` bytes read by the read check
/// with a tracker that confirms its root.
async fn read_check(len: usize) -> (StorageSqlx, String, String, i64, ReadCheck) {
    let s = storage().await;
    let (raw, txid, path, root, tracker) = scene(len);
    let id = insert_proven(&s, &txid, HEIGHT, &"c".repeat(64), &raw, &path).await;
    sqlx::query("UPDATE proven_txs SET merkle_root = ? WHERE proven_tx_id = ?")
        .bind(&root)
        .bind(id)
        .execute(s.writer())
        .await
        .unwrap();
    let path = MerklePath::from_binary(&path).unwrap();
    let mut conn = s.pool().acquire().await.unwrap();
    let verdict = check_unchecked_stored_proof_on(
        &mut conn,
        Some(s.writer()),
        Some(&tracker),
        &txid,
        &path,
        None,
    )
    .await
    .unwrap();
    drop(conn);
    (s, txid, root, id, verdict)
}

#[tokio::test]
async fn the_read_check_confirms_no_stored_row_of_a_64_byte_transaction() {
    let (s, txid, root, id, verdict) = read_check(64).await;
    assert_eq!(verdict, ReadCheck::ProvesNothing);
    assert!(!verdict.may_store());
    assert!(!recorded(&s, &txid, &root).await, "no root-check record");
    assert!(
        proven_row(&s, &txid).await.is_some(),
        "the row is not demoted"
    );
    // Whatever record stands, the row is not a checked proof.
    let mut w = s.writer().acquire().await.unwrap();
    super::proof_root_checks::record_root_checked_on(&mut w, &txid, HEIGHT, &root)
        .await
        .unwrap();
    assert!(CheckedProof::read_on(&mut w, &txid, id)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn the_read_check_confirms_the_stored_row_of_a_65_byte_transaction() {
    let (s, txid, root, id, verdict) = read_check(65).await;
    assert_eq!(verdict, ReadCheck::Confirmed);
    assert!(recorded(&s, &txid, &root).await);
    let mut w = s.writer().acquire().await.unwrap();
    assert!(CheckedProof::read_on(&mut w, &txid, id)
        .await
        .unwrap()
        .is_some());
}

/// A stored row that does not hold its transaction's bytes (none, or
/// another's) is judged by its root alone, as on the stable line.
#[tokio::test]
async fn the_read_check_judges_a_stored_row_without_its_bytes_by_its_root() {
    for held in [Vec::new(), tx_of_len(65, 0x43)] {
        let (recorded, verdict) = read_check_holding(&held).await;
        assert_eq!(verdict, ReadCheck::Confirmed, "{} bytes", held.len());
        assert!(recorded, "{} bytes", held.len());
    }
}

/// The read check of a stored row holding `held`, not its transaction's
/// bytes: whether the root is recorded, and the verdict.
async fn read_check_holding(held: &[u8]) -> (bool, ReadCheck) {
    let s = storage().await;
    let (_, txid, path, root, tracker) = scene(65);
    insert_proven(&s, &txid, HEIGHT, &"c".repeat(64), held, &path).await;
    let path = MerklePath::from_binary(&path).unwrap();
    let mut conn = s.pool().acquire().await.unwrap();
    let verdict = check_unchecked_stored_proof_on(
        &mut conn,
        Some(s.writer()),
        Some(&tracker),
        &txid,
        &path,
        None,
    )
    .await
    .unwrap();
    drop(conn);
    (recorded(&s, &txid, &root).await, verdict)
}

/// A held proof row of a transaction of exactly 64 bytes, its root recorded
/// as checked before the rule, is no evidence: not of a take at the receive
/// door (`held_receipts::was_taken`) and not of the chain for the retirement
/// of a failed root (`abort_action::chain_evidence_for`). Its 65-byte twin
/// is both, as before.
#[tokio::test]
async fn a_held_proof_row_of_64_bytes_is_no_evidence() {
    for (len, evidence) in [(64, false), (65, true)] {
        let s = storage().await;
        let (raw, txid, path, root, _) = scene(len);
        insert_proven(&s, &txid, HEIGHT, &"d".repeat(64), &raw, &path).await;
        sqlx::query("UPDATE proven_txs SET merkle_root = ? WHERE txid = ?")
            .bind(&root)
            .bind(&txid)
            .execute(s.writer())
            .await
            .unwrap();
        let mut conn = s.writer().acquire().await.unwrap();
        super::proof_root_checks::record_root_checked_on(&mut conn, &txid, HEIGHT, &root)
            .await
            .unwrap();
        let taken = super::held_receipts::was_taken(&mut conn, &txid)
            .await
            .unwrap();
        drop(conn);
        let chain = super::abort_action::chain_evidence_for(&s, &txid)
            .await
            .unwrap();
        println!("PLACE 4, {len} bytes: taken {taken}, chain evidence {chain:?}");
        assert_eq!(
            (taken, chain.is_some()),
            (evidence, evidence),
            "{len} bytes"
        );
    }
}
