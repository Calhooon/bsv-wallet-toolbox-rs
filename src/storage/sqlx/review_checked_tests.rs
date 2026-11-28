//! The per-user status review's completing write (`maintenance.rs`): the
//! checked proof is read inside the write that completes, and the log
//! counts the rows it completed, not the ones it left.

use chrono::Utc;

use super::reorg_tests::{insert_proven, insert_req, seed_completed_tx, seed_user, storage};
use crate::proof_leaf::{honest_path, tx_of_len, txid_of};

const HEIGHT: u32 = 900;

/// The per-user status review over an `unproven` row whose request says
/// `completed` beside a proof row: its log, and the row's status after.
async fn reviewed(checked: bool) -> (String, String) {
    let s = storage().await;
    let raw = tx_of_len(65, 0x44);
    let txid = txid_of(&raw);
    let (path, root) = honest_path(&txid, HEIGHT);
    let (user_id, auth) = seed_user(&s).await;
    let proven = insert_proven(
        &s,
        &txid,
        HEIGHT,
        &"d".repeat(64),
        &raw,
        &path.to_binary().unwrap(),
    )
    .await;
    if checked {
        let mut w = s.writer().acquire().await.unwrap();
        super::proof_root_checks::record_root_checked_on(&mut w, &txid, HEIGHT, &root)
            .await
            .unwrap();
    }
    insert_req(&s, &txid, &raw, "completed", 0, Some(proven), Utc::now()).await;
    let row = seed_completed_tx(&s, user_id, &txid, None, Some(&raw)).await;
    sqlx::query("UPDATE transactions SET status = 'unproven' WHERE transaction_id = ?")
        .bind(row)
        .execute(s.writer())
        .await
        .unwrap();
    let log = crate::storage::WalletStorageWriter::review_status(&s, &auth, Utc::now())
        .await
        .unwrap()
        .log;
    let status: String =
        sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
            .bind(row)
            .fetch_one(s.pool())
            .await
            .unwrap();
    println!("CELL review checked {checked}: {status} log {log:?}");
    (log, status)
}

#[tokio::test]
async fn the_review_log_counts_the_rows_it_completed() {
    let (log, status) = reviewed(true).await;
    assert_eq!(status, "completed");
    assert!(log.contains("Fixed 1 status mismatches."), "{log}");
}

#[tokio::test]
async fn the_review_log_counts_no_row_it_left() {
    let (log, status) = reviewed(false).await;
    assert_eq!(status, "unproven");
    assert!(!log.contains("status mismatches"), "{log}");
}
