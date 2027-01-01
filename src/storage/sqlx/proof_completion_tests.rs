//! Two rows of one txid, the action that paid and the payment received, one of
//! which ended, and one checked proof of it.

use super::checked_evidence_tests::checked;
use super::held_receipt_scope_tests::{
    p_raw, r_raw, read, seed, write_word, Cell, Writer, PAYMENT, P_HEIGHT,
};
use super::reorg_tests::single_leaf_bump;
use crate::storage::{MonitorStorage, ProofIngestOutcome};

/// X's action P given up, its coin back; Y's received row of P taken.
async fn one_ended() -> Cell {
    let c = seed("sending").await;
    assert!(write_word(&c, Writer::Abort).await);
    let taken = "UPDATE transactions SET status = 'unproven' WHERE transaction_id = ?";
    let taken = sqlx::query(taken).bind(c.y_row);
    taken.execute(c.s.writer()).await.unwrap();
    c
}

async fn prove(c: &Cell) -> ProofIngestOutcome {
    let path = single_leaf_bump(P_HEIGHT, &c.p);
    let hash = "0".repeat(64);
    let kept = c.s.ingest_merkle_proof(&c.p, &path, P_HEIGHT, &hash, None);
    let kept = kept.await.unwrap();
    assert!(checked(c, &c.p).await);
    kept
}

/// The coin P spends and P's change, X's: whether each is free, and the row
/// that spends the first.
async fn coins_of_x(c: &Cell) -> (bool, Option<i64>, bool) {
    sqlx::query_as(
        "SELECT o.spendable, o.spent_by, (SELECT spendable FROM outputs WHERE transaction_id = ?1) \
         FROM outputs o JOIN transactions t ON t.transaction_id = o.transaction_id \
         WHERE t.txid <> ?2 AND t.user_id = (SELECT user_id FROM transactions WHERE transaction_id = ?1)",
    )
    .bind(c.x_row)
    .bind(&c.p)
    .fetch_one(c.s.pool())
    .await
    .unwrap()
}

/// Both rows complete, each with its own coins: X's coin is spent by X's row and
/// X's change counted, Y's payment counted for Y.
#[tokio::test]
async fn one_proof_completes_a_failed_row_and_a_standing_one() {
    let c = one_ended().await;
    assert_eq!(coins_of_x(&c).await, (true, None, false));
    assert!(matches!(prove(&c).await, ProofIngestOutcome::Ingested(_)));
    let got = read(&c).await;
    assert_eq!((&*got.x_row, &*got.y_row), ("completed", "completed"));
    assert_eq!(coins_of_x(&c).await, (false, Some(c.x_row), true));
    assert_eq!(got.y_balance, PAYMENT);
}

/// With no copy of P that hashes to its txid the standing row completes and the
/// failed one stays. The status review, which meets the pair at every pass,
/// writes nothing of the completed row again and counts no completion.
#[tokio::test]
async fn a_completed_row_beside_a_failed_one_is_not_written_again() {
    let c = one_ended().await;
    for table in ["transactions", "proven_tx_reqs"] {
        let wrong = format!("UPDATE {table} SET raw_tx = ? WHERE txid = ?");
        let wrong = sqlx::query(sqlx::AssertSqlSafe(wrong)).bind(r_raw());
        wrong.bind(&c.p).execute(c.s.writer()).await.unwrap();
    }
    prove(&c).await;
    let got = read(&c).await;
    assert_eq!((&*got.x_row, &*got.y_row), ("failed", "completed"));

    let marked = "UPDATE transactions SET updated_at = '2026-01-01T00:00:00+00:00' WHERE txid = ?";
    let marked = sqlx::query(marked).bind(&c.p);
    marked.execute(c.s.writer()).await.unwrap();
    for _ in 0..2 {
        let log = MonitorStorage::review_status(&c.s).await.unwrap().log;
        assert!(!log.contains("statuses to completed"), "{log}");
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT status, updated_at FROM transactions WHERE txid = ? ORDER BY 1")
                .bind(&c.p)
                .fetch_all(c.s.pool())
                .await
                .unwrap();
        let at = "2026-01-01T00:00:00+00:00".to_string();
        assert_eq!(
            rows,
            [("completed".into(), at.clone()), ("failed".into(), at)]
        );
    }

    // With the right bytes back the next pass completes it.
    let right = "UPDATE transactions SET raw_tx = ? WHERE transaction_id = ?";
    let right = sqlx::query(right).bind(p_raw()).bind(c.x_row);
    right.execute(c.s.writer()).await.unwrap();
    MonitorStorage::review_status(&c.s).await.unwrap();
    assert_eq!(read(&c).await.x_row, "completed");
    assert_eq!(coins_of_x(&c).await, (false, Some(c.x_row), true));
}
