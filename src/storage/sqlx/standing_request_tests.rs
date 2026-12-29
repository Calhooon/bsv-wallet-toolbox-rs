//! The request of a received payment the status review leaves standing beside
//! another transaction whose stored proof is not checked, or was refused by
//! the headers: each review that asks stamps it, so the purge does not take it from under the asking,
//! and the review after the proof is checked ends the payment. A request the
//! review works on no more is purged at its age.

use std::sync::{Arc, Mutex};

use bsv_rs::transaction::{ChainTracker, ChainTrackerError};
use chrono::{DateTime, Utc};

use super::checked_evidence_tests::{checked, z_r_proven_unrecorded};
use super::held_receipt_scope_tests::{r_raw, seed, Cell, HEIGHT, P_HEIGHT};
use super::reorg_tests::single_leaf_bump;
use super::void_lineage_tests::serving;
use crate::monitor::tasks::{MonitorTask, PurgeTask, ReviewStatusTask, UnfailTask};
use crate::storage::traits::WalletStorageProvider;
use crate::storage::MonitorStorage;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Says {
    Silent,
    Refuses,
    Carries,
}

struct Headers(Mutex<Says>);

#[async_trait::async_trait]
impl ChainTracker for Headers {
    async fn is_valid_root_for_height(&self, _: &str, _: u32) -> Result<bool, ChainTrackerError> {
        match *self.0.lock().unwrap() {
            Says::Silent => Err(ChainTrackerError::NetworkError("no answer".into())),
            Says::Refuses => Ok(false),
            Says::Carries => Ok(true),
        }
    }

    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(1000)
    }
}

/// The received payment P alone, its request `invalid` as of now, and the
/// headers, silent. No source knows a proof.
async fn received() -> (Cell, Arc<Headers>) {
    let c = seed("sending").await;
    for alone in [
        "DELETE FROM outputs WHERE transaction_id = ?",
        "UPDATE outputs SET spent_by = NULL WHERE spent_by = ?",
        "DELETE FROM transactions WHERE transaction_id = ?",
    ] {
        let of = sqlx::query(alone).bind(c.x_row);
        of.execute(c.s.writer()).await.unwrap();
    }
    word(&c, "invalid").await;
    let headers = Arc::new(Headers(Mutex::new(Says::Silent)));
    c.s.set_chain_tracker(headers.clone()).await;
    WalletStorageProvider::set_services(&c.s, Arc::new(serving(&r_raw(), None).build()));
    (c, headers)
}

/// The request of P reads `word`, as of now.
async fn word(c: &Cell, word: &str) {
    sqlx::query("UPDATE proven_tx_reqs SET status = ?, updated_at = ? WHERE txid = ?")
        .bind(word)
        .bind(Utc::now())
        .bind(&c.p)
        .execute(c.s.writer())
        .await
        .unwrap();
}

/// Every row the passes read a time of, `hours` older.
async fn older(c: &Cell, hours: i64) {
    for (table, column) in [
        ("transactions", "created_at"),
        ("transactions", "updated_at"),
        ("outputs", "updated_at"),
        ("proven_txs", "updated_at"),
        ("proven_tx_reqs", "created_at"),
        ("proven_tx_reqs", "updated_at"),
        ("monitor_events", "created_at"),
    ] {
        let sql = format!(
            "UPDATE {table} SET {column} = \
             strftime('%Y-%m-%dT%H:%M:%f', {column}, '-{hours} hours') || '+00:00'"
        );
        let shift = sqlx::query(sqlx::AssertSqlSafe(sql));
        shift.execute(c.s.writer()).await.unwrap();
    }
}

/// The review giving no coin back, as the monitor's task.
async fn review(c: &Cell) {
    let task = ReviewStatusTask::new(Arc::new(c.s.clone())).without_give_back();
    let ran = task.run().await.unwrap();
    assert!(ran.errors.is_empty(), "{:?}", ran.errors);
}

/// An hour later: the review, the unfail pass without its re-check where
/// `unfail`, the proof pass, and the purge at its default age.
async fn an_hour(c: &Cell, unfail: bool) {
    older(c, 1).await;
    review(c).await;
    let store = Arc::new(c.s.clone());
    if unfail {
        let services = Arc::new(serving(&r_raw(), None).build());
        let task = UnfailTask::new(store.clone(), services).without_recheck();
        let ran = task.run().await.unwrap();
        assert!(ran.errors.is_empty(), "{:?}", ran.errors);
    }
    c.s.synchronize_transaction_statuses().await.unwrap();
    let ran = PurgeTask::new(store).run().await.unwrap();
    assert!(ran.errors.is_empty(), "{:?}", ran.errors);
}

async fn payment(c: &Cell) -> (String, bool) {
    sqlx::query_as(
        "SELECT t.status, o.spendable FROM transactions t \
         JOIN outputs o ON o.output_id = ?2 WHERE t.transaction_id = ?1",
    )
    .bind(c.y_row)
    .bind(c.y_out)
    .fetch_one(c.s.pool())
    .await
    .unwrap()
}

async fn request(c: &Cell) -> Option<(String, i64, DateTime<Utc>)> {
    sqlx::query_as("SELECT status, attempts, updated_at FROM proven_tx_reqs WHERE txid = ?")
        .bind(&c.p)
        .fetch_optional(c.s.pool())
        .await
        .unwrap()
}

/// Forty days beside a proof whose root the headers do not confirm, a pass an
/// hour, then the headers carry it.
async fn forty_days_then_carried(says: Says) {
    let (c, headers) = received().await;
    let r = z_r_proven_unrecorded(&c, HEIGHT).await;
    c.s.index_inputs_again().await.unwrap();
    *headers.0.lock().unwrap() = says;
    for hour in 1..=40 * 24 {
        an_hour(&c, true).await;
        let stands = ("sending".to_string(), true);
        assert_eq!(payment(&c).await, stands, "{says:?}, hour {hour}");
        let held = request(&c)
            .await
            .map(|(status, attempts, _)| (status, attempts));
        let asked_again = Some(("invalid".to_string(), 0));
        assert_eq!(held, asked_again, "{says:?}, day {}", hour / 24);
    }
    assert!(!checked(&c, &r).await);

    *headers.0.lock().unwrap() = Says::Carries;
    if says == Says::Refuses {
        // The review took the refused proof away; it is brought again.
        let (bump, block) = (single_leaf_bump(HEIGHT, &r), "0".repeat(64));
        c.s.ingest_merkle_proof(&r, &bump, HEIGHT, &block, None)
            .await
            .unwrap();
    }
    review(&c).await;
    assert!(checked(&c, &r).await);
    assert_eq!(payment(&c).await, ("failed".to_string(), false), "{says:?}");
}

#[tokio::test]
async fn a_payment_beside_a_proof_silent_headers_leave_unchecked_ends_after_forty_days() {
    forty_days_then_carried(Says::Silent).await;
}

#[tokio::test]
async fn a_payment_beside_a_proof_the_headers_refuse_ends_once_they_carry_it() {
    forty_days_then_carried(Says::Refuses).await;
}

/// What the store holds of P where the review asks about it no more.
#[derive(Clone, Copy, Debug)]
enum Over {
    /// Ended beside the checked proof.
    Ended,
    /// Completed on its own proof.
    Completed,
    /// Standing, with no other transaction at its coin.
    Alone,
}

/// Forty days where nothing stands beside a proof: P's request is gone, but
/// where the payment ended and the unfail pass asks about it. `all` is every
/// request of the store: that of the coin's source, which holds no proof here,
/// among them.
#[tokio::test]
async fn a_request_the_review_works_on_no_more_is_purged_at_its_age() {
    for (over, unfail, left, all) in [
        (Over::Ended, false, false, 1),
        (Over::Ended, true, true, 2),
        (Over::Completed, true, false, 1),
        (Over::Alone, true, false, 1),
    ] {
        let (c, headers) = received().await;
        *headers.0.lock().unwrap() = Says::Carries;
        let reads = match over {
            Over::Ended => {
                z_r_proven_unrecorded(&c, HEIGHT).await;
                c.s.index_inputs_again().await.unwrap();
                review(&c).await;
                "failed"
            }
            Over::Completed => {
                word(&c, "unmined").await;
                let bump = single_leaf_bump(P_HEIGHT, &c.p);
                let block = "0".repeat(64);
                c.s.ingest_merkle_proof(&c.p, &bump, P_HEIGHT, &block, None)
                    .await
                    .unwrap();
                "completed"
            }
            Over::Alone => "sending",
        };
        assert_eq!(payment(&c).await.0, reads, "{over:?}");
        for hour in 1..=40 * 24 {
            an_hour(&c, unfail).await;
            if hour == 29 * 24 {
                assert!(request(&c).await.is_some(), "{over:?}: purged early");
            }
        }
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM proven_tx_reqs")
            .fetch_one(c.s.pool())
            .await
            .unwrap();
        let kept = request(&c).await.is_some();
        println!("{over:?}, unfail pass {unfail}: kept {kept}, of {count} on day 40");
        assert_eq!((kept, count), (left, all), "{over:?}, unfail pass {unfail}");
    }
}

/// The wallet's own row of the same transaction, ended: its request is the
/// unfail pass's to ask about and to stamp, an hour after the last time. The
/// review leaves the stamp, or that hour would never be over.
#[tokio::test]
async fn a_review_leaves_the_stamp_of_a_request_the_unfail_pass_asks_about() {
    let c = seed("sending").await;
    word(&c, "invalid").await;
    z_r_proven_unrecorded(&c, HEIGHT).await;
    c.s.index_inputs_again().await.unwrap();
    let headers = Headers(Mutex::new(Says::Silent));
    c.s.set_chain_tracker(Arc::new(headers)).await;
    for pass in 0..2 {
        older(&c, 2).await;
        let before = request(&c).await;
        review(&c).await;
        assert_eq!(request(&c).await, before, "pass {pass}");
        assert_eq!(payment(&c).await, ("sending".to_string(), true));
    }
}
