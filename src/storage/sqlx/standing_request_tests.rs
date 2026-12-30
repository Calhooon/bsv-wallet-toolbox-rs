//! The request of a payment that still stands is left by the purge, however
//! old: beside another transaction whose stored proof is not checked, or was
//! refused by the headers, the review after the proof is checked ends the
//! payment. The write that ends it stamps its request, whatever that reads, so
//! the purge counts its age from the end; one the pass for ended payments asks
//! about it leaves, however old (#1097). Nothing is written to keep the request
//! of one that stands, so a sync sends nothing for it.

use std::sync::{Arc, Mutex};

use bsv_rs::transaction::{ChainTracker, ChainTrackerError};
use bsv_rs::wallet::AbortActionArgs;
use chrono::{DateTime, Duration, Utc};

use super::checked_evidence_tests::{checked, z_r_proven_unrecorded};
use super::held_receipt_scope_tests::{
    output, r_raw, row, seed, status_source, Cell, HEIGHT, P_HEIGHT,
};
use super::internalize_action::mark_internalized_tx_failed;
use super::reorg_tests::{
    child_spending, insert_proven, single_leaf_bump, txid_of, COINBASE_HEX, COINBASE_TXID,
};
use super::sync::entity_names as entity;
use super::void_lineage_tests::serving;
use super::StorageSqlx;
use crate::managers::WalletStorageManager;
use crate::monitor::tasks::{MonitorTask, PurgeTask, ReviewStatusTask, TaskType, UnfailTask};
use crate::monitor::{Monitor, MonitorOptions};
use crate::storage::traits::{
    PurgeParams, RequestSyncChunkArgs, SyncOffset, WalletStorageProvider, WalletStorageSync,
    WalletStorageWriter,
};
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
        ("output_baskets", "updated_at"),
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

/// An hour later: every pass.
async fn an_hour(c: &Cell, unfail: bool) {
    after(c, 1, unfail).await;
}

/// `hours` later: the review, the unfail pass without its re-check where
/// `unfail`, the proof pass, and the purge at its default age.
async fn after(c: &Cell, hours: i64, unfail: bool) {
    older(c, hours).await;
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
    request_of(c, &c.p).await
}

async fn request_of(c: &Cell, txid: &str) -> Option<(String, i64, DateTime<Utc>)> {
    sqlx::query_as("SELECT status, attempts, updated_at FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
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

/// What the store holds of P where no proof is left to ask about.
#[derive(Clone, Copy, Debug)]
enum Over {
    /// Ended beside the checked proof.
    Ended,
    /// Completed on its own proof.
    Completed,
    /// Standing, with no other transaction at its coin.
    Alone,
}

/// Forty days where nothing stands beside a proof: P's request is gone where
/// the payment completed, and is there where it stands and where it ended, the
/// unfail pass run or not: that pass asks about it. `all` is every
/// request of the store: that of the coin's source, which holds no proof here,
/// among them.
#[tokio::test]
async fn a_request_is_purged_at_its_age_once_its_payment_is_over() {
    for (over, unfail, left, all) in [
        (Over::Ended, false, true, 2),
        (Over::Ended, true, true, 2),
        (Over::Completed, true, false, 1),
        (Over::Alone, true, true, 2),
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

/// The review writes nothing on the request of a payment it leaves standing,
/// the wallet's own row of the same transaction beside it or not. (Where that
/// row has ended the unfail pass asks an hour after the last write.)
#[tokio::test]
async fn a_review_writes_nothing_on_the_request_of_a_standing_payment() {
    for alone in [true, false] {
        let c = if alone {
            received().await.0
        } else {
            let c = seed("sending").await;
            word(&c, "invalid").await;
            let headers = Headers(Mutex::new(Says::Silent));
            c.s.set_chain_tracker(Arc::new(headers)).await;
            // The first pass ends the wallet's own row.
            review(&c).await;
            c
        };
        z_r_proven_unrecorded(&c, HEIGHT).await;
        c.s.index_inputs_again().await.unwrap();
        for pass in 0..2 {
            older(&c, 2).await;
            let before = request(&c).await;
            review(&c).await;
            assert_eq!(request(&c).await, before, "alone {alone}, pass {pass}");
            assert_eq!(payment(&c).await, ("sending".to_string(), true));
        }
    }
}

/// Another spend of the coin P spends, neither P nor R.
fn s_raw() -> Vec<u8> {
    let mut raw = child_spending(COINBASE_TXID);
    let value_at = 4 + 1 + 36 + 1 + 4 + 1;
    raw[value_at..value_at + 8].copy_from_slice(&778u64.to_le_bytes());
    raw
}

/// S spends the coin and is mined, its proof not checked yet.
async fn s_is_mined(c: &Cell) {
    let (coinbase, s) = (hex::decode(COINBASE_HEX).unwrap(), txid_of(&s_raw()));
    let basket: i64 = sqlx::query_scalar("SELECT basket_id FROM outputs WHERE output_id = ?")
        .bind(c.y_out)
        .fetch_one(c.s.pool())
        .await
        .unwrap();
    let maker = row(&c.s, &c.x, COINBASE_TXID, "completed", &coinbase, false).await;
    let spender = row(&c.s, &c.x, &s, "unproven", &s_raw(), true).await;
    let coin = (false, Some(spender));
    output(
        &c.s,
        &c.x,
        basket,
        maker,
        COINBASE_TXID,
        0,
        5000,
        "change",
        coin,
    )
    .await;
    let bump = single_leaf_bump(HEIGHT, &s);
    insert_proven(&c.s, &s, HEIGHT, &"0".repeat(64), &s_raw(), &bump).await;
    c.s.index_inputs_again().await.unwrap();
}

/// How many rows of `txid` read `status`.
async fn rows_reading(c: &Cell, txid: &str, status: &str) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE txid = ? AND status = ?")
        .bind(txid)
        .bind(status)
        .fetch_one(c.s.pool())
        .await
        .unwrap()
}

/// Two received payments of one coin, neither proven, both requests `invalid`:
/// eighty days on both stand and both requests are there. A third spend is
/// mined and both end: each request is there past its age, for the pass for
/// ended payments.
#[tokio::test]
async fn two_standing_payments_of_one_coin_keep_their_requests_until_they_end() {
    let (c, headers) = received().await;
    let r = txid_of(&r_raw());
    row(&c.s, &c.y, &r, "sending", &r_raw(), false).await;
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, created_at, updated_at) \
         VALUES (?1, 'invalid', 0, '{}', 0, '{}', ?2, ?3, ?3)",
    )
    .bind(&r)
    .bind(r_raw())
    .bind(Utc::now())
    .execute(c.s.writer())
    .await
    .unwrap();
    c.s.index_inputs_again().await.unwrap();
    for quarter in 1..=80 * 4 {
        after(&c, 6, false).await;
        for txid in [&c.p, &r] {
            let there = request_of(&c, txid).await.is_some();
            assert!(there, "{txid}: gone on day {}", quarter / 4);
            assert_eq!(rows_reading(&c, txid, "sending").await, 1);
        }
    }

    s_is_mined(&c).await;
    *headers.0.lock().unwrap() = Says::Carries;
    review(&c).await;
    for txid in [&c.p, &r] {
        assert_eq!(rows_reading(&c, txid, "failed").await, 1);
        assert!(request_of(&c, txid).await.is_some(), "{txid}");
    }
    for hours in [1, 29 * 24, 24, 400 * 24] {
        after(&c, hours, false).await;
        for txid in [&c.p, &r] {
            let kept = request_of(&c, txid).await.is_some();
            assert!(kept, "{txid}, {hours} hours on");
        }
    }
}

/// One pass of a whole monitor, `hours` later: every task in its order, but
/// the pass for ended payments where `unfail` is not.
async fn a_monitors_pass(c: &Cell, hours: i64, unfail: bool) {
    older(c, hours).await;
    let mut options = MonitorOptions::default();
    options.tasks.unfail.enabled = unfail;
    let services = Arc::new(serving(&r_raw(), None).build());
    let monitor = Monitor::with_options(Arc::new(c.s.clone()), services, options);
    let ran = monitor.run_once().await.unwrap();
    for task in [TaskType::ReviewStatus, TaskType::Purge] {
        assert!(ran[&task].errors.is_empty(), "{:?}", ran[&task].errors);
    }
    assert_eq!(ran.contains_key(&TaskType::UnFail), unfail);
}

/// A received payment stands 31 days beside another's proof nobody checked,
/// and the pass in which it is checked ends it: the request is there after
/// that same pass, the next pass for ended payments asks about it, and with
/// nobody asking it is there past its age, not asked about yet.
#[tokio::test]
async fn a_payment_that_ends_after_a_month_is_asked_about_before_its_request_is_purged() {
    for asks in [true, false] {
        let (c, headers) = received().await;
        z_r_proven_unrecorded(&c, HEIGHT).await;
        c.s.index_inputs_again().await.unwrap();
        for _ in 0..31 {
            a_monitors_pass(&c, 24, asks).await;
            assert_eq!(payment(&c).await, ("sending".to_string(), true));
        }
        let stood = request(&c).await.unwrap().2;
        assert!(stood < Utc::now() - Duration::days(30), "{stood}");

        *headers.0.lock().unwrap() = Says::Carries;
        a_monitors_pass(&c, 0, asks).await;
        assert_eq!(payment(&c).await, ("failed".to_string(), false));
        let ended = request(&c).await.expect("gone in the pass that ended it");
        assert_eq!((ended.0.as_str(), ended.1), ("invalid", 0));

        if asks {
            a_monitors_pass(&c, 2, true).await;
            let asked = request(&c).await.expect("gone before it was asked about");
            assert_eq!((asked.0.as_str(), asked.1), ("invalid", 1), "asked once");
            continue;
        }
        a_monitors_pass(&c, 29 * 24, false).await;
        assert_eq!(request(&c).await.unwrap().1, 0, "29 days from the end");
        a_monitors_pass(&c, 2 * 24, false).await;
        assert_eq!(request(&c).await.unwrap().1, 0, "31 days from the end");
    }
}

/// The writes that end a payment.
#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    /// The review, on the request's word beside a checked proof.
    Review,
    /// A broadcaster's fatal word.
    FatalWord,
    /// The abort of an action never sent.
    AbortPending,
    /// The abort of an action offered and taken by nobody.
    AbortBroadcast,
    /// The end of the payment it is built on.
    BuiltOn,
    /// The retire of a chain, whose root it is.
    Chain,
    /// The receive door's refusal.
    ReceiveDoor,
    /// The host's retire.
    Retire,
    /// The offers of a received payment nobody took are over.
    Hold,
}

/// The wallet's own action P alone, `status`.
async fn own(status: &str) -> Cell {
    let c = seed("sending").await;
    for alone in [
        "DELETE FROM outputs WHERE transaction_id = ?",
        "DELETE FROM transactions WHERE transaction_id = ?",
    ] {
        let of = sqlx::query(alone).bind(c.y_row);
        of.execute(c.s.writer()).await.unwrap();
    }
    let reads = sqlx::query("UPDATE transactions SET status = ? WHERE transaction_id = ?");
    let reads = reads.bind(status).bind(c.x_row);
    reads.execute(c.s.writer()).await.unwrap();
    c
}

/// A request of `txid` reading `word`, as of now.
async fn request_reading(c: &Cell, txid: &str, raw: &[u8], word: &str) {
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, created_at, updated_at) \
         VALUES (?1, ?2, 0, '{}', 0, '{}', ?3, ?4, ?4)",
    )
    .bind(txid)
    .bind(word)
    .bind(raw)
    .bind(Utc::now())
    .execute(c.s.writer())
    .await
    .unwrap();
}

/// Every end, by each word the request of the payment may read ahead of it:
/// after the end the request's time is the end's.
#[tokio::test]
async fn every_end_of_a_payment_stamps_its_request() {
    let table: [(End, &[&str]); 9] = [
        (End::Review, &["invalid"]),
        (
            End::FatalWord,
            &["unsent", "invalid", "doubleSpend", "failed"],
        ),
        (
            End::AbortPending,
            &["nosend", "invalid", "doubleSpend", "failed"],
        ),
        (End::AbortBroadcast, &["unsent", "invalid", "doubleSpend"]),
        (End::BuiltOn, &["unsent", "invalid", "doubleSpend"]),
        (End::Chain, &["unsent", "invalid", "doubleSpend"]),
        (End::ReceiveDoor, &["unsent", "invalid", "doubleSpend"]),
        (End::Retire, &["unsent", "invalid", "doubleSpend"]),
        (End::Hold, &["unsent"]),
    ];
    let mut wrong = Vec::new();
    for (end, words) in table {
        for reads in words {
            let c = match end {
                End::Review | End::ReceiveDoor | End::Hold => received().await.0,
                End::AbortPending => own("nosend").await,
                _ => own("sending").await,
            };
            word(&c, reads).await;
            let mut ending = c.p.clone();
            if end == End::BuiltOn {
                let raw = child_spending(&c.p);
                ending = txid_of(&raw);
                row(&c.s, &c.x, &ending, "sending", &raw, true).await;
                word(&c, "unsent").await;
                request_reading(&c, &ending, &raw, reads).await;
            }
            if end == End::Review {
                z_r_proven_unrecorded(&c, HEIGHT).await;
                let headers = Headers(Mutex::new(Says::Carries));
                c.s.set_chain_tracker(Arc::new(headers)).await;
            }
            if end == End::Hold {
                sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
                    .bind(r#"{"offers":{"posts":9,"lastAt":"2026-01-01T00:00:00Z","triedAt":"2026-01-01T00:00:00Z"}}"#)
                    .bind(&c.p)
                    .execute(c.s.writer())
                    .await
                    .unwrap();
            }
            c.s.index_inputs_again().await.unwrap();
            older(&c, 40 * 24).await;

            let services = status_source();
            WalletStorageProvider::set_services(&c.s, services.clone());
            let from = Utc::now();
            match end {
                End::Review => review(&c).await,
                End::FatalWord | End::BuiltOn => {
                    let ended = c.s.mark_transaction_rejected(&c.p, false).await;
                    assert!(ended.unwrap(), "{end:?}, {reads}");
                }
                End::AbortPending | End::AbortBroadcast => {
                    let reference = c.p.clone();
                    let args = AbortActionArgs { reference };
                    c.s.abort_action(&c.x, args).await.unwrap();
                }
                End::Chain => {
                    let services = services.as_ref();
                    let ran = c.s.retire_poisoned_chain(services, &c.p, "invalid", true);
                    assert!(ran.await.unwrap().executed, "{reads}");
                }
                End::ReceiveDoor => mark_internalized_tx_failed(&c.s, &c.p).await.unwrap(),
                End::Retire => {
                    let ran =
                        c.s.retire_undeliverable_txid(services.as_ref(), &c.p, "invalid");
                    ran.await.unwrap();
                }
                End::Hold => {
                    let least = std::time::Duration::ZERO;
                    c.s.send_waiting_transactions(least).await.unwrap();
                }
            }
            assert_eq!(
                rows_reading(&c, &ending, "failed").await,
                1,
                "{end:?}, {reads}"
            );
            let (status, _, at) = request_of(&c, &ending).await.unwrap();
            let over = ["invalid", "doubleSpend", "failed"].contains(&status.as_str());
            assert!(over, "{end:?}, {reads}: {status}");
            if at < from {
                wrong.push(format!("{end:?} where the request reads {reads}: {at}"));
            }
        }
    }
    assert!(wrong.is_empty(), "the old time kept:\n{}", wrong.join("\n"));
}

/// One row of two ends and the other stands: its request is left as it is,
/// and stamped in the write that ends the other.
#[tokio::test]
async fn a_request_is_stamped_by_the_end_of_the_last_row_that_stood() {
    let c = seed("sending").await;
    word(&c, "doubleSpend").await;
    older(&c, 40 * 24).await;
    let before = request(&c).await;
    assert!(c.s.mark_transaction_rejected(&c.p, false).await.unwrap());
    assert_eq!(rows_reading(&c, &c.p, "failed").await, 1);
    assert_eq!(request(&c).await, before);

    let from = Utc::now();
    mark_internalized_tx_failed(&c.s, &c.p).await.unwrap();
    assert_eq!(rows_reading(&c, &c.p, "failed").await, 2);
    assert!(request(&c).await.unwrap().2 >= from);
}

/// The wallet's own row of the transaction beside the received one, whatever
/// it reads: the request is there while the received row stands, and past its
/// age once that has ended, which the pass for ended payments asks about.
#[tokio::test]
async fn a_request_is_kept_for_the_received_row_whatever_the_wallets_own_row_reads() {
    for own in ["sending", "nosend", "failed"] {
        let c = seed("sending").await;
        sqlx::query("UPDATE transactions SET status = ? WHERE transaction_id = ?")
            .bind(own)
            .bind(c.x_row)
            .execute(c.s.writer())
            .await
            .unwrap();
        word(&c, "invalid").await;
        z_r_proven_unrecorded(&c, HEIGHT).await;
        c.s.index_inputs_again().await.unwrap();
        let headers = Arc::new(Headers(Mutex::new(Says::Silent)));
        c.s.set_chain_tracker(headers.clone()).await;
        WalletStorageProvider::set_services(&c.s, Arc::new(serving(&r_raw(), None).build()));
        for quarter in 1..=40 * 4 {
            after(&c, 6, false).await;
            let there = request(&c).await.map(|(status, ..)| status);
            let day = quarter / 4;
            assert_eq!(there.as_deref(), Some("invalid"), "{own}, day {day}");
            assert_eq!(payment(&c).await, ("sending".to_string(), true), "{own}");
        }

        *headers.0.lock().unwrap() = Says::Carries;
        review(&c).await;
        assert_eq!(payment(&c).await, ("failed".to_string(), false), "{own}");
        for _ in 0..31 * 4 {
            after(&c, 6, false).await;
        }
        assert!(request(&c).await.is_some(), "{own}");
    }
}

/// The purge a host calls for its user leaves the same requests: of a payment
/// that stands, of one that failed, and of a completed one while no proof row
/// holds its bytes.
#[tokio::test]
async fn a_users_own_purge_leaves_the_request_of_a_standing_payment() {
    let (c, _) = received().await;
    older(&c, 40 * 24).await;
    let params = || PurgeParams {
        max_age_days: 30,
        purge_completed: true,
        purge_failed: true,
    };
    for (reads, proven, there) in [
        ("sending", false, true),
        ("failed", false, true),
        ("completed", false, true),
        ("completed", true, false),
    ] {
        if proven {
            let raw = super::held_receipt_scope_tests::p_raw();
            let bump = single_leaf_bump(P_HEIGHT, &c.p);
            insert_proven(&c.s, &c.p, P_HEIGHT, &"0".repeat(64), &raw, &bump).await;
        }
        sqlx::query("UPDATE transactions SET status = ? WHERE transaction_id = ?")
            .bind(reads)
            .bind(c.y_row)
            .execute(c.s.writer())
            .await
            .unwrap();
        WalletStorageWriter::purge_data(&c.s, &c.y, params())
            .await
            .unwrap();
        assert_eq!(request(&c).await.is_some(), there, "{reads}, {proven}");
    }
}

/// The rows each of 24 syncs sends a backup store that asks for what changed
/// since the last, a review an hour ahead of each.
async fn rows_sent(standing: bool) -> Vec<usize> {
    let (c, _) = received().await;
    z_r_proven_unrecorded(&c, HEIGHT).await;
    if !standing {
        for of_the_payment in [
            "DELETE FROM outputs WHERE transaction_id = ?1",
            "DELETE FROM proven_tx_reqs WHERE txid = \
             (SELECT txid FROM transactions WHERE transaction_id = ?1)",
            "DELETE FROM transactions WHERE transaction_id = ?1",
        ] {
            let gone = sqlx::query(of_the_payment).bind(c.y_row);
            gone.execute(c.s.writer()).await.unwrap();
        }
    }
    c.s.index_inputs_again().await.unwrap();
    let backup = Arc::new(StorageSqlx::in_memory().await.unwrap());
    backup.migrate("backup", &"9".repeat(64)).await.unwrap();
    backup.make_available().await.unwrap();
    let key = c.y.identity_key.clone();
    let active: Arc<dyn MonitorStorage> = Arc::new(c.s.clone());
    let manager = WalletStorageManager::new(key.clone(), Some(active), None);
    let mut since = Utc::now();
    let first = manager.sync_to_writer(&key, backup.clone()).await.unwrap();
    assert!(first.inserts > 0);

    let mut sent = Vec::new();
    for _ in 0..24 {
        older(&c, 1).await;
        since -= chrono::Duration::hours(1);
        review(&c).await;
        let offset = |name: &str| SyncOffset {
            name: name.to_string(),
            offset: 0,
        };
        let args = RequestSyncChunkArgs {
            from_storage_identity_key: c.s.storage_identity_key().to_string(),
            to_storage_identity_key: "9".repeat(64),
            identity_key: key.clone(),
            since: Some(since),
            max_rough_size: 10_000_000,
            max_items: 1000,
            offsets: [
                entity::PROVEN_TX,
                entity::OUTPUT_BASKET,
                entity::TRANSACTION,
                entity::OUTPUT,
                entity::PROVEN_TX_REQ,
            ]
            .map(offset)
            .to_vec(),
        };
        since = Utc::now();
        let chunk = c.s.get_sync_chunk(args.clone()).await.unwrap();
        let rows = serde_json::to_value(&chunk).unwrap();
        let lists = rows.as_object().unwrap().values();
        sent.push(lists.filter_map(|l| l.as_array()).map(Vec::len).sum());
        backup.process_sync_chunk(args, chunk).await.unwrap();
    }
    let kept: Option<String> =
        sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(&c.p)
            .fetch_optional(backup.pool())
            .await
            .unwrap();
    assert_eq!(kept.as_deref(), standing.then_some("invalid"));
    sent
}

/// A payment that stands and did not change is sent by no sync.
#[tokio::test]
async fn a_sync_sends_nothing_for_a_standing_payment_that_did_not_change() {
    let (without, with) = (rows_sent(false).await, rows_sent(true).await);
    println!("rows each sync sent: none standing {without:?}, one standing {with:?}");
    assert_eq!(with, without);
    assert_eq!(with, vec![0; 24]);
}
