//! The request of a payment that still stands is left by the purge, however
//! old: beside another transaction whose stored proof is not checked, or was
//! refused by the headers, the review after the proof is checked ends the
//! payment. Once no row of its transaction stands it is purged at its age.
//! Nothing is written to keep it, so a sync sends nothing for it.

use std::sync::{Arc, Mutex};

use bsv_rs::transaction::{ChainTracker, ChainTrackerError};
use chrono::{DateTime, Utc};

use super::checked_evidence_tests::{checked, z_r_proven_unrecorded};
use super::held_receipt_scope_tests::{output, r_raw, row, seed, Cell, HEIGHT, P_HEIGHT};
use super::reorg_tests::{
    child_spending, insert_proven, single_leaf_bump, txid_of, COINBASE_HEX, COINBASE_TXID,
};
use super::sync::entity_names as entity;
use super::void_lineage_tests::serving;
use super::StorageSqlx;
use crate::managers::WalletStorageManager;
use crate::monitor::tasks::{MonitorTask, PurgeTask, ReviewStatusTask, UnfailTask};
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
/// the payment is over, but where it ended and the unfail pass asks about it,
/// and is there where the payment stands. `all` is every
/// request of the store: that of the coin's source, which holds no proof here,
/// among them.
#[tokio::test]
async fn a_request_is_purged_at_its_age_once_its_payment_is_over() {
    for (over, unfail, left, all) in [
        (Over::Ended, false, false, 1),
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
/// mined and both end; the next purge takes both requests, each past its age.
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
    after(&c, 1, false).await;
    for txid in [&c.p, &r] {
        assert_eq!(request_of(&c, txid).await, None, "{txid}");
    }
}

/// The wallet's own row of the transaction beside the received one, whatever
/// it reads: the request is there while the received row stands, and purged at
/// its age once neither does. A `nosend` row stands until it is aborted.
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
        assert_eq!(request(&c).await.is_some(), own == "nosend", "{own}");
    }
}

/// The purge a host calls for its user leaves the same requests.
#[tokio::test]
async fn a_users_own_purge_leaves_the_request_of_a_standing_payment() {
    let (c, _) = received().await;
    older(&c, 40 * 24).await;
    let params = || PurgeParams {
        max_age_days: 30,
        purge_completed: true,
        purge_failed: true,
    };
    for (reads, there) in [("sending", true), ("failed", false)] {
        sqlx::query("UPDATE transactions SET status = ? WHERE transaction_id = ?")
            .bind(reads)
            .bind(c.y_row)
            .execute(c.s.writer())
            .await
            .unwrap();
        WalletStorageWriter::purge_data(&c.s, &c.y, params())
            .await
            .unwrap();
        assert_eq!(request(&c).await.is_some(), there, "{reads}");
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
