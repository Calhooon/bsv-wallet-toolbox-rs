//! The unfail task without its re-check of locked inputs (#1085): it raises a
//! failed payment the network holds, opens a recovered payment's withheld
//! outputs and asks for the bytes of a payment that cannot be read, as the
//! whole pass does, and neither asks about an input a failed payment holds
//! nor changes it. And what `purge` leaves of what those need: every request of
//! a failed payment the pass asks about, however many wait and however old
//! (#1097), and what it still deletes at its age.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_wallet_toolbox_rs::monitor::tasks::{PurgeTask, UnfailTask};
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{GetRawTxResult, GetStatusForTxidsResult, TxStatusDetail};
use bsv_wallet_toolbox_rs::storage::PurgeParams;
use bsv_wallet_toolbox_rs::{
    AuthId, Monitor, MonitorOptions, MonitorStorage, MonitorTask, StorageSqlx, TaskConfig,
    WalletStorageProvider, WalletStorageWriter,
};
use standing::*;

/// Who runs the pass.
#[derive(Debug, Clone, Copy)]
enum By {
    Store,
    Task,
    RunOnce,
    Started,
}

struct Seeded {
    store: StorageSqlx,
    /// The coin a failed payment holds, due for its re-check; that payment.
    locked: String,
    holder: String,
    /// A failed payment.
    failed: String,
    /// A payment that stands, its stored bytes unreadable; the bytes.
    unread: String,
    bytes: Vec<u8>,
}

async fn fail(store: &StorageSqlx, txid: &str) {
    for statement in [
        "UPDATE transactions SET status = 'failed' WHERE txid = ?",
        "UPDATE outputs SET spendable = 0 WHERE txid = ?",
        "UPDATE proven_tx_reqs SET status = 'invalid', attempts = 0, \
         updated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now', '-2 hours')||'+00:00' WHERE txid = ?",
    ] {
        sql(store, statement, txid).await;
    }
}

async fn seeded() -> Seeded {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let mut paid = Vec::new();
    let mut coins = Vec::new();
    for n in 0..3 {
        coins.push(fund(&root, &w, &to_base64(format!("suffix-{n}").as_bytes())).await);
        let txid = pay(&w, 1000).await;
        // Its change funds no later payment.
        sql(
            &store,
            "UPDATE outputs SET spendable = 0 WHERE txid = ?",
            &txid,
        )
        .await;
        paid.push(txid);
    }
    let [holder, failed, unread]: [String; 3] = paid.try_into().unwrap();
    seen(&store, &unread).await;
    let bytes: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
        .bind(&unread)
        .fetch_one(store.pool())
        .await
        .unwrap();
    for statement in [
        "UPDATE transactions SET raw_tx = x'010203' WHERE txid = ?",
        "UPDATE proven_tx_reqs SET raw_tx = x'010203' WHERE txid = ?",
    ] {
        sql(&store, statement, &unread).await;
    }
    index_again(&store).await;
    fail(&store, &failed).await;
    // The holder ended some time ago: its input alone is adopted, due now.
    fail(&store, &holder).await;
    store.adopt_locked_inputs().await.unwrap();
    sql(
        &store,
        "DELETE FROM locked_input_checks WHERE output_id IN \
         (SELECT o.output_id FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by \
          WHERE t.txid = ?)",
        &failed,
    )
    .await;
    Seeded {
        store,
        locked: coins[0].clone(),
        holder,
        failed,
        unread,
        bytes,
    }
}

/// Services that read every coin unspent, hold no proof, answer `bytes` for a
/// transaction, and know the transaction `known` alone.
fn services(known: Option<&str>, bytes: Option<Vec<u8>>) -> Arc<MockWalletServices> {
    let results = known.map(|txid| TxStatusDetail::new(txid, "known", Some(0)));
    Arc::new(
        MockWalletServices::builder()
            .is_utxo_response(MockResponse::Success(true))
            .get_merkle_path_response(MockResponse::Error(
                MockErrorKind::ServiceError,
                "no proof".into(),
            ))
            .get_raw_tx_response(MockResponse::Success(GetRawTxResult {
                name: "explorers".into(),
                txid: String::new(),
                raw_tx: bytes,
                error: None,
                could_not_look: false,
            }))
            .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                heard: Vec::new(),
                name: "status".into(),
                status: "success".into(),
                error: None,
                results: results.into_iter().collect(),
            }))
            .build(),
    )
}

/// Every task off but `unfail`.
fn unfail_alone() -> MonitorOptions {
    let mut options = MonitorOptions::default();
    let t = &mut options.tasks;
    for task in [
        &mut t.arcade_events,
        &mut t.check_for_proofs,
        &mut t.send_waiting,
        &mut t.fail_abandoned,
        &mut t.clock,
        &mut t.new_header,
        &mut t.reorg,
        &mut t.check_no_sends,
        &mut t.review_status,
        &mut t.review_proven_txs,
        &mut t.purge,
        &mut t.compact_beef,
        &mut t.monitor_call_history,
        &mut t.sync_when_idle,
    ] {
        *task = TaskConfig::disabled();
    }
    t.unfail.start_immediately = true;
    options
}

/// One pass by `by`, whole or without the re-check.
async fn run(store: &StorageSqlx, services: &Arc<MockWalletServices>, by: By, whole: bool) {
    store.set_services(services.clone());
    let shared = Arc::new(store.clone());
    let monitor = || {
        let monitor = Monitor::with_options(shared.clone(), services.clone(), unfail_alone());
        if whole {
            monitor
        } else {
            monitor.unfail_without_recheck()
        }
    };
    match by {
        By::Store if whole => MonitorStorage::un_fail(store).await.unwrap(),
        By::Store => store.un_fail_without_recheck().await.unwrap(),
        By::Task => {
            let task = UnfailTask::new(shared, services.clone());
            let task = if whole { task } else { task.without_recheck() };
            let ran = task.run().await.unwrap();
            assert!(ran.errors.is_empty(), "{:?}", ran.errors);
        }
        By::RunOnce => {
            for ran in monitor().run_once().await.unwrap().values() {
                assert!(ran.errors.is_empty(), "{:?}", ran.errors);
            }
        }
        By::Started => {
            let monitor = monitor();
            monitor.start().await.unwrap();
            for _ in 0..600 {
                if monitor
                    .health()
                    .await
                    .tasks
                    .values()
                    .any(|t| t.last_run.is_some())
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let health = monitor.health().await;
            monitor.stop().await.unwrap();
            assert!(health.all_tasks_healthy() && health.tasks.len() == 1);
        }
    }
}

/// The source transactions of the coins a provider was asked about.
fn asked(services: &MockWalletServices) -> Vec<String> {
    for method in [
        "is_utxo_with_spender",
        "get_utxo_status",
        "get_utxo_leads",
        "get_script_hash_history",
    ] {
        assert_eq!(services.call_count(method), 0, "{method}");
    }
    let calls = services.call_history();
    let coins = calls.iter().filter(|c| c.method == "is_utxo");
    coins.map(|c| c.args[0].clone()).collect()
}

/// The re-check's row of the coin `source`.0.
async fn due_row(store: &StorageSqlx, source: &str) -> Option<(i64, Option<String>, String)> {
    sqlx::query_as(
        "SELECT c.attempts, c.last_verdict, CAST(c.next_check_at AS TEXT) \
         FROM locked_input_checks c JOIN outputs o ON o.output_id = c.output_id \
         WHERE o.txid = ? AND o.vout = 0",
    )
    .bind(source)
    .fetch_optional(store.pool())
    .await
    .unwrap()
}

/// `txid`'s outputs that are open, and all of them.
async fn open_outputs(store: &StorageSqlx, txid: &str) -> (i64, i64) {
    sqlx::query_as("SELECT COALESCE(SUM(spendable), 0), COUNT(*) FROM outputs WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

/// Everything but the re-check runs, whoever runs the pass; with nothing
/// said, the locked input is asked about and given back.
async fn both_passes(by: By) {
    for whole in [false, true] {
        let s = seeded().await;
        let due = due_row(&s.store, &s.locked).await;
        assert!(due.is_some(), "due");
        let held = (false, Some(s.holder.clone()));
        assert_eq!(coin(&s.store, &s.locked).await, held);
        let all = open_outputs(&s.store, &s.failed).await;
        assert!(all.0 == 0 && all.1 > 0, "{all:?}");

        let services = services(Some(&s.failed), Some(s.bytes.clone()));
        run(&s.store, &services, by, whole).await;

        let said = format!("{by:?}, whole {whole}");
        // A failed payment a source holds is raised.
        assert_eq!(word(&s.store, &s.failed).await, "unproven", "{said}");
        assert_eq!(
            request(&s.store, &s.failed).await.as_deref(),
            Some("unmined")
        );
        // Its withheld outputs are asked about and open.
        assert_eq!(
            open_outputs(&s.store, &s.failed).await,
            (all.1, all.1),
            "{said}"
        );
        // The unreadable payment's bytes are asked for, once, and kept.
        assert_eq!(services.call_count("get_raw_tx"), 1, "{said}");
        let kept: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
            .bind(&s.unread)
            .fetch_one(s.store.pool())
            .await
            .unwrap();
        assert_eq!(kept, s.bytes, "{said}");
        // The locked input.
        let mut coins = asked(&services);
        coins.retain(|source| *source != s.failed);
        if whole {
            assert_eq!(coins, std::slice::from_ref(&s.locked), "{said}");
            assert_eq!(coin(&s.store, &s.locked).await, (true, None), "{said}");
        } else {
            assert_eq!(coins, [""; 0], "{said}: asked about");
            assert_eq!(coin(&s.store, &s.locked).await, held, "{said}");
            assert_eq!(due_row(&s.store, &s.locked).await, due, "{said}");
        }
        assert_eq!(word(&s.store, &s.holder).await, "failed", "{said}");
    }
}

#[tokio::test]
async fn the_stores_pass_without_the_recheck_leaves_a_locked_input() {
    both_passes(By::Store).await;
}

#[tokio::test]
async fn the_task_without_the_recheck_leaves_a_locked_input() {
    both_passes(By::Task).await;
}

#[tokio::test]
async fn a_monitors_one_run_without_the_recheck_leaves_a_locked_input() {
    both_passes(By::RunOnce).await;
}

#[tokio::test]
async fn a_started_monitor_without_the_recheck_leaves_a_locked_input() {
    both_passes(By::Started).await;
}

/// `txid`'s request, as it was `days` ago.
async fn aged(store: &StorageSqlx, txid: &str, days: u32) {
    let at = chrono::Utc::now() - chrono::Duration::days(i64::from(days));
    sqlx::query("UPDATE proven_tx_reqs SET updated_at = ? WHERE txid = ?")
        .bind(at)
        .bind(txid)
        .execute(store.writer())
        .await
        .unwrap();
}

/// The purge task as the monitor runs it.
async fn purge(store: &StorageSqlx) {
    let ran = PurgeTask::new(Arc::new(store.clone())).run().await.unwrap();
    assert!(ran.errors.is_empty(), "{:?}", ran.errors);
}

/// The purge leaves the request of a failed payment past its thirty days,
/// whether a pass has asked about it or not, so the payment is raised once a
/// source holds it.
#[tokio::test]
async fn a_pass_keeps_from_the_purge_the_request_it_asks_about() {
    for passes in [false, true] {
        let s = seeded().await;
        aged(&s.store, &s.failed, 40).await;
        if passes {
            run(&s.store, &services(None, None), By::Task, false).await;
        }
        purge(&s.store).await;
        let left = request(&s.store, &s.failed).await;
        assert_eq!(left.as_deref(), Some("invalid"), "asked about: {passes}");
        // The slowest it is asked about is once a day.
        aged(&s.store, &s.failed, 2).await;
        purge(&s.store).await;
        let source = services(Some(&s.failed), Some(s.bytes.clone()));
        run(&s.store, &source, By::Task, false).await;
        assert_eq!(word(&s.store, &s.failed).await, "unproven");
    }
}

/// Withheld outputs and an unreadable payment, a year old and more, outlast
/// the purge: a later pass asks for the bytes and opens the outputs.
#[tokio::test]
async fn the_purge_leaves_withheld_outputs_and_unreadable_payments_to_the_pass() {
    let s = seeded().await;
    // The unread bytes could spend them, so the outputs stay withheld.
    run(&s.store, &services(Some(&s.failed), None), By::Task, false).await;
    assert_eq!(word(&s.store, &s.failed).await, "unproven");
    let (open, all) = open_outputs(&s.store, &s.failed).await;
    assert_eq!(open, 0, "of {all}");

    pass(&s.store, 60 * 24 * 400).await;
    let older = "UPDATE monitor_events SET created_at = datetime('now', ?)";
    sql(&s.store, older, "-400 days").await;
    purge(&s.store).await;

    let source = services(None, Some(s.bytes.clone()));
    run(&s.store, &source, By::Task, false).await;
    assert_eq!(source.call_count("get_raw_tx"), 1);
    assert_eq!(open_outputs(&s.store, &s.failed).await, (all, all));
}

/// Over twenty failed payments, all past the purge's age.
struct Many {
    store: StorageSqlx,
    /// The wallet's own payment among them, its request the youngest: the
    /// last the passes ask about.
    last: String,
}

/// `count` failed payments whose requests are 40 days old and more, a minute
/// apart: every third reads `doubleSpend`, the others `invalid`. The last is
/// a payment the wallet made, with its bytes and its change.
async fn many(count: i64) -> Many {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    fund(&root, &w, PREFIX).await;
    let last = pay(&w, 1000).await;
    fail(&store, &last).await;
    aged(&store, &last, 40).await;
    sqlx::query(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?) \
         INSERT INTO transactions (user_id, status, reference, is_outgoing, description, txid) \
         SELECT (SELECT MIN(user_id) FROM transactions), 'failed', 'many-' || i, 1, \
                'a failed payment', printf('%064x', i) FROM n",
    )
    .bind(count - 1)
    .execute(store.writer())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO proven_tx_reqs (status, txid, raw_tx, updated_at) \
         SELECT iif(transaction_id % 3 = 0, 'doubleSpend', 'invalid'), txid, x'00', \
                strftime('%Y-%m-%dT%H:%M:%f', 'now', '-40 days', '-' || transaction_id || ' minutes') \
                || '+00:00' \
         FROM transactions WHERE reference LIKE 'many-%'",
    )
    .execute(store.writer())
    .await
    .unwrap();
    assert_eq!(requests(&store).await, count);
    Many { store, last }
}

/// The requests of failed payments the store holds.
async fn requests(store: &StorageSqlx) -> i64 {
    sqlx::query_scalar(
        "SELECT COUNT(*) FROM proven_tx_reqs WHERE status IN ('invalid', 'doubleSpend')",
    )
    .fetch_one(store.pool())
    .await
    .unwrap()
}

/// One pass over 45 failed payments no source knows asks about twenty, and
/// the purge after it deletes the request of none.
#[tokio::test]
async fn the_purge_after_one_pass_leaves_the_requests_it_did_not_reach() {
    let m = many(45).await;
    let source = services(None, None);
    run(&m.store, &source, By::Store, false).await;
    assert_eq!(source.call_count("get_status_for_txids"), 20);
    purge(&m.store).await;
    let deleted = 45 - requests(&m.store).await;
    assert_eq!(deleted, 0, "requests of failed payments deleted, of 45");
    assert!(request(&m.store, &m.last).await.is_some());
}

/// The unfail pass, without its re-check, where `unfail`, and the purge at its
/// thirty days, by `by`.
async fn unfail_and_purge(
    store: &StorageSqlx,
    services: &Arc<MockWalletServices>,
    by: By,
    unfail: bool,
) {
    store.set_services(services.clone());
    let mut options = unfail_alone();
    options.tasks.unfail.enabled = unfail;
    options.tasks.purge = MonitorOptions::default().tasks.purge;
    options.tasks.purge.start_immediately = true;
    let monitor = Monitor::with_options(Arc::new(store.clone()), services.clone(), options)
        .unfail_without_recheck();
    let tasks = 1 + usize::from(unfail);
    match by {
        By::Store | By::Task => {
            if unfail {
                run(store, services, by, false).await;
            }
            purge(store).await;
        }
        By::RunOnce => {
            let ran = monitor.run_once().await.unwrap();
            assert_eq!(ran.len(), tasks);
            for ran in ran.values() {
                assert!(ran.errors.is_empty(), "{:?}", ran.errors);
            }
        }
        By::Started => {
            monitor.start().await.unwrap();
            for _ in 0..3000 {
                let health = monitor.health().await;
                if health.tasks.len() == tasks && health.all_tasks_healthy() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let health = monitor.health().await;
            monitor.stop().await.unwrap();
            assert!(health.all_tasks_healthy() && health.tasks.len() == tasks);
        }
    }
}

/// The transactions the status sources were asked about.
fn asked_about(services: &MockWalletServices) -> BTreeSet<String> {
    let calls = services.call_history();
    let asks = calls.iter().filter(|c| c.method == "get_status_for_txids");
    let args = asks.flat_map(|c| &c.args);
    args.map(|a| a.replace(|c: char| !c.is_ascii_hexdigit(), ""))
        .collect()
}

/// `count` failed payments past the purge's age, a pass and a purge an hour:
/// none of their requests is deleted, every one is asked about, twenty a
/// pass, and the last, which a source holds, is raised with its change.
async fn every_one_is_asked_about(count: i64, by: By) {
    let m = many(count).await;
    let source = services(Some(&m.last), None);
    let passes = (count + 19) / 20;
    for nth in 1..=passes {
        assert_eq!(word(&m.store, &m.last).await, "failed", "{by:?}, {nth}");
        unfail_and_purge(&m.store, &source, by, true).await;
        let asked = asked_about(&source).len() as i64;
        assert_eq!(asked, count.min(20 * nth), "{by:?}, pass {nth}");
        let raised = i64::from(nth == passes);
        assert_eq!(requests(&m.store).await, count - raised, "{by:?}, {nth}");
        pass(&m.store, 61).await;
    }
    assert!(asked_about(&source).contains(&m.last));
    assert_eq!(word(&m.store, &m.last).await, "unproven", "{by:?}");
    assert_eq!(request(&m.store, &m.last).await.as_deref(), Some("unmined"));
    let (open, all) = open_outputs(&m.store, &m.last).await;
    assert!(open == all && all > 0, "{by:?}: {open} of {all} open");
}

#[tokio::test]
async fn the_store_asks_about_every_failed_payment_past_the_purges_age() {
    every_one_is_asked_about(45, By::Store).await;
}

#[tokio::test]
async fn a_monitors_runs_ask_about_every_failed_payment_past_the_purges_age() {
    every_one_is_asked_about(45, By::RunOnce).await;
}

#[tokio::test]
async fn a_started_monitor_asks_about_every_failed_payment_past_the_purges_age() {
    every_one_is_asked_about(45, By::Started).await;
}

#[tokio::test]
async fn the_store_asks_about_each_of_500_failed_payments() {
    every_one_is_asked_about(500, By::Store).await;
}

#[tokio::test]
async fn a_monitors_runs_ask_about_each_of_500_failed_payments() {
    every_one_is_asked_about(500, By::RunOnce).await;
}

#[tokio::test]
async fn a_started_monitor_asks_about_each_of_500_failed_payments() {
    every_one_is_asked_about(500, By::Started).await;
}

/// The purge alone, its task and a host's call for its user among the roads.
#[tokio::test]
async fn with_no_unfail_pass_the_purge_deletes_no_failed_payments_request() {
    let m = many(45).await;
    let source = services(None, None);
    for by in [By::Store, By::RunOnce, By::Started] {
        for _ in 0..3 {
            unfail_and_purge(&m.store, &source, by, false).await;
            pass(&m.store, 60 * 24 * 400).await;
        }
        assert_eq!(requests(&m.store).await, 45, "{by:?}");
    }
    let (user_id, identity): (i64, String) =
        sqlx::query_as("SELECT user_id, identity_key FROM users")
            .fetch_one(m.store.pool())
            .await
            .unwrap();
    let params = PurgeParams {
        max_age_days: 0,
        purge_completed: true,
        purge_failed: true,
    };
    let user = AuthId::with_user_id(identity, user_id);
    WalletStorageWriter::purge_data(&m.store, &user, params)
        .await
        .unwrap();
    assert_eq!(requests(&m.store).await, 45, "the user's own purge");
    assert_eq!(source.call_count("get_status_for_txids"), 0);
}

/// The rows a transaction may have beside its ended request.
const ROWS: [&[&str]; 4] = [&[], &["failed"], &["completed"], &["failed", "completed"]];

/// A store with one request reading `word`, `days` old, beside a transaction
/// row of each status in `rows`, for each of `of`; the txids in that order.
async fn ended(of: &[(&str, &[&str])], days: i64) -> (StorageSqlx, Vec<String>) {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    fund(&root, &w, PREFIX).await;
    let mut txids = Vec::new();
    for (n, (word, rows)) in of.iter().enumerate() {
        let txid = format!("{:064x}", n + 1);
        for (nth, row) in rows.iter().enumerate() {
            sqlx::query(
                "INSERT INTO transactions \
                   (user_id, status, reference, is_outgoing, description, txid) \
                 SELECT MIN(user_id), ?, ?, 1, 'a payment', ? FROM users",
            )
            .bind(row)
            .bind(format!("ended-{n}-{nth}"))
            .bind(&txid)
            .execute(store.writer())
            .await
            .unwrap();
        }
        sqlx::query(
            "INSERT INTO proven_tx_reqs (status, txid, raw_tx, updated_at) VALUES (?, ?, x'00', ?)",
        )
        .bind(word)
        .bind(&txid)
        .bind(chrono::Utc::now() - chrono::Duration::days(days))
        .execute(store.writer())
        .await
        .unwrap();
        txids.push(txid);
    }
    (store, txids)
}

/// Whether the request is there after the purge at 29 days and at 31.
async fn left_at_29_and_31_days(word: &str, rows: &[&str]) -> [bool; 2] {
    let mut left = [false; 2];
    for (left, days) in left.iter_mut().zip([29, 31]) {
        let (store, txids) = ended(&[(word, rows)], days).await;
        purge(&store).await;
        *left = request(&store, &txids[0]).await.is_some();
    }
    left
}

#[tokio::test]
async fn the_purge_deletes_at_its_age_a_request_reading_failed_beside_no_failed_row() {
    for rows in ROWS {
        let left = left_at_29_and_31_days("failed", rows).await;
        assert_eq!(left, [true, rows.contains(&"failed")], "{rows:?}");
    }
}

#[tokio::test]
async fn the_purge_deletes_at_its_age_an_invalid_request_of_a_completed_transaction() {
    let left = left_at_29_and_31_days("invalid", &["completed"]).await;
    assert_eq!(left, [true, false]);
}

/// The pass asks about a transaction that reads `failed`; here none reads so.
#[tokio::test]
async fn the_purge_deletes_at_its_age_an_invalid_request_of_no_transaction() {
    let left = left_at_29_and_31_days("invalid", &[]).await;
    assert_eq!(left, [true, false]);
}

/// Of ended requests past the age, each word beside each set of rows, the
/// purge leaves those the pass asks about, those beside a failed payment and
/// no other.
#[tokio::test]
async fn the_purge_leaves_what_the_pass_asks_about_and_what_a_failed_payment_has() {
    let mut of = Vec::new();
    for word in ["failed", "invalid", "doubleSpend"] {
        of.extend(ROWS.map(|rows| (word, rows)));
    }
    let (store, txids) = ended(&of, 40).await;
    let source = services(None, None);
    run(&store, &source, By::Store, false).await;
    let asked = asked_about(&source);

    let (store, _) = ended(&of, 40).await;
    purge(&store).await;
    for (txid, of) in txids.iter().zip(&of) {
        let left = request(&store, txid).await.is_some();
        let kept = asked.contains(txid) || of.1.contains(&"failed");
        assert_eq!(left, kept, "{of:?}");
    }
    assert_eq!(asked.len(), 6, "{asked:?}");
}

/// Services by which a source knows each of `txids`.
fn knows(txids: &[String]) -> Arc<MockWalletServices> {
    let results = txids.iter().map(|t| TxStatusDetail::new(t, "known", None));
    Arc::new(
        MockWalletServices::builder()
            .get_merkle_path_response(MockResponse::Error(
                MockErrorKind::ServiceError,
                "no proof".into(),
            ))
            .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
                heard: Vec::new(),
                name: "status".into(),
                status: "success".into(),
                error: None,
                results: results.collect(),
            }))
            .build(),
    )
}

/// A source knows every one of 21 failed payments, and the take of twenty is
/// not applied (their bytes are not theirs): an hour later the pass asks about
/// the one it did not reach, not about the twenty again (#1104).
#[tokio::test]
async fn a_known_payment_whose_take_is_not_applied_holds_up_no_other() {
    let m = many(21).await;
    let every: Vec<String> = sqlx::query_scalar("SELECT txid FROM proven_tx_reqs")
        .fetch_all(m.store.pool())
        .await
        .unwrap();
    let source = knows(&every);
    for passes in 1..=30 {
        run(&m.store, &source, By::Store, false).await;
        if asked_about(&source).contains(&m.last) {
            assert_eq!(word(&m.store, &m.last).await, "unproven");
            assert_eq!(passes, 2, "the pass that reached the last");
            let failed: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE status = 'failed'")
                    .fetch_one(m.store.pool())
                    .await
                    .unwrap();
            assert_eq!(failed, 20, "their takes are not applied");
            return;
        }
        pass(&m.store, 61).await;
    }
    panic!("the last was asked about at no pass of 30");
}

/// Such a payment is asked about once an hour for its first day, then once a
/// day, with the pass run every ten minutes.
#[tokio::test]
async fn a_known_payment_whose_take_is_not_applied_is_asked_about_by_the_clock() {
    let m = many(2).await;
    mined(&m.store, &m.last).await;
    let every: Vec<String> = sqlx::query_scalar("SELECT txid FROM proven_tx_reqs")
        .fetch_all(m.store.pool())
        .await
        .unwrap();
    let source = knows(&every);
    let mut days = Vec::new();
    let mut before = 0;
    for _ in 0..3 {
        for _ in 0..144 {
            run(&m.store, &source, By::Store, false).await;
            pass(&m.store, 10).await;
        }
        let asks = source.call_count("get_status_for_txids");
        days.push(asks - before);
        before = asks;
    }
    println!("asks a day: {days:?}");
    assert!(days[0] <= 24 && days[1] <= 2 && days[2] <= 1, "{days:?}");
}
