//! The unfail task without its re-check of locked inputs (#1085): it raises a
//! failed payment the network holds, opens a recovered payment's withheld
//! outputs and asks for the bytes of a payment that cannot be read, as the
//! whole pass does, and neither asks about an input a failed payment holds
//! nor changes it. And what `purge` leaves of what those need.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_wallet_toolbox_rs::monitor::tasks::{PurgeTask, UnfailTask};
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{GetRawTxResult, GetStatusForTxidsResult, TxStatusDetail};
use bsv_wallet_toolbox_rs::{
    Monitor, MonitorOptions, MonitorStorage, MonitorTask, StorageSqlx, TaskConfig,
    WalletStorageProvider,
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

/// The purge deletes the request of an ended payment that nobody has asked
/// about for its thirty days, and with it the asking. A pass stamps each
/// request it asks about, so beside the pass the request stays, and the
/// payment is raised once a source holds it.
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
        assert_eq!(left.is_some(), passes, "{left:?}");
        // The slowest it is asked about is once a day.
        aged(&s.store, &s.failed, 2).await;
        purge(&s.store).await;
        let source = services(Some(&s.failed), Some(s.bytes.clone()));
        run(&s.store, &source, By::Task, false).await;
        let raised = if passes { "unproven" } else { "failed" };
        assert_eq!(word(&s.store, &s.failed).await, raised);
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
