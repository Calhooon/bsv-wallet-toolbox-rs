//! The status review giving no coin back (#1085): it settles an `invalid`
//! request beside a live payment, puts a held payment's request back to work,
//! completes a row whose checked proof is stored and ends what is built on an
//! ended payment, as the whole review does; it asks no explorer about a coin,
//! and the coins of what it ended wait for the re-check of locked inputs.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_wallet_toolbox_rs::monitor::tasks::ReviewStatusTask;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::{
    Monitor, MonitorOptions, MonitorStorage, MonitorTask, StorageSqlx, TaskConfig,
    WalletStorageProvider,
};
use standing::*;

/// Who runs the review.
#[derive(Debug, Clone, Copy)]
enum By {
    Store,
    Task,
    RunOnce,
    Started,
}

async fn set_words(store: &StorageSqlx, txid: &str, row: &str, request: &str) {
    for (statement, word) in [
        ("UPDATE transactions SET status = ? WHERE txid = ?", row),
        (
            "UPDATE proven_tx_reqs SET status = ? WHERE txid = ?",
            request,
        ),
    ] {
        let set = sqlx::query(statement).bind(word).bind(txid);
        set.execute(store.writer()).await.unwrap();
    }
}

/// A payment, and one built on its change that spends a coin from outside.
struct Line {
    root: String,
    child: String,
    outside: String,
}

struct Seeded {
    store: StorageSqlx,
    /// Live, its request `invalid`: the review ends it, then its child.
    live: Line,
    /// Ended before, its child still standing.
    ended: Line,
    /// Seen by the network, its request `invalid`.
    held: String,
    /// Its checked proof stored, its row not completed.
    proven: String,
}

async fn seeded() -> Seeded {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let suffix = |n: usize| to_base64(format!("suffix-{n}").as_bytes());
    let mut lines = Vec::new();
    for n in [0, 2] {
        fund(&root, &w, &suffix(n)).await;
        let p = pay(&w, 1000).await;
        set_words(&store, &p, "unproven", "unmined").await;
        let outside = fund(&root, &w, &suffix(n + 1)).await;
        let c = pay(&w, 12_000).await;
        assert_eq!(coin(&store, &outside).await, (false, Some(c.clone())));
        // Neither's change funds a later payment.
        set_words(&store, &p, "sending", "unsent").await;
        set_words(&store, &c, "sending", "unsent").await;
        lines.push(Line {
            root: p,
            child: c,
            outside,
        });
    }
    let ended = lines.pop().unwrap();
    let live = lines.pop().unwrap();

    fund(&root, &w, &suffix(4)).await;
    let held = pay(&w, 1000).await;
    seen(&store, &held).await;
    set_words(&store, &held, "sending", "invalid").await;
    fund(&root, &w, &suffix(5)).await;
    let proven = pay(&w, 1000).await;
    mined(&store, &proven).await;

    set_words(&store, &live.root, "sending", "invalid").await;
    set_words(&store, &ended.root, "failed", "invalid").await;
    set_words(&store, &held, "unproven", "invalid").await;
    set_words(&store, &proven, "unproven", "completed").await;
    Seeded {
        store,
        live,
        ended,
        held,
        proven,
    }
}

/// Every task off but `review_status`.
fn review_alone() -> MonitorOptions {
    let mut options = MonitorOptions::default();
    let t = &mut options.tasks;
    for task in [
        &mut t.arcade_events,
        &mut t.check_for_proofs,
        &mut t.send_waiting,
        &mut t.fail_abandoned,
        &mut t.unfail,
        &mut t.clock,
        &mut t.new_header,
        &mut t.reorg,
        &mut t.check_no_sends,
        &mut t.review_proven_txs,
        &mut t.purge,
        &mut t.compact_beef,
        &mut t.monitor_call_history,
        &mut t.sync_when_idle,
    ] {
        *task = TaskConfig::disabled();
    }
    t.review_status.start_immediately = true;
    options
}

/// One review by `by`, whole or giving no coin back.
async fn run(store: &StorageSqlx, services: &Arc<MockWalletServices>, by: By, whole: bool) {
    store.set_services(services.clone());
    let shared = Arc::new(store.clone());
    let monitor = || {
        let monitor = Monitor::with_options(shared.clone(), services.clone(), review_alone());
        if whole {
            monitor
        } else {
            monitor.review_status_without_give_back()
        }
    };
    match by {
        By::Store => {
            let ran = if whole {
                MonitorStorage::review_status(store).await
            } else {
                store.review_status_without_give_back().await
            };
            ran.unwrap();
        }
        By::Task => {
            let task = ReviewStatusTask::new(shared);
            let task = if whole {
                task
            } else {
                task.without_give_back()
            };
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
                let tasks = monitor.health().await.tasks;
                if tasks.values().any(|t| t.last_run.is_some()) {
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

/// How many times an explorer was asked about a coin.
fn asked(services: &MockWalletServices) -> usize {
    [
        "is_utxo",
        "is_utxo_with_spender",
        "get_utxo_status",
        "get_utxo_leads",
        "get_script_hash_history",
    ]
    .iter()
    .map(|method| services.call_count(method))
    .sum()
}

async fn both_reviews(by: By) {
    for whole in [false, true] {
        let s = seeded().await;
        let services = Arc::new(unspent());
        run(&s.store, &services, by, whole).await;

        let said = format!("{by:?}, whole {whole}");
        for line in [&s.live, &s.ended] {
            for txid in [&line.root, &line.child] {
                assert_eq!(word(&s.store, txid).await, "failed", "{said}");
                let request = request(&s.store, txid).await;
                assert_eq!(request.as_deref(), Some("invalid"), "{said}");
            }
        }
        assert_eq!(word(&s.store, &s.held).await, "unproven", "{said}");
        let back = request(&s.store, &s.held).await;
        assert_eq!(back.as_deref(), Some("unmined"), "{said}");
        assert_eq!(word(&s.store, &s.proven).await, "completed", "{said}");

        if whole {
            assert_eq!(asked(&services), 2, "{said}");
        } else {
            assert_eq!(asked(&services), 0, "{said}");
            for line in [&s.live, &s.ended] {
                let left = (false, Some(line.child.clone()));
                assert_eq!(coin(&s.store, &line.outside).await, left, "{said}");
            }
            // They are the re-check's, whenever the host runs it.
            let soon = "UPDATE locked_input_checks SET next_check_at = datetime('now', ?)";
            sql(&s.store, soon, "-1 minutes").await;
            s.store
                .recheck_locked_inputs(services.as_ref(), 20, true)
                .await
                .unwrap();
        }
        for line in [&s.live, &s.ended] {
            let coin = coin(&s.store, &line.outside).await;
            assert_eq!(coin, (true, None), "{said}");
        }
    }
}

#[tokio::test]
async fn the_stores_review_without_giving_back_does_the_rest() {
    both_reviews(By::Store).await;
}

#[tokio::test]
async fn the_task_without_giving_back_does_the_rest() {
    both_reviews(By::Task).await;
}

#[tokio::test]
async fn a_monitors_one_run_without_giving_back_does_the_rest() {
    both_reviews(By::RunOnce).await;
}

#[tokio::test]
async fn a_started_monitor_without_giving_back_does_the_rest() {
    both_reviews(By::Started).await;
}
