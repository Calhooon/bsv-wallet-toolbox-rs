//! The no-sends task over the SQLite store on a clock the test moves: which
//! requests a run asks about, one-shot or not.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use chrono::{Duration, Utc};

use super::super::MonitorTask;
use super::CheckNoSendsTask;
use crate::monitor::config::TasksConfig;
use crate::monitor::{Monitor, MonitorOptions, TaskConfig};
use crate::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use crate::services::GetMerklePathResult;
use crate::storage::{MonitorStorage, NoSendAsk, StorageSqlx, WalletStorageWriter};

thread_local! {
    /// How far the task's clock runs ahead (a test runs on one thread).
    pub(super) static AHEAD: Cell<Duration> = const { Cell::new(Duration::zero()) };
}

const TIP: u32 = 880_000;
const HOUR: i64 = 60;
const DAY: i64 = 24 * HOUR;

/// A store with one `nosend` request made each of `ages` minutes ago; its
/// txid is its place in the list.
async fn store(ages: impl IntoIterator<Item = i64>) -> Arc<StorageSqlx> {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("no-sends", &"0".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    for (n, minutes) in ages.into_iter().enumerate() {
        let made = Utc::now() - Duration::minutes(minutes);
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, raw_tx, created_at, updated_at) \
             VALUES (?, 'nosend', x'00', ?, ?)",
        )
        .bind(txid(n))
        .bind(made)
        .bind(made)
        .execute(store.writer())
        .await
        .unwrap();
    }
    store.set_max_acceptable_proof_height(TIP).await.unwrap();
    Arc::new(store)
}

fn txid(n: usize) -> String {
    format!("{n:064x}")
}

/// A monitor with the no-sends task alone.
fn monitor(
    store: &Arc<StorageSqlx>,
    services: &Arc<MockWalletServices>,
) -> Monitor<StorageSqlx, MockWalletServices> {
    let off = TaskConfig::disabled;
    let options = MonitorOptions {
        tasks: TasksConfig {
            clock: off(),
            new_header: off(),
            reorg: off(),
            review_proven_txs: off(),
            check_for_proofs: off(),
            send_waiting: off(),
            fail_abandoned: off(),
            unfail: off(),
            review_status: off(),
            purge: off(),
            compact_beef: off(),
            sync_when_idle: off(),
            monitor_call_history: off(),
            arcade_events: off(),
            ..TasksConfig::default()
        },
        ..MonitorOptions::default()
    };
    Monitor::with_options(store.clone(), services.clone(), options)
}

/// How often each request was asked about.
fn asks(services: &MockWalletServices) -> HashMap<String, usize> {
    let mut asks = HashMap::new();
    for call in services.call_history() {
        if call.method == "get_merkle_path" {
            *asks.entry(call.args[0].clone()).or_default() += 1;
        }
    }
    asks
}

/// Fifty requests, ten of each age, and `run_once` each minute for an hour
/// with a block each ten minutes: 120 asks. Asking about every one at each
/// run would be 3,000.
#[tokio::test]
async fn an_hour_of_one_shot_runs_asks_only_what_is_due() {
    let ages = [2, 30, 5 * HOUR, 3 * DAY, 30 * DAY];
    let store = store((0..50).map(|n| ages[n / 10])).await;
    let services = Arc::new(MockWalletServices::new());

    for minute in 0..60 {
        AHEAD.set(Duration::minutes(minute));
        let height = TIP + minute as u32 / 10;
        store.set_max_acceptable_proof_height(height).await.unwrap();
        monitor(&store, &services).run_once().await.unwrap();
    }

    let asks = asks(&services);
    let of_age = |age: usize| -> Vec<usize> {
        (age * 10..age * 10 + 10)
            .map(|n| asks.get(&txid(n)).copied().unwrap_or(0))
            .collect()
    };
    assert_eq!(asks.values().sum::<usize>(), 120, "the asks of the hour");
    assert_eq!(of_age(0), [6; 10], "each block from its fifth minute");
    assert_eq!(of_age(1), [3; 10], "each block until it is an hour old");
    for (age, minutes) in ages.iter().enumerate().skip(2) {
        assert_eq!(of_age(age), [1; 10], "{minutes} minutes old");
    }
}

/// A daemon's task and one-shot runs beside it ask no more than one of them:
/// the last ask is on the request, beside what its history held, and the
/// request is no newer for a sync.
#[tokio::test]
async fn the_last_ask_is_kept_on_the_request() {
    let store = store([30 * DAY]).await;
    let row = || async {
        sqlx::query_as::<_, (String, String)>("SELECT history, updated_at FROM proven_tx_reqs")
            .fetch_one(store.pool())
            .await
            .unwrap()
    };
    sqlx::query("UPDATE proven_tx_reqs SET history = '{\"notes\":[{\"what\":\"a note\"}]}'")
        .execute(store.writer())
        .await
        .unwrap();
    let before = row().await;
    let not_found = GetMerklePathResult {
        name: None,
        merkle_path: None,
        header: None,
        error: None,
        notes: vec![],
    };
    let services = Arc::new(
        MockWalletServices::builder()
            .get_merkle_path_response(MockResponse::Success(not_found))
            .build(),
    );
    let task = CheckNoSendsTask::new(store.clone(), services.clone());

    task.run().await.unwrap();
    monitor(&store, &services).run_once().await.unwrap();

    assert_eq!(services.call_count("get_merkle_path"), 1);
    let after = row().await;
    let ask = NoSendAsk::of(&after.0).unwrap();
    assert_eq!((ask.height, ask.answered), (TIP, true));
    assert!(after.0.contains("a note"), "{}", after.0);
    assert_eq!(after.1, before.1);
}

/// A pass stops at its limit and the next run goes on where it stopped: each
/// due request is asked about once, by one-shot runs and by a daemon's task.
#[tokio::test]
async fn a_pass_stops_at_its_limit_and_the_next_goes_on() {
    let limit = std::time::Duration::ZERO; // one ask a pass
    for one_shot in [true, false] {
        let store = store([30 * DAY; 5]).await;
        let services = Arc::new(MockWalletServices::new());
        let new = || CheckNoSendsTask::new(store.clone(), services.clone()).with_pass_limit(limit);
        let task = new();
        for run in 1..=7 {
            let fresh = new();
            let task = if one_shot { &fresh } else { &task };
            task.run().await.unwrap();
            assert_eq!(services.call_count("get_merkle_path"), run.min(5));
        }
        assert_eq!(asks(&services).len(), 5, "each once");
    }
}

/// A provider that fails has not answered: an old request is asked about
/// again after an hour, not after a week.
#[tokio::test]
async fn an_ask_that_failed_is_made_again_after_an_hour() {
    let store = store([30 * DAY]).await;
    let services = Arc::new(
        MockWalletServices::builder()
            .get_merkle_path_response(MockResponse::Error(
                MockErrorKind::NetworkError,
                "down".into(),
            ))
            .build(),
    );
    let mut asked = Vec::new();
    for (block, minute) in [0, 30, 61, 90].into_iter().enumerate() {
        AHEAD.set(Duration::minutes(minute));
        let height = TIP + block as u32;
        store.set_max_acceptable_proof_height(height).await.unwrap();
        monitor(&store, &services).run_once().await.unwrap();
        asked.push(services.call_count("get_merkle_path"));
    }
    assert_eq!(asked, [1, 1, 2, 2]);
}
