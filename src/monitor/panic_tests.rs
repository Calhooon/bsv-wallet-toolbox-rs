//! What a panic costs the monitor: one cycle of one task.

use super::*;
use std::collections::HashSet;
use std::time::Duration;

use crate::monitor::ArcadeMonitorConfig;
use crate::services::mock::MockWalletServices;
use crate::storage::{StorageSqlx, WalletStorageProvider, WalletStorageWriter};

type TestMonitor = Monitor<StorageSqlx, MockWalletServices>;

/// The tasks a monitor with no Arcade starts.
const TASKS: [TaskType; 14] = [
    TaskType::Clock,
    TaskType::NewHeader,
    TaskType::Reorg,
    TaskType::ReviewProvenTxs,
    TaskType::CheckForProofs,
    TaskType::SendWaiting,
    TaskType::FailAbandoned,
    TaskType::UnFail,
    TaskType::CheckNoSends,
    TaskType::ReviewStatus,
    TaskType::Purge,
    TaskType::CompactBeef,
    TaskType::SyncWhenIdle,
    TaskType::MonitorCallHistory,
];

async fn store(dir: &tempfile::TempDir) -> Arc<StorageSqlx> {
    let path = dir.path().join("w.db");
    let storage = StorageSqlx::open(path.to_str().unwrap()).await.unwrap();
    storage.migrate("panics", &"02".repeat(33)).await.unwrap();
    storage.make_available().await.unwrap();
    Arc::new(storage)
}

/// Every task on a cycle of `interval`, whatever its default.
fn every(interval: Duration) -> MonitorOptions {
    let mut options = MonitorOptions::default();
    let t = &mut options.tasks;
    for config in [
        &mut t.clock,
        &mut t.new_header,
        &mut t.reorg,
        &mut t.review_proven_txs,
        &mut t.check_for_proofs,
        &mut t.send_waiting,
        &mut t.fail_abandoned,
        &mut t.unfail,
        &mut t.check_no_sends,
        &mut t.review_status,
        &mut t.purge,
        &mut t.compact_beef,
        &mut t.sync_when_idle,
        &mut t.monitor_call_history,
        &mut t.arcade_events,
    ] {
        *config = TaskConfig::new(interval);
    }
    options
}

fn monitor(storage: &Arc<StorageSqlx>, options: MonitorOptions) -> TestMonitor {
    let services = Arc::new(MockWalletServices::builder().build());
    Monitor::with_options(storage.clone(), services, options)
}

/// Waits until `holds` of the health, and answers that health.
async fn until(
    monitor: &TestMonitor,
    what: &str,
    holds: impl Fn(&MonitorHealth) -> bool,
) -> MonitorHealth {
    let started = Instant::now();
    loop {
        let health = monitor.health().await;
        if holds(&health) {
            return health;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "not reached: {what}; {health:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_in_any_task_costs_that_task_one_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let storage = store(&dir).await;
    let monitor = monitor(&storage, every(Duration::from_millis(300)));
    monitor.start().await.unwrap();
    until(&monitor, "every task ran", |h| {
        h.tasks.len() == TASKS.len() && h.all_tasks_healthy()
    })
    .await;

    for task in TASKS {
        monitor.panic_next.lock().unwrap().insert(task);
        let told = until(&monitor, "the panic is in the health", |h| {
            h.tasks[&task].last_error.is_some()
        })
        .await;
        assert!(!told.all_tasks_healthy(), "{task}");
        let failed = &told.tasks[&task];
        assert_eq!(
            failed.last_error.as_deref(),
            Some(format!("Internal error: panicked: planted in {task}").as_str())
        );
        assert_eq!(failed.consecutive_errors, 1, "{task}");

        let again = until(&monitor, "the task ran again", |h| {
            h.tasks[&task].last_error.is_none()
        })
        .await;
        assert_eq!(again.tasks[&task].consecutive_errors, 0, "{task}");
        let lost = again.tasks[&task].last_run.unwrap() - failed.last_run.unwrap();
        println!(
            "{task}: a panic, then a good run {} ms later",
            lost.as_millis()
        );
    }
    assert!(monitor.health().await.all_tasks_healthy());
    monitor.stop().await.unwrap();
}

#[tokio::test]
async fn run_once_goes_on_past_a_task_that_panics_and_tells_it() {
    let dir = tempfile::tempdir().unwrap();
    let storage = store(&dir).await;
    let monitor = monitor(&storage, every(Duration::from_secs(60)));
    let planted = [TaskType::Clock, TaskType::SendWaiting];
    monitor.panic_next.lock().unwrap().extend(planted);

    let results = monitor.run_once().await.unwrap();
    let ran: HashSet<TaskType> = results.keys().copied().collect();
    assert_eq!(ran, HashSet::from(TASKS));
    for (task, result) in &results {
        let told = if planted.contains(task) {
            vec![format!("Internal error: panicked: planted in {task}")]
        } else {
            vec![]
        };
        assert_eq!(result.errors, told, "{task}");
    }
    let health = monitor.health().await;
    assert!(!health.all_tasks_healthy());
    for (task, health) in &health.tasks {
        assert_eq!(
            health.consecutive_errors,
            u32::from(planted.contains(task)),
            "{task}"
        );
    }

    let again = monitor.run_once().await.unwrap();
    assert!(again.values().all(|result| result.errors.is_empty()));
    assert!(monitor.health().await.all_tasks_healthy());
}

/// A task whose setup fails, by an error and then by a panic, and then runs.
struct SlowToSetUp(std::sync::atomic::AtomicU32);

#[async_trait::async_trait]
impl MonitorTask for SlowToSetUp {
    fn name(&self) -> &'static str {
        "purge"
    }
    fn default_interval(&self) -> Duration {
        Duration::from_millis(100)
    }
    async fn setup(&self) -> Result<()> {
        match self.0.fetch_add(1, Ordering::SeqCst) {
            0 => Err(Error::Internal("not yet".to_string())),
            1 => panic!("planted in the setup"),
            _ => Ok(()),
        }
    }
    async fn run(&self) -> Result<TaskResult> {
        Ok(TaskResult::with_count(1))
    }
}

#[tokio::test]
async fn a_setup_that_fails_is_told_and_tried_again() {
    let dir = tempfile::tempdir().unwrap();
    let storage = store(&dir).await;
    let monitor = monitor(&storage, MonitorOptions::default());
    monitor.running.store(true, Ordering::SeqCst);
    let handle = monitor.spawn_task(
        TaskType::Purge,
        Arc::new(SlowToSetUp(0.into())),
        &TaskConfig::new(Duration::from_millis(100)),
    );
    let error_is = |h: &MonitorHealth, errors: u32, text: &str| {
        h.tasks.get(&TaskType::Purge).is_some_and(|t| {
            t.consecutive_errors == errors && t.last_error.as_deref() == Some(text)
        })
    };
    until(&monitor, "the error is told", |h| {
        error_is(h, 1, "Internal error: not yet")
    })
    .await;
    until(&monitor, "the panic is told", |h| {
        error_is(h, 2, "Internal error: panicked: planted in the setup")
    })
    .await;
    until(&monitor, "the task ran", |h| {
        h.all_tasks_healthy() && h.tasks[&TaskType::Purge].last_result.is_some()
    })
    .await;
    handle.abort();
}

/// A request the proof pass reads; `history` as the test wants it.
async fn a_request(storage: &StorageSqlx, txid: &str, status: &str) {
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, created_at, updated_at) \
         VALUES (?, ?, 0, '{}', 0, '{}', X'00', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
    )
    .bind(txid)
    .bind(status)
    .execute(storage.writer())
    .await
    .unwrap();
}

/// The proof pass runs when a header raises its trigger. A pass that panics
/// has taken the trigger, and raises it again.
#[tokio::test]
async fn a_proof_pass_that_panics_is_made_again_without_a_new_header() {
    let dir = tempfile::tempdir().unwrap();
    let storage = store(&dir).await;
    let services = Arc::new(MockWalletServices::builder().build());
    storage.set_services(services.clone());
    let task = CheckForProofsTask::new(storage.clone(), services);
    task.run().await.unwrap();
    assert!(!task.trigger_flag().load(Ordering::SeqCst));

    a_request(&storage, &"ab".repeat(32), "unmined").await;
    sqlx::query("UPDATE proven_tx_reqs SET history = X'ff'")
        .execute(storage.writer())
        .await
        .unwrap();
    task.trigger();
    caught(task.run()).await.expect_err("the pass panics");
    assert!(task.trigger_flag().load(Ordering::SeqCst));
}

/// An SSE stream of one status frame for each of `txids`.
async fn arcade(txids: &[String]) -> (crate::services::MockServer, ArcadeMonitorConfig) {
    let mut server = crate::services::mock_server().await;
    let frames: String = txids
        .iter()
        .map(|txid| {
            format!(
                "event: status\ndata: {{\"txid\":\"{txid}\",\"txStatus\":\"SEEN_ON_NETWORK\"}}\n\n"
            )
        })
        .collect();
    server
        .mock("GET", mockito::Matcher::Any)
        .with_header("content-type", "text/event-stream")
        .with_body(frames)
        .create_async()
        .await;
    let config = ArcadeMonitorConfig {
        url: server.url(),
        callback_token: "t".to_string(),
    };
    (server, config)
}

/// A monitor's Arcade task alone, as the daemon starts it.
fn events_task(
    monitor: &TestMonitor,
    storage: &Arc<StorageSqlx>,
    arcade: &ArcadeMonitorConfig,
) -> Arc<ArcadeEventsTask<StorageSqlx>> {
    Arc::new(
        ArcadeEventsTask::new(
            storage.clone(),
            arcade.url.clone(),
            arcade.callback_token.clone(),
            Arc::default(),
        )
        .reporting_to(monitor.task_health.clone()),
    )
}

async fn status_of(storage: &StorageSqlx, txid: &str) -> String {
    sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(storage.pool())
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_arcade_event_loop_that_ends_is_told_at_once_and_started_again() {
    let dir = tempfile::tempdir().unwrap();
    let storage = store(&dir).await;
    let txid = "ab".repeat(32);
    a_request(&storage, &txid, "sending").await;
    let (_server, config) = arcade(std::slice::from_ref(&txid)).await;
    let monitor = monitor(&storage, MonitorOptions::default());
    monitor.running.store(true, Ordering::SeqCst);
    let task = events_task(&monitor, &storage, &config);
    task.panic_loop.store(true, Ordering::SeqCst);
    let interval = Duration::from_secs(2);
    let started = Instant::now();
    let handle = monitor.spawn_task(
        TaskType::ArcadeEvents,
        task.clone(),
        &TaskConfig::new(interval),
    );

    let told = until(&monitor, "the loop's end is told", |h| {
        h.tasks
            .get(&TaskType::ArcadeEvents)
            .is_some_and(|t| t.consecutive_errors > 0)
    })
    .await;
    assert!(started.elapsed() < interval, "told before the next cycle");
    assert!(!told.all_tasks_healthy());
    assert_eq!(
        told.tasks[&TaskType::ArcadeEvents].last_error.as_deref(),
        Some("Internal error: arcade_events SSE loop ended: Internal error: panicked: planted in the SSE loop")
    );
    assert_eq!(status_of(&storage, &txid).await, "sending");

    until(&monitor, "the loop runs again", |h| h.all_tasks_healthy()).await;
    assert!(task.events_processed() > 0);
    assert_eq!(status_of(&storage, &txid).await, "unmined");
    handle.abort();
}

/// A fresh connection replays every event, so the one that panics comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_arcade_event_that_panics_does_not_keep_the_ones_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let storage = store(&dir).await;
    let bad = crate::monitor::tasks::PANICS_TXID.to_string();
    let good = "cd".repeat(32);
    a_request(&storage, &good, "sending").await;
    let (_server, config) = arcade(&[bad.clone(), good.clone()]).await;
    let monitor = monitor(&storage, MonitorOptions::default());
    let task = events_task(&monitor, &storage, &config);
    task.setup().await.unwrap();

    let told = until(&monitor, "the event is told", |h| {
        h.tasks.contains_key(&TaskType::ArcadeEvents)
    })
    .await;
    let error = told.tasks[&TaskType::ArcadeEvents]
        .last_error
        .clone()
        .unwrap();
    assert!(
        error.contains(&bad) && error.contains("panicked: "),
        "{error}"
    );
    let started = Instant::now();
    while task.events_processed() == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the second event"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(status_of(&storage, &good).await, "unmined");
}

/// What the health tells of the Arcade task: its error, and healthy or not.
async fn told_of_arcade(monitor: &TestMonitor) -> (Option<String>, bool) {
    let health = monitor.health().await;
    let task = &health.tasks[&TaskType::ArcadeEvents];
    (task.last_error.clone(), health.all_tasks_healthy())
}

/// One cycle of the task, recorded as the daemon records it.
async fn a_cycle(monitor: &TestMonitor, task: &ArcadeEventsTask<StorageSqlx>) {
    let outcome = task.run().await;
    record_run(&monitor.task_health, TaskType::ArcadeEvents, &outcome).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_arcade_event_is_told_until_an_event_is_handled() {
    let dir = tempfile::tempdir().unwrap();
    let storage = store(&dir).await;
    let bad = crate::monitor::tasks::PANICS_TXID.to_string();
    let good = "cd".repeat(32);
    a_request(&storage, &good, "sending").await;
    let monitor = monitor(&storage, MonitorOptions::default());

    // The good event is ahead of the one that panics: the cycle after them
    // handled an event, and the panic is still the latest word.
    let (server, config) = arcade(&[good.clone(), bad.clone()]).await;
    let task = events_task(&monitor, &storage, &config);
    task.setup().await.unwrap();
    until(&monitor, "the event is told", |h| {
        h.tasks.contains_key(&TaskType::ArcadeEvents)
    })
    .await;
    assert_eq!(task.events_processed(), 1);
    drop(server);
    for cycle in 1..=3 {
        a_cycle(&monitor, &task).await;
        let (error, healthy) = told_of_arcade(&monitor).await;
        assert!(!healthy, "cycle {cycle}");
        let error = error.unwrap();
        assert!(
            error.contains(&bad) && error.contains("panicked: "),
            "cycle {cycle}: {error}"
        );
    }

    drop(task);

    // An event handled after it: the next cycle clears it, and a cycle with
    // no event leaves the health good.
    let (_server, config) = arcade(&[bad, good]).await;
    let task = events_task(&monitor, &storage, &config);
    task.setup().await.unwrap();
    let started = Instant::now();
    while task.events_processed() == 0 {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the good event"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!told_of_arcade(&monitor).await.1, "no cycle has run yet");
    for cycle in 1..=2 {
        a_cycle(&monitor, &task).await;
        assert_eq!(
            told_of_arcade(&monitor).await,
            (None, true),
            "cycle {cycle}"
        );
    }
}

/// A header whose processing panics is one failed try of that header.
#[tokio::test]
async fn a_reorged_header_that_panics_is_tried_again_and_the_ones_after_it_are_processed() {
    use crate::monitor::tasks::{DeactivatedHeader, PANICS_HASH};
    let dir = tempfile::tempdir().unwrap();
    let storage = store(&dir).await;
    let services = Arc::new(MockWalletServices::builder().build());
    let queue = crate::monitor::reorg_ops::new_reorg_queue();
    let task = ReorgTask::with_queue(storage, services, queue.clone());
    let aged = |hash: &str| DeactivatedHeader {
        hash: hash.to_string(),
        height: 7,
        deactivated_at: chrono::Utc::now() - chrono::Duration::hours(1),
        retry_count: 0,
    };
    queue
        .lock()
        .await
        .extend([aged(PANICS_HASH), aged(&"ab".repeat(32))]);

    let ran = caught(task.run())
        .await
        .unwrap_or_else(|message| Err(failed_by_panic(&message)));
    assert_eq!(
        ran.map(|_| ()).unwrap_err().to_string(),
        "Internal error: panicked: planted in the header"
    );
    let left: Vec<(String, u32)> = queue
        .lock()
        .await
        .iter()
        .map(|h| (h.hash.clone(), h.retry_count))
        .collect();
    assert_eq!(left, [(PANICS_HASH.to_string(), 1)]);
}
