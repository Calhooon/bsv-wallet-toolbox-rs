//! The daily task of `nosend` requests on a host that stops and starts (#942):
//! when it runs last is kept in the store, so a payment that is mined heals
//! soon after a start, and each request is asked about once a day however often
//! the host starts. The monitor's clock is moved by hand, and the time the
//! store keeps with it.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "sync_support/double.rs"]
mod double;
#[path = "common/mined_net.rs"]
mod mined_net;
#[path = "common/mined_scene.rs"]
mod mined_scene;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/standing.rs"]
mod standing;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bsv_wallet_toolbox_rs::{
    Monitor, MonitorOptions, MonitorStorage, StorageSqlx, WalletStorageProvider,
};
use double::Double;
use mined_net::Mined;
use mined_scene::{scene, Scene};
use standing::word;

const MINUTE: u64 = 60;

/// The tokio clock stands still but where it is moved: while a blocking call is
/// out, it is not moved on by itself.
struct Clock {
    _held: std::sync::mpsc::Sender<()>,
}

impl Clock {
    fn stopped() -> Self {
        let (_held, until) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || until.recv());
        tokio::time::pause();
        Self { _held }
    }

    /// `seconds` later: for the tasks that sleep, and for what the store keeps.
    async fn later(&self, s: &Scene, seconds: u64) {
        let aged = "UPDATE monitor_state SET value = value - ? WHERE key LIKE 'task_last_run:%'";
        sqlx::query(aged)
            .bind(seconds as i64 * 1000)
            .execute(s.store.writer())
            .await
            .unwrap();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        settle().await;
    }
}

/// What is due runs: until nothing has moved for a while.
async fn settle() {
    for _ in 0..15 {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A host of `s` whose monitor runs the daily task alone over `store`, started.
async fn started_over<S: MonitorStorage + 'static>(s: &Scene, store: S) -> Monitor<S, Mined> {
    let mut options = MonitorOptions::default();
    let tasks = &mut options.tasks;
    for other in [
        &mut tasks.clock,
        &mut tasks.new_header,
        &mut tasks.reorg,
        &mut tasks.review_proven_txs,
        &mut tasks.check_for_proofs,
        &mut tasks.send_waiting,
        &mut tasks.fail_abandoned,
        &mut tasks.unfail,
        &mut tasks.review_status,
        &mut tasks.purge,
        &mut tasks.compact_beef,
        &mut tasks.sync_when_idle,
        &mut tasks.monitor_call_history,
        &mut tasks.arcade_events,
    ] {
        other.enabled = false;
    }
    let host = Monitor::with_options(Arc::new(store), s.net.clone(), options);
    host.start().await.unwrap();
    settle().await;
    host
}

async fn started(s: &Scene) -> Monitor<StorageSqlx, Mined> {
    started_over(s, s.store.clone()).await
}

/// T failed, its request `nosend`; `mined`, or nobody has it.
async fn failed(mined: bool) -> Scene {
    let mut s = scene().await;
    s.reads("failed", "nosend").await;
    if !mined {
        s.net = Arc::new(Mined::with([]));
    }
    s.store.set_services(s.net.clone());
    s
}

/// The hours, from the first start, in which a host that starts anew at each of
/// 48 hours asked for T's proof, and the one after which T is completed.
async fn restarted_each_hour(s: &Scene) -> (Vec<u64>, Option<u64>) {
    let clock = Clock::stopped();
    let (mut asked, mut healed) = (Vec::new(), None);
    for hour in 0..48 {
        let before = s.net.asked(&s.t);
        let host = started(s).await;
        clock.later(s, 6 * MINUTE).await;
        clock.later(s, 54 * MINUTE).await;
        host.stop().await.unwrap();
        settle().await;
        asked.extend((before..s.net.asked(&s.t)).map(|_| hour));
        if healed.is_none() && word(&s.store, &s.t).await == "completed" {
            healed = Some(hour);
        }
    }
    (asked, healed)
}

/// Stopped and started every hour for two days: a mined payment is completed
/// in the first hour, on the one proof asked for; one that is not mined is
/// asked about once a day.
#[tokio::test]
async fn a_host_that_restarts_each_hour_heals_and_asks_once_a_day() {
    let s = failed(true).await;
    assert_eq!(restarted_each_hour(&s).await, (vec![0], Some(0)));
}

#[tokio::test]
async fn a_host_that_restarts_each_hour_asks_once_a_day_for_what_is_not_mined() {
    let s = failed(false).await;
    assert_eq!(restarted_each_hour(&s).await, (vec![0, 24], None));
}

/// Of a host whose providers answer nobody for its first `hours`, `restarted`
/// at each hour or left up: the hours in which T's proof was asked for of one
/// that answers, and the one after which T is completed.
async fn down_for(hours: u64, restarted: bool) -> (Vec<u64>, Option<u64>) {
    let s = failed(true).await;
    s.net.goes_down(true);
    let clock = Clock::stopped();
    let (mut asked, mut healed) = (Vec::new(), None);
    let mut host = started(&s).await;
    for hour in 0..hours + 26 {
        if hour > 0 && restarted {
            host.stop().await.unwrap();
            settle().await;
            host = started(&s).await;
        }
        s.net.goes_down(hour < hours);
        let before = s.net.asked(&s.t);
        clock.later(&s, 6 * MINUTE).await;
        clock.later(&s, 54 * MINUTE).await;
        asked.extend((before..s.net.asked(&s.t)).map(|_| hour));
        if healed.is_none() && word(&s.store, &s.t).await == "completed" {
            healed = Some(hour);
        }
    }
    host.stop().await.unwrap();
    (asked, healed)
}

/// The providers are down at the task's turn and for three hours: it is due
/// again an hour after each run nobody answered, and T is completed in the
/// fourth, on one ask that reached a provider.
#[tokio::test]
async fn a_run_nobody_answered_is_due_again_in_an_hour() {
    assert_eq!(down_for(3, false).await, (vec![3], Some(3)));
}

/// Down for two days and three hours, the host stopped and started every hour:
/// no turn is lost, and T is completed in the first hour they are up.
#[tokio::test]
async fn a_host_that_restarts_each_hour_loses_no_turn_to_providers_that_are_down() {
    assert_eq!(down_for(51, true).await, (vec![51], Some(51)));
}

/// A monitor stopped while its daily run waits for an answer, and another
/// started over the same open store: the run is taken up within the hour, not
/// when the lock of the one that was stopped is over, two days on.
#[tokio::test]
async fn a_monitor_stopped_in_its_daily_run_leaves_the_next_one_its_turn() {
    let s = failed(true).await;
    let clock = Clock::stopped();
    s.net.answers_nothing(true);
    let host = started(&s).await;
    clock.later(&s, 6 * MINUTE).await;
    assert_eq!(s.net.waiting(), 1, "in the middle of its run");
    host.stop().await.unwrap();
    s.net.answers_nothing(false);
    let next = started(&s).await;
    for _ in 0..5 {
        clock.later(&s, 15 * MINUTE).await;
    }
    assert_eq!(s.net.asked(&s.t), 1);
    assert_eq!(word(&s.store, &s.t).await, "completed");
    next.stop().await.unwrap();
}

/// The hours of the next 50 in which `host`, never stopped, asked for T's
/// proof; no run of its task failed or told of an error.
async fn left_up<S: MonitorStorage + 'static>(
    s: &Scene,
    clock: &Clock,
    host: Monitor<S, Mined>,
) -> Vec<u64> {
    assert_eq!(s.net.asked(&s.t), 0, "not at the start itself");
    let mut asked = Vec::new();
    for hour in 0..50 {
        let before = s.net.asked(&s.t);
        for _ in 0..4 {
            clock.later(s, 15 * MINUTE).await;
        }
        asked.extend((before..s.net.asked(&s.t)).map(|_| hour));
    }
    let health = host.health().await;
    for task in health.tasks.values() {
        assert_eq!(task.last_error, None);
        assert!(task.last_result.as_ref().unwrap().errors.is_empty());
    }
    host.stop().await.unwrap();
    asked
}

/// Never restarted, it asks soon after the start, then once a day.
#[tokio::test]
async fn a_host_that_stays_up_asks_once_a_day() {
    let s = failed(false).await;
    let clock = Clock::stopped();
    let host = started(&s).await;
    assert_eq!(left_up(&s, &clock, host).await, [0, 24, 48]);
}

/// Over a store that keeps no last run and takes no proof, as a remote one, the
/// task first runs a day after the start, hands over what it finds and tells of
/// no error.
#[tokio::test]
async fn over_a_store_that_takes_no_proof_the_task_waits_a_day_and_tells_no_error() {
    let s = failed(true).await;
    let store = Double::new(s.store.clone());
    store.as_a_remote_store.store(true, Ordering::SeqCst);
    let clock = Clock::stopped();
    let host = started_over(&s, store).await;
    assert_eq!(left_up(&s, &clock, host).await, [24, 48]);
    assert_eq!(word(&s.store, &s.t).await, "failed");
}
