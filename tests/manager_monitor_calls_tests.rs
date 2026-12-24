//! A monitor over a `WalletStorageManager` is one over its active store:
//! every method of `MonitorStorage` called on the manager reaches the
//! active store, and it alone, with its arguments, and the store's answer
//! comes back; and a "seen" status frame lifts a `sending` transaction
//! over the manager as over the store itself, and a rejection frame fails
//! no row over the store, the manager or a host's own type. In-memory stores and a
//! loopback event stream; nothing touches the network.
#![cfg(feature = "sqlite")]

#[path = "common/forwarding.rs"]
mod forwarding;
mod sync_support;

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use bsv_wallet_toolbox_rs::monitor::ArcadeEventsTask;
use bsv_wallet_toolbox_rs::services::cadence::OfferPace;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::{FindProvenTxReqsArgs, HeaderTrackerState, PurgeParams};
use bsv_wallet_toolbox_rs::{
    ArcadeMonitorConfig, Monitor, MonitorOptions, MonitorStorage, StorageSqlx, TaskConfig,
    WalletStorageManager, WalletStorageWriter,
};

use forwarding::Forwarding;
use sync_support::double::Double;
use sync_support::{exec, ALICE, BOB, DST, SRC};

/// The storage traits as this build compiled them.
const TRAITS: &str = include_str!("../src/storage/traits.rs");

/// The methods the source of `MonitorStorage` declares, in name order.
fn declared() -> Vec<&'static str> {
    let (_, body) = TRAITS
        .split_once("\npub trait MonitorStorage")
        .expect("the trait's head");
    let (body, _) = body.split_once("\n}").expect("the trait's end");
    let mut names: Vec<_> = body
        .lines()
        .filter_map(|line| {
            let line = line.trim_start();
            let rest = line
                .strip_prefix("async fn ")
                .or_else(|| line.strip_prefix("fn "))?;
            rest.split(['(', '<']).next()
        })
        .collect();
    names.sort_unstable();
    names
}

async fn local(sik: &str) -> StorageSqlx {
    let s = StorageSqlx::in_memory().await.unwrap();
    s.migrate(sik, sik).await.unwrap();
    s.make_available().await.unwrap();
    let (user, _) = s.find_or_insert_user(ALICE).await.unwrap();
    s.update_user_active_storage(user.user_id, SRC)
        .await
        .unwrap();
    s
}

fn taken(store: &Double) -> Vec<(String, String)> {
    std::mem::take(&mut *store.monitor_calls.lock().unwrap())
}

/// Calls each method on the manager. A method whose call did not arrive at
/// the active store alone, or whose answer is not that store's, goes to
/// `$missed`; the answer is the list of the methods called.
macro_rules! call_each {
    ($mgr:expr, $active:expr, $backup:expr, $missed:expr;
     $($method:ident($($arg:expr),*);)+) => {{
        $(
            let answer = MonitorStorage::$method($mgr, $($arg),*).await;
            let call = format!("{}{:?}", stringify!($method), ($($arg,)*));
            let on_active = taken($active);
            let on_backup = taken($backup);
            if on_active != [(call, format!("{answer:?}"))] || !on_backup.is_empty() {
                eprintln!(
                    "MISSED {}: the manager answered {answer:?}; the active took {on_active:?}, the backup {on_backup:?}",
                    stringify!($method)
                );
                $missed.push(stringify!($method));
            }
        )+
        vec![$(stringify!($method)),+]
    }};
}

/// One call of every method through the manager; the methods called, in
/// name order, and those that did not reach the active store.
async fn every_call(
    mgr: &WalletStorageManager,
    active: &Double,
    backup: &Double,
) -> (Vec<&'static str>, Vec<&'static str>) {
    let (txid, hash) = ("a1".repeat(32), "b2".repeat(32));
    let (txid, hash) = (txid.as_str(), hash.as_str());
    let competitors = ["c3".repeat(32), "d4".repeat(32)];
    let state = HeaderTrackerState {
        ring: vec![(7, hash.to_string())],
        ..Default::default()
    };
    let purge = PurgeParams {
        max_age_days: 14,
        purge_completed: true,
        purge_failed: false,
    };
    let age = Duration::from_secs(61);
    let mut missed = Vec::new();
    let mut called = call_each! { mgr, active, backup, missed;
        set_max_acceptable_proof_height(800_001);
        max_acceptable_proof_height();
        save_header_tracker_state(&state);
        load_header_tracker_state();
        find_every_proven_tx_req(FindProvenTxReqsArgs::default());
        find_proven_txs_by_block_hash(hash);
        find_proven_txs_in_heights(5, 9);
        demote_stale_proof(txid);
        announce_lost_proof(txid);
        note_lost_proof_refusal(txid, "a word");
        set_proven_tx_block_hash_if_empty(txid, hash);
        synchronize_transaction_statuses();
        send_waiting_transactions(age);
        abort_abandoned(age);
        un_fail();
        review_status();
        purge_data(purge.clone());
        compact_input_beefs();
        try_acquire_task_lock("a_task", "an_instance", age);
        release_task_lock("a_task", "an_instance");
        mark_transaction_seen_on_network(txid);
        mark_transaction_seen_on_network_by(txid, "a_provider");
        mark_transaction_rejected_by(txid, "a_provider", true);
        queue_competitor_proof_asks(txid, &competitors[..]);
        ingest_push_proof(txid, &[1u8, 2, 3][..], 800_000, hash);
        ask_for_proof_next(txid);
    };
    // The two that are no future. The pace is every store's, for whichever
    // is active next.
    called.push("set_offer_pace");
    let pace = OfferPace::default();
    mgr.set_offer_pace(pace).unwrap();
    let paced = vec![(format!("set_offer_pace{:?}", (pace,)), "Ok(())".to_string())];
    if taken(active) != paced || taken(backup) != paced {
        missed.push("set_offer_pace");
    }
    called.push("reask_is_due");
    let due = MonitorStorage::reask_is_due(mgr);
    let asked = vec![("reask_is_due()".to_string(), format!("Ok({due:?})"))];
    if taken(active) != asked || !taken(backup).is_empty() {
        missed.push("reask_is_due");
    }
    called.sort_unstable();
    (called, missed)
}

/// The list of calls above is held to the trait's own source: a method the
/// trait gains fails here until it is called above, and called above it
/// fails until the manager passes it on.
#[tokio::test]
async fn every_monitor_call_reaches_the_active_store() {
    let a = Arc::new(Double::new(local(SRC).await));
    let b = Arc::new(Double::new(local(DST).await));
    let mgr = WalletStorageManager::new(
        ALICE.to_string(),
        Some(a.clone() as Arc<dyn MonitorStorage>),
        Some(vec![b.clone() as Arc<dyn MonitorStorage>]),
    );
    mgr.make_available().await.unwrap();

    let (called, missed) = every_call(&mgr, &a, &b).await;
    assert_eq!(called, declared(), "the calls here are not the trait's");
    assert!(missed.is_empty(), "not passed to the active: {missed:?}");

    // The active moves: so does every call.
    mgr.set_active(DST).await.unwrap();
    taken(&a);
    taken(&b);
    let (_, missed) = every_call(&mgr, &b, &a).await;
    assert!(
        missed.is_empty(),
        "not passed to the new active: {missed:?}"
    );
}

/// The statuses of `txid`: its request's and its transaction's.
async fn statuses(s: &StorageSqlx, txid: &str) -> (String, String) {
    ::sqlx::query_as(
        "SELECT r.status, t.status FROM proven_tx_reqs r \
         JOIN transactions t ON t.txid = r.txid WHERE r.txid = ?",
    )
    .bind(txid)
    .fetch_one(s.pool())
    .await
    .unwrap()
}

/// A transaction user `user` sent, its request with it at the first call.
async fn sent(store: &StorageSqlx, user: i64, txid: &str) {
    let now = "'2026-01-01 00:00:00'";
    exec(store, &format!("INSERT OR IGNORE INTO proven_tx_reqs (txid,status,attempts,history,notified,notify,raw_tx,created_at,updated_at) VALUES ('{txid}','sending',0,'{{}}',0,'{{}}',X'01000000',{now},{now})")).await;
    exec(store, &format!("INSERT INTO transactions (user_id,txid,status,reference,description,satoshis,version,lock_time,raw_tx,is_outgoing,created_at,updated_at) VALUES ({user},'{txid}','sending','sent-{user}','a sent payment',-500,1,0,X'01000000',1,{now},{now})")).await;
}

/// Runs a monitor over `storage` whose event stream carries one
/// `SEEN_ON_NETWORK` frame for a transaction `store` holds as `sending`;
/// the statuses once the frame is taken, or after ten seconds.
async fn after_a_seen_frame<S: MonitorStorage + 'static>(
    storage: Arc<S>,
    store: &StorageSqlx,
) -> (String, String) {
    let txid = "e5".repeat(32);
    sent(store, 1, &txid).await;

    let mut server = mockito::Server::new_async().await;
    let _events = server
        .mock("GET", "/events")
        .match_query(mockito::Matcher::Any)
        .with_header("content-type", "text/event-stream")
        .with_body(format!(
            "id: 1\nevent: status\ndata: {{\"txid\":\"{txid}\",\"txStatus\":\"SEEN_ON_NETWORK\"}}\n\n"
        ))
        .create_async()
        .await;

    // The event stream is the only task, so nothing else lifts the rows.
    let mut options = MonitorOptions {
        arcade: Some(ArcadeMonitorConfig {
            url: server.url(),
            callback_token: "token".to_string(),
        }),
        ..Default::default()
    };
    let tasks = &mut options.tasks;
    for task in [
        &mut tasks.check_for_proofs,
        &mut tasks.send_waiting,
        &mut tasks.fail_abandoned,
        &mut tasks.unfail,
        &mut tasks.clock,
        &mut tasks.new_header,
        &mut tasks.reorg,
        &mut tasks.check_no_sends,
        &mut tasks.review_status,
        &mut tasks.review_proven_txs,
        &mut tasks.purge,
        &mut tasks.compact_beef,
        &mut tasks.monitor_call_history,
        &mut tasks.sync_when_idle,
    ] {
        *task = TaskConfig::disabled();
    }
    let services = Arc::new(MockWalletServices::builder().build());
    let monitor = Monitor::with_options(storage, services, options);
    monitor.start().await.unwrap();
    for _ in 0..200 {
        if statuses(store, &txid).await.1 != "sending" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    monitor.stop().await.unwrap();
    statuses(store, &txid).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seen_frame_is_taken_over_a_manager_as_over_the_store() {
    let lifted = ("unmined".to_string(), "unproven".to_string());

    let store = Arc::new(local(SRC).await);
    let over_store = after_a_seen_frame(store.clone(), &store).await;
    assert_eq!(over_store, lifted, "over the store itself");

    let store = Arc::new(local(SRC).await);
    let mgr = WalletStorageManager::new(
        ALICE.to_string(),
        Some(store.clone() as Arc<dyn MonitorStorage>),
        None,
    );
    mgr.make_available().await.unwrap();
    let over_manager = after_a_seen_frame(Arc::new(mgr), &store).await;
    assert_eq!(over_manager, lifted, "over the manager");
}

/// Hands `storage` a rejection frame, then a double-spend frame, for a
/// transaction two users of `store` sent. Every status stays as it was;
/// the answer is how many refusals the request's history notes.
async fn after_rejection_frames<S: MonitorStorage + 'static>(
    storage: Arc<S>,
    store: &StorageSqlx,
) -> usize {
    let txid = "f6".repeat(32);
    let (bob, _) = store.find_or_insert_user(BOB).await.unwrap();
    sent(store, 1, &txid).await;
    sent(store, bob.user_id, &txid).await;

    for word in ["REJECTED", "DOUBLE_SPEND_ATTEMPTED"] {
        let changed = ArcadeEventsTask::apply_status_event(
            storage.as_ref(),
            &txid,
            word,
            &AtomicBool::new(false),
        )
        .await
        .unwrap();
        assert!(!changed, "{word} answered a change");
    }

    let rows: Vec<String> = ::sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(&txid)
        .fetch_all(store.pool())
        .await
        .unwrap();
    assert_eq!(rows, ["sending", "sending"]);
    let (request, history): (String, String) =
        ::sqlx::query_as("SELECT status, history FROM proven_tx_reqs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(request, "sending");
    history.matches("broadcasterRefusalHint").count()
}

/// A rejection frame fails no row: the store notes it on the request, over
/// a manager too; a type that takes the trait's default does nothing.
#[tokio::test]
async fn a_rejection_frame_fails_no_row() {
    let store = Arc::new(local(SRC).await);
    let noted = after_rejection_frames(store.clone(), &store).await;
    assert_eq!(noted, 2, "over the store itself");

    let store = Arc::new(local(SRC).await);
    let mgr = WalletStorageManager::new(
        ALICE.to_string(),
        Some(store.clone() as Arc<dyn MonitorStorage>),
        None,
    );
    mgr.make_available().await.unwrap();
    let noted = after_rejection_frames(Arc::new(mgr), &store).await;
    assert_eq!(noted, 2, "over the manager");

    let store = local(SRC).await;
    let host = Forwarding {
        inner: store.clone(),
        internalized: Default::default(),
    };
    let noted = after_rejection_frames(Arc::new(host), &store).await;
    assert_eq!(noted, 0, "over the trait's default");
}
