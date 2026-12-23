//! The no-sends task over the SQLite store on a clock the test moves: which
//! requests a run asks about, one-shot or not.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;
#[cfg(feature = "remote")]
use std::sync::{atomic::AtomicU32, Mutex};

#[cfg(feature = "remote")]
use bsv_rs::wallet::ProtoWallet;
use chrono::{DateTime, Duration, Utc};
#[cfg(feature = "remote")]
use serde_json::{json, Value};
#[cfg(feature = "remote")]
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
#[cfg(feature = "remote")]
use tokio::net::{TcpListener, TcpStream};
#[cfg(feature = "remote")]
use tokio::sync::Barrier;

use super::super::MonitorTask;
use super::CheckNoSendsTask;
use crate::monitor::config::TasksConfig;
use crate::monitor::{Monitor, MonitorOptions, TaskConfig};
use crate::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use crate::services::traits::{merkle_path_note, NOTE_REFUTED};
use crate::services::GetMerklePathResult;
#[cfg(feature = "remote")]
use crate::storage::client::StorageClient;
use crate::storage::{MonitorStorage, NoSendAsk, StorageSqlx, WalletStorageWriter};

thread_local! {
    /// How far the task's clock runs ahead (a test runs on one thread).
    static AHEAD: Cell<Duration> = const { Cell::new(Duration::zero()) };
    /// The one time the task's clock reads, where set.
    static STOPPED: Cell<Option<DateTime<Utc>>> = const { Cell::new(None) };
    /// The asks a pass has time for, as a provider's pace sets it.
    pub(super) static ASKS_A_PASS: Cell<usize> = const { Cell::new(usize::MAX) };
}

/// The task's clock.
pub(super) fn now() -> DateTime<Utc> {
    STOPPED.get().unwrap_or_else(|| Utc::now() + AHEAD.get())
}

const TIP: u32 = 880_000;
const HOUR: i64 = 60;
const DAY: i64 = 24 * HOUR;
/// The mixed ages, in minutes, of the hour's fifty requests, ten of each.
const AGES: [i64; 5] = [2, 30, 5 * HOUR, 3 * DAY, 30 * DAY];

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
    let store = store((0..50).map(|n| AGES[n / 10])).await;
    let services = Arc::new(MockWalletServices::new());

    for minute in 0..60 {
        AHEAD.set(Duration::minutes(minute));
        let height = TIP + minute as u32 / 10;
        store.set_max_acceptable_proof_height(height).await.unwrap();
        monitor(&store, &services).run_once().await.unwrap();
    }

    assert_only_the_due_were_asked(&services);
}

/// The hour's asks, of [`AGES`]' requests, ten of each age.
fn assert_only_the_due_were_asked(services: &MockWalletServices) {
    let asks = asks(services);
    let of_age = |age: usize| -> Vec<usize> {
        (age * 10..age * 10 + 10)
            .map(|n| asks.get(&txid(n)).copied().unwrap_or(0))
            .collect()
    };
    assert_eq!(asks.values().sum::<usize>(), 120, "the asks of the hour");
    assert_eq!(of_age(0), [6; 10], "each block from its fifth minute");
    assert_eq!(of_age(1), [3; 10], "each block until it is an hour old");
    for (age, minutes) in AGES.iter().enumerate().skip(2) {
        assert_eq!(of_age(age), [1; 10], "{minutes} minutes old");
    }
}

/// A remote store of `nosend` requests: the rows it answers, page by page as
/// it is asked, and how often each method was called.
#[cfg(feature = "remote")]
struct Remote {
    rows: Mutex<Vec<Value>>,
    called: Mutex<HashMap<String, usize>>,
    /// Where set, the runs that must have read the first page before any is
    /// answered a later one.
    meet: Option<Barrier>,
}

#[cfg(feature = "remote")]
impl Remote {
    /// A server of one request made each of `ages` minutes ago, holding
    /// `last` where given, and a client of it.
    async fn serve(
        ages: impl IntoIterator<Item = i64>,
        last: Option<&NoSendAsk>,
        meet: Option<Barrier>,
    ) -> (Arc<Self>, Arc<StorageClient<ProtoWallet>>) {
        let history = last.map_or(json!({"notes": []}), |last| json!({"noSendAsk": last}));
        let rows = ages.into_iter().enumerate().map(|(n, minutes)| {
            let made = Utc::now() - Duration::minutes(minutes);
            json!({
                "provenTxReqId": n + 1, "txid": txid(n), "status": "nosend",
                "history": history.to_string(), "createdAt": made, "updatedAt": made
            })
        });
        let remote = Arc::new(Self {
            rows: Mutex::new(rows.collect()),
            called: Mutex::default(),
            meet,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = remote.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(server.clone().answer(stream));
            }
        });
        let wallet = ProtoWallet::new(Some(bsv_rs::primitives::PrivateKey::random()));
        let client = StorageClient::new_unauthenticated(wallet, url);
        (remote, Arc::new(client))
    }

    async fn answer(self: Arc<Self>, stream: TcpStream) {
        let mut stream = BufReader::new(stream);
        let mut length = 0;
        loop {
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            let line = line.trim().to_ascii_lowercase();
            if let Some(value) = line.strip_prefix("content-length:") {
                length = value.trim().parse().unwrap();
            }
            if line.is_empty() {
                break;
            }
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        let method = body["method"].as_str().unwrap().to_string();
        *self.called.lock().unwrap().entry(method).or_default() += 1;
        let paged = &body["params"][0]["paged"];
        let (offset, limit) = (paged["offset"].as_u64(), paged["limit"].as_u64());
        if let (Some(1..), Some(meet)) = (offset, &self.meet) {
            meet.wait().await;
        }
        let reply = {
            let rows = self.rows.lock().unwrap();
            let page = rows.iter().skip(offset.unwrap() as usize);
            let page: Vec<_> = page.take(limit.unwrap() as usize).collect();
            json!({"jsonrpc": "2.0", "id": body["id"], "result": page}).to_string()
        };
        let head = "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length:";
        let reply = format!("{head} {}\r\n\r\n{reply}", reply.len());
        stream.write_all(reply.as_bytes()).await.unwrap();
    }
}

/// A new task on `client` at the processed `height`, as a one-shot run is.
#[cfg(feature = "remote")]
fn one_shot(
    client: &Arc<StorageClient<ProtoWallet>>,
    services: &Arc<MockWalletServices>,
    height: u32,
) -> CheckNoSendsTask<StorageClient<ProtoWallet>, MockWalletServices> {
    let height = Arc::new(AtomicU32::new(height));
    CheckNoSendsTask::with_processed_height(client.clone(), services.clone(), height)
}

/// The same hour over a remote store: each run is a new task on the one
/// `StorageClient`, which keeps the last asks itself and sends none of them.
/// The server is asked for the requests and for nothing else.
#[cfg(feature = "remote")]
#[tokio::test]
async fn an_hour_of_one_shot_runs_over_a_remote_store_asks_only_what_is_due() {
    let ages = (0..50).map(|n| AGES[n / 10]);
    let (remote, client) = Remote::serve(ages, None, None).await;
    let services = Arc::new(MockWalletServices::new());

    for minute in 0..60 {
        AHEAD.set(Duration::minutes(minute));
        let height = TIP + minute as u32 / 10;
        one_shot(&client, &services, height).run().await.unwrap();
    }

    let called = remote.called.lock().unwrap().clone();
    assert_eq!(called, HashMap::from([("findProvenTxReqs".into(), 60)]));
    assert_only_the_due_were_asked(&services);
}

/// 10,500 due requests over a remote store at 166 asks a pass: each is asked
/// about once within the 64 passes that takes, and the client holds no ask
/// of a request the store has no more.
#[cfg(feature = "remote")]
#[tokio::test]
async fn every_request_of_a_large_remote_store_is_asked_about() {
    const REQUESTS: usize = 10_500;
    ASKS_A_PASS.set(166);
    let (remote, client) = Remote::serve([30 * DAY; REQUESTS], None, None).await;
    let services = Arc::new(MockWalletServices::new());

    for _ in 0..REQUESTS.div_ceil(166) {
        one_shot(&client, &services, TIP).run().await.unwrap();
    }

    assert_eq!(asks(&services).len(), REQUESTS, "all are asked about");
    assert_eq!(services.call_count("get_merkle_path"), REQUESTS, "once");
    assert_eq!(client.no_send_asks_kept(), REQUESTS);
    remote.rows.lock().unwrap().truncate(250);
    one_shot(&client, &services, TIP).run().await.unwrap();
    assert_eq!(client.no_send_asks_kept(), 250, "those the store has left");
    assert_eq!(services.call_count("get_merkle_path"), REQUESTS, "once");
}

/// Two runs at once over a remote store ask once, whatever the clocks say:
/// one claims each request, also where the ask both read is later than now
/// (the clock was set back, or the server's is ahead) or is of this instant.
#[cfg(feature = "remote")]
#[tokio::test]
async fn two_runs_at_once_over_a_remote_store_ask_once() {
    const REQUESTS: usize = 150; // two pages
    let now = Utc::now();
    STOPPED.set(Some(now));
    let last = |ahead| NoSendAsk {
        at: now + ahead,
        height: TIP - 1,
        answered: true,
    };
    let mut asked = Vec::new();
    for (clock, clients, servers) in [
        ("no last ask", None, None),
        ("set back", Some(last(Duration::hours(1))), None),
        ("the server's ahead", None, Some(last(Duration::hours(1)))),
        ("one tick", Some(last(Duration::zero())), None),
    ] {
        // Both have read the first page before either has read the second.
        let meet = Some(Barrier::new(2));
        let ages = [30; REQUESTS];
        let (_remote, client) = Remote::serve(ages, servers.as_ref(), meet).await;
        for n in 0..REQUESTS {
            if let Some(last) = &clients {
                let kept = client.note_no_send_ask(&txid(n), None, last).await;
                assert_eq!(kept.unwrap(), Some(true));
            }
        }
        let services = Arc::new(MockWalletServices::new());
        let (one, other) = (
            one_shot(&client, &services, TIP),
            one_shot(&client, &services, TIP),
        );

        let (one, other) = tokio::join!(one.run(), other.run());

        one.unwrap();
        other.unwrap();
        let calls = services.call_count("get_merkle_path");
        asked.push((clock, asks(&services).len(), calls));
    }
    let once = |clock| (clock, REQUESTS, REQUESTS);
    let clocks = ["no last ask", "set back", "the server's ahead", "one tick"];
    assert_eq!(asked, clocks.map(once));
}

/// A request that is no longer `nosend` takes no note, and the caller is told
/// so: whatever else is written of it, its history stays.
#[tokio::test]
async fn a_request_that_is_no_longer_nosend_takes_no_note() {
    let ask = NoSendAsk {
        at: Utc::now(),
        height: TIP,
        answered: false,
    };
    let mut kept = Vec::new();
    let words = ["nosend", "unsent", "unmined", "completed", "invalid"];
    for word in words {
        let store = store([30 * DAY]).await;
        sqlx::query("UPDATE proven_tx_reqs SET status = ?")
            .bind(word)
            .execute(store.writer())
            .await
            .unwrap();
        let answer = store.note_no_send_ask(&txid(0), None, &ask).await.unwrap();
        let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs")
            .fetch_one(store.pool())
            .await
            .unwrap();
        kept.push((word, answer, NoSendAsk::of(&history).is_some()));
    }
    let want = words.map(|word| (word, Some(word == "nosend"), word == "nosend"));
    assert_eq!(kept, want);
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

/// An ask in which any provider failed, or served a proof the headers refute,
/// is a failed one and is made again after an hour, whatever the others say
/// and in whichever order. "Not found" from every provider is an answer.
#[tokio::test]
async fn a_failure_or_a_refuted_proof_beside_a_not_found_is_a_failed_ask() {
    const NOT_FOUND: &str = "getMerklePathNotFound";
    const FAILED: &str = "getMerklePathBadStatus";
    let again = [1, 1, 2, 2];
    for (says, error, want) in [
        (vec![FAILED, NOT_FOUND], None, again),
        (vec![NOTE_REFUTED, NOT_FOUND], None, again),
        (vec![NOT_FOUND, NOTE_REFUTED, NOT_FOUND], None, again),
        // The services give the last provider's refusal as the error too.
        (vec![NOT_FOUND, NOTE_REFUTED], None, again),
        (vec![NOT_FOUND, NOTE_REFUTED], Some("invalid proof"), again),
        (vec![NOT_FOUND, NOT_FOUND], None, [1; 4]),
    ] {
        let store = store([30 * DAY]).await;
        let notes = says.iter().enumerate();
        let found = GetMerklePathResult {
            name: Some("Services".into()),
            merkle_path: None,
            header: None,
            error: error.map(String::from),
            notes: notes
                .map(|(n, what)| merkle_path_note(&format!("provider {n}"), what, None))
                .collect(),
        };
        let services = Arc::new(
            MockWalletServices::builder()
                .get_merkle_path_response(MockResponse::Success(found))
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
        assert_eq!(asked, want, "{says:?}, error {error:?}");
    }
}

/// 1,000 due requests at 166 asks a pass, a pass each two minutes and a block
/// each ten: all are asked about within seven passes, whatever their age.
#[tokio::test]
async fn a_thousand_requests_are_all_asked_within_seven_passes() {
    ASKS_A_PASS.set(166);
    let mut asked = Vec::new();
    for age in [10, 5 * HOUR, 3 * DAY, 30 * DAY] {
        let store = store([age; 1000]).await;
        let services = Arc::new(MockWalletServices::new());
        let task = CheckNoSendsTask::new(store.clone(), services.clone());
        for pass in 0..7 {
            AHEAD.set(Duration::minutes(2 * pass));
            let height = TIP + pass as u32 / 5;
            store.set_max_acceptable_proof_height(height).await.unwrap();
            task.run().await.unwrap();
        }
        asked.push(asks(&services).len());
    }
    assert_eq!(asked, [1000; 4]);
}

/// A pass begins with the never asked, then the longest since its last ask.
#[tokio::test]
async fn the_longest_waiting_are_asked_first() {
    let store = store([5 * HOUR; 4]).await;
    let services = Arc::new(MockWalletServices::new());
    for (n, hours) in [(0, 2), (1, 4), (3, 3)] {
        let at = (Utc::now() - Duration::hours(hours)).to_rfc3339();
        let ask = serde_json::json!({"noSendAsk": {"at": at, "height": 1, "answered": true}});
        sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
            .bind(ask.to_string())
            .bind(txid(n))
            .execute(store.writer())
            .await
            .unwrap();
    }

    CheckNoSendsTask::new(store, services.clone())
        .run()
        .await
        .unwrap();

    let history = services.call_history();
    let order: Vec<_> = history.iter().map(|call| call.args[0].clone()).collect();
    assert_eq!(order, [2, 1, 3, 0].map(txid));
}

/// Two one-shot runs at the same time on clones of one store.
#[tokio::test]
async fn two_runs_at_once_ask_once() {
    let store = store([30 * DAY; 50]).await;
    let clone = Arc::new((*store).clone());
    let services = Arc::new(MockWalletServices::new());
    let (one, other) = (monitor(&store, &services), monitor(&clone, &services));

    let (one, other) = tokio::join!(one.run_once(), other.run_once());

    one.unwrap();
    other.unwrap();
    assert_eq!(asks(&services).len(), 50);
    assert_eq!(services.call_count("get_merkle_path"), 50);
}
