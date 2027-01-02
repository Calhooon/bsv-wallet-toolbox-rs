//! A payment of the wallet's own whose record holds a word of a service that
//! the settings no longer name: what the passes, `abortAction`,
//! `sent_standing` and a host's calls each do of it, recorded as it is.
//!
//! The crate's own `Services` in the classic mode over recorded answers
//! (`common/real_ladder.rs`). A is GorillaPool, which the settings may name
//! or not; B is every other service a post goes to (TAAL, Bitails,
//! `WhatsOnChain`), each of which refuses by a stated rule and keeps nothing.
//! Every status source answers that it does not know the payment. Time is the
//! store's stamps moved back, an hour a step.

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/real_ladder.rs"]
mod real_ladder;
#[path = "common/sendwith_seed.rs"]
mod seed;
#[path = "common/with_and_without.rs"]
mod with_and_without;

use std::collections::BTreeSet;
use std::fmt::{Debug, Display};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::MockChainTracker;
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::benchmark_support::{LoopbackAnswer as Answer, LoopbackTable};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::{Chain, Services, ServicesOptions, WalletServices};
use bsv_wallet_toolbox_rs::storage::broadcast::{classify_broadcast_results, BroadcastOutcome};
use bsv_wallet_toolbox_rs::storage::entities::ProvenTxReqStatus;
use bsv_wallet_toolbox_rs::storage::{
    AuthId, MonitorStorage, PurgeParams, RequestSyncChunkArgs, SyncOffset,
};
use bsv_wallet_toolbox_rs::{
    HeardWord, PoisonReport, Result, SentState, StorageSqlx, Wallet, WalletStorageProvider,
    WalletStorageReader, WalletStorageSync, WalletStorageWriter,
};
use real_ladder::{
    all_as_told, bundle_of, pay, payment, post_path, posts, recorded, status_of, Mode, Payment,
    Says, BITAILS, FREED, GORILLA, HELD, ORIGIN, TAAL, WOC,
};
use serde_json::json;

const B: [&str; 3] = [TAAL, BITAILS, WOC];
const LADDER: (Mode, PostBeefMode) = (Mode::Classic, PostBeefMode::PromiseAll);

/// What A answers a post.
#[derive(Clone, Copy, Debug)]
enum A {
    /// The settings name no A.
    Out,
    Fails503,
    Silent,
    /// A word of another transaction.
    OfAnother,
    /// 465, which names no transaction.
    Refuses,
}
const NOT_KNOWN: [A; 3] = [A::Fails503, A::Silent, A::OfAnother];

/// The services as the settings build them, with A or without.
#[allow(deprecated)] // the classic mode is named by its deprecated option
fn settings(a: A, txid: &str) -> (Services, Arc<LoopbackTable>) {
    let table = LoopbackTable::new();
    for host in B {
        let refusal = recorded(host, Says::ScriptFails, txid);
        table.on("POST", host, post_path(host), refusal);
    }
    let other = "ab".repeat(32);
    let of_a = match a {
        A::Out | A::Silent => Answer::SendFault,
        A::Fails503 => Answer::status(503, "Service Unavailable"),
        A::OfAnother => Answer::json(
            200,
            &json!({ "txid": other, "txStatus": "SEEN_ON_NETWORK" }),
        ),
        A::Refuses => recorded(GORILLA, Says::Refuses, txid),
    };
    table.on("POST", GORILLA, post_path(GORILLA), of_a);
    for host in [TAAL, GORILLA] {
        table.on("GET", host, "/v1/tx/*", Answer::status(404, ""));
    }
    table.on("GET", BITAILS, "/tx/*", Answer::status(404, ""));
    let unknown = Answer::json(200, &json!([{ "txid": txid, "error": "unknown" }]));
    table.on("POST", WOC, "/v1/bsv/main/txs/status", unknown);
    let key = format!("removed-{}", PrivateKey::random().to_hex());
    let mut options = ServicesOptions::mainnet()
        .with_woc_api_key(&key)
        .with_bitails_api_key(&key)
        .without_bananablocks()
        .with_classic_arc(format!("http://{TAAL}"), None);
    if !matches!(a, A::Out) {
        options = options.with_gorillapool(format!("http://{GORILLA}"), None);
    }
    let mut services = table
        .building(|| Services::with_options(Chain::Main, options))
        .unwrap();
    services.post_beef_mode = LADDER.1;
    (services, table)
}

/// Another process over the store as it is: a file opened anew, and a wallet
/// built with `services`. Nothing that was in memory is there.
async fn restarted(
    p: &mut Payment,
    services: Services,
) -> (tempfile::TempDir, Wallet<StorageSqlx, Services>) {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("store.db");
    let path = path.to_str().unwrap();
    sqlx::query("VACUUM INTO ?")
        .bind(format!("file:{path}?mode=rwc"))
        .execute(p.store.writer())
        .await
        .unwrap();
    p.store = StorageSqlx::open(path).await.unwrap();
    p.store.make_available().await.unwrap();
    let wallet = Wallet::new(Some(p.root.clone()), p.store.clone(), services)
        .await
        .unwrap();
    headers(&p.store).await;
    (folder, wallet)
}

async fn headers(store: &StorageSqlx) {
    let headers = MockChainTracker::always_valid(800_000);
    store.set_chain_tracker(Arc::new(headers)).await;
}

/// An hour passes: every stamp a pass reads is an hour older.
async fn an_hour_passes(store: &StorageSqlx) {
    let older = |c: &str| format!("strftime('%Y-%m-%dT%H:%M:%f', {c}, '-1 hours')||'+00:00'");
    let mut statements = Vec::new();
    for table in ["transactions", "outputs", "proven_tx_reqs"] {
        let (made, moved) = (older("created_at"), older("updated_at"));
        statements.push(format!(
            "UPDATE {table} SET created_at = {made}, updated_at = {moved}"
        ));
    }
    let kept = [
        "offers.lastAt",
        "offers.triedAt",
        "offers.endAskedAt",
        "reasks.lastAt",
        "reasks.triedAt",
    ];
    let kept = kept.map(|at| format!("'$.{at}', {}", older(&format!("history ->> '$.{at}'"))));
    statements.push(format!(
        "UPDATE proven_tx_reqs SET history = json_replace(history, {})",
        kept.join(", ")
    ));
    statements.push(format!(
        "UPDATE monitor_state SET updated_at = {} WHERE key = 'broadcasters_silent'",
        older("updated_at")
    ));
    statements
        .push("UPDATE broadcast_seen SET seen_at = datetime(seen_at, '-1 hours')".to_string());
    for statement in statements {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(store.writer())
            .await
            .unwrap();
    }
}

/// The Monitor's passes over what waits, each once, a block later.
async fn passes(store: &StorageSqlx, auth: &AuthId, hour: u32) {
    store
        .set_max_acceptable_proof_height(800_000 + 6 * hour)
        .await
        .unwrap();
    store
        .send_waiting_transactions(Duration::from_secs(1))
        .await
        .unwrap();
    store.synchronize_transaction_statuses().await.unwrap();
    store.un_fail().await.unwrap();
    MonitorStorage::review_status(store).await.unwrap();
    WalletStorageWriter::review_status(store, auth, chrono::Utc::now())
        .await
        .unwrap();
    store
        .abort_abandoned(Duration::from_secs(300))
        .await
        .unwrap();
}

/// What every service asked for a post of P is asked while the settings name
/// no A: the three posts, and the two status reads that follow them.
const ASKED: &str = "POST http://taal.test/v1/tx, POST https://api.bitails.io/tx/broadcast/multi, \
    POST https://api.whatsonchain.com/v1/bsv/main/tx/raw, \
    POST https://api.whatsonchain.com/v1/bsv/main/txs/status, GET https://api.bitails.io/tx/P";
/// The record while A's holding is not known: reported, B keeping nothing.
const A_NOT_KNOWN: &str = "dirty false; Bitails serviceError (keeps nothing), \
    WoC serviceError (keeps nothing), arcGorillaPool serviceError (not known), \
    arcTaal 465 (keeps nothing)";
/// The record once A refused too.
const NOBODY_HOLDS: &str = "dirty false; Bitails serviceError (keeps nothing), \
    WoC serviceError (keeps nothing), arcGorillaPool 465 (keeps nothing), \
    arcTaal 465 (keeps nothing)";
const WAIT_FOR_A: &str = r#"Trying, Wait, {"mayBeHeld":{"by":["GorillaPool"]}}"#;
const WAIT_FOR_NOBODY: &str = r#"Trying, Wait, {"mayBeHeld":{"by":[]}}"#;
const MAY_ABORT: &str = "Trying, Abort, null";
const WAITS: &str = "sending/unsent, coin held";

/// The record: `dirty` or not, and each service's last word, `held` but where
/// it keeps nothing.
async fn record(p: &Payment) -> String {
    let read = p.read().await;
    let words = read.answers.iter().map(|a| {
        let holds = if a.keeps_nothing {
            "keeps nothing"
        } else {
            "not known"
        };
        format!(
            "{} {} ({holds})",
            a.broadcaster,
            a.answer.as_deref().unwrap_or("silent")
        )
    });
    let words: Vec<_> = words.collect();
    format!("dirty {}; {}", read.unreported, words.join(", "))
}

/// What `sent_standing` answers: the state, `may`, `because`.
async fn standing(p: &Payment) -> String {
    let read = p
        .store
        .sent_standing(&p.auth, &p.txid)
        .await
        .unwrap()
        .unwrap();
    let state = match &read.state {
        SentState::Ended(end) => format!("Ended {:?}", end.cause),
        state => format!("{state:?}"),
    };
    let because = json!(read.because);
    format!("{state}, {:?}, {because}", read.may)
}

/// Each service's last word and first refusal, as `sent_standing` has them;
/// none took it and no post is out.
async fn words(p: &Payment) -> Vec<String> {
    let read = p
        .store
        .sent_standing(&p.auth, &p.txid)
        .await
        .unwrap()
        .unwrap();
    let kind = |word: &Option<HeardWord>| match word {
        Some(word) => format!("{:?}", word.kind),
        None => "none".to_string(),
    };
    let services = read.services.iter().map(|s| {
        assert!(s.last_take.is_none() && !s.out);
        let (last, refused) = (kind(&s.last), kind(&s.first_refusal));
        format!("{}: last {last}, first refusal {refused}", s.service)
    });
    services.collect()
}

/// The payment's words in the store and its coin.
async fn row(p: &Payment) -> String {
    let (row, request) = status_of(p).await;
    let free: bool = sqlx::query_scalar(
        "SELECT spendable = 1 AND spent_by IS NULL FROM outputs WHERE output_id = ?",
    )
    .bind(p.coins[0])
    .fetch_one(p.store.pool())
    .await
    .unwrap();
    format!(
        "{row}/{request}, coin {}",
        if free { "free" } else { "held" }
    )
}

/// One post of P alone by the send-waiting pass, A answering `a`.
async fn posted(a: A) -> Payment {
    let p = payment(LADDER, true, &|_| Says::Silent).await;
    let (services, table) = settings(a, &p.txid);
    p.posted_through(services, &table).await;
    p
}

/// What a run of hours showed.
#[derive(Debug, Default)]
struct Run {
    /// The hours in which it was posted.
    hours: Vec<u32>,
    /// What was asked in an hour, in order.
    asked: BTreeSet<String>,
    /// The record after each hour with a request.
    records: BTreeSet<String>,
    posts: usize,
    reads: usize,
    /// What each day ends with.
    days: BTreeSet<String>,
}

/// The passes over `hours`, each an hour after the last, answered by `table`.
async fn run(p: &Payment, table: &LoopbackTable, hours: RangeInclusive<u32>) -> Run {
    let mut seen = Run::default();
    for hour in hours {
        let (asked, posted) = (table.requests().len(), posts(table));
        an_hour_passes(&p.store).await;
        passes(&p.store, &p.auth, hour).await;
        let new = table.requests().split_off(asked);
        if !new.is_empty() {
            seen.records.insert(record(p).await);
            let posted = posts(table) - posted;
            if posted > 0 {
                seen.hours.push(hour);
            }
            seen.posts += posted;
            seen.reads += new.len() - posted;
            let new = new.iter().map(|asked| asked.replace(&p.txid, "P"));
            seen.asked.insert(new.collect::<Vec<_>>().join(", "));
        }
        if hour % 24 == 0 {
            let (row, standing) = (row(p).await, standing(p).await);
            let abort = p.abort().await.0;
            seen.days
                .insert(format!("{row}; {standing}; abort {abort}"));
        }
    }
    seen
}

fn one(text: &str) -> BTreeSet<String> {
    BTreeSet::from([text.to_string()])
}

/// What `abortAction` says where A's word was `a`.
fn abort_refused(a: A) -> String {
    let why = match a {
        A::OfAnother => {
            "has a recorded acceptance (acceptance in the request's post history); \
             only a transaction never accepted can be retired"
        }
        _ => {
            "was handed to arcGorillaPool, which answered 'serviceError'; \
             only a transaction every broadcaster keeps nothing of can be aborted"
        }
    };
    format!("Invalid transaction status: cannot abort action: transaction P {why}")
}

/// What the host's retire says there.
fn retire_refused(a: A) -> String {
    let told = abort_refused(a).replace("abort action", "retire transaction");
    told.replace("can be aborted", "can be retired")
}

/// What `abortAction` says, of a payment it refuses.
async fn refusal(p: &Payment) -> String {
    let args = AbortActionArgs {
        reference: p.txid.clone(),
    };
    let refused = p.store.abort_action(&p.auth, args).await.unwrap_err();
    refused.to_string().replace(&p.txid, "P")
}

fn said<T: Debug, E: Display>(answer: std::result::Result<T, E>) -> String {
    match answer {
        Ok(done) => format!("{done:?}"),
        Err(refused) => refused.to_string(),
    }
}

/// A chain's retire: its outcome, and why each one left was left.
fn chain(answer: Result<PoisonReport>) -> String {
    let report = answer.unwrap();
    let left = report.left.iter().map(|left| left.why.as_str());
    let (outcome, left) = (report.outcome, left.collect::<Vec<_>>().join(", "));
    format!("{outcome:?}: {left}")
}

/// A new store that a sync has brought everything of the payment's.
async fn synced(p: &Payment) -> StorageSqlx {
    let other = StorageSqlx::in_memory().await.unwrap();
    other.migrate("other", &"1".repeat(64)).await.unwrap();
    other.make_available().await.unwrap();
    headers(&other).await;
    let (user, _) = other
        .find_or_insert_user(&p.auth.identity_key)
        .await
        .unwrap();
    assert_eq!(Some(user.user_id), p.auth.user_id);
    sync(&p.store, &other, &p.auth.identity_key).await;
    other.set_services(Arc::new(settings(A::Out, &p.txid).0));
    other
}

async fn spent_by(store: &StorageSqlx, txid: &str) -> Vec<i64> {
    let coins = "SELECT o.output_id FROM outputs o \
                 JOIN transactions t ON t.transaction_id = o.spent_by WHERE t.txid = ?";
    let coins = sqlx::query_scalar(coins).bind(txid);
    coins.fetch_all(store.pool()).await.unwrap()
}

/// What the call named `door` answers of P, whose txid reads `P`.
async fn through(
    door: &str,
    p: &mut Payment,
    wallet: &Wallet<StorageSqlx, Services>,
    services: &Services,
) -> String {
    let (store, txid) = (p.store.clone(), p.txid.clone());
    let t = txid.as_str();
    let coin: (String, i64) = sqlx::query_as("SELECT txid, vout FROM outputs WHERE output_id = ?")
        .bind(p.coins[0])
        .fetch_one(store.pool())
        .await
        .unwrap();
    let coin = Outpoint {
        txid: coin.0.parse().unwrap(),
        vout: coin.1 as u32,
    };
    let request: i64 =
        sqlx::query_scalar("SELECT proven_tx_req_id FROM proven_tx_reqs WHERE txid = ?")
            .bind(t)
            .fetch_one(store.pool())
            .await
            .unwrap();
    let purge = PurgeParams {
        max_age_days: 0,
        purge_completed: true,
        purge_failed: true,
    };
    let refused = || BroadcastOutcome::InvalidTx {
        details: vec!["refused".to_string()],
    };
    match door {
        "abortAction by its txid" | "abortAction by its reference" => {
            let reference = match door {
                "abortAction by its txid" => txid.clone(),
                _ => sqlx::query_scalar("SELECT reference FROM transactions WHERE txid = ?")
                    .bind(t)
                    .fetch_one(store.pool())
                    .await
                    .unwrap(),
            };
            said(
                wallet
                    .abort_action(AbortActionArgs { reference }, Some(ORIGIN))
                    .await,
            )
        }
        "retire_undeliverable_txid, invalid" => said(
            store
                .retire_undeliverable_txid(services, t, "invalid")
                .await,
        ),
        "retire_undeliverable_txid, doubleSpend" => said(
            store
                .retire_undeliverable_txid(services, t, "doubleSpend")
                .await,
        ),
        "retire_poisoned_chain" => chain(
            store
                .retire_poisoned_chain(services, t, "invalid", true)
                .await,
        ),
        "retire_poisoned_chain_from" => chain(
            store
                .retire_poisoned_chain_from(services, t, "invalid", true, 0)
                .await,
        ),
        "retire_judged_chain" => {
            let listed = store
                .retire_poisoned_chain(services, t, "invalid", false)
                .await
                .unwrap();
            chain(
                store
                    .retire_judged_chain(services, t, "invalid", &listed.chain)
                    .await,
            )
        }
        "raise_if_held" => said(store.raise_if_held(services, t).await),
        "recheck_locked_inputs" => said(
            store
                .recheck_locked_inputs(services, 20, true)
                .await
                .map(|done| done.restored),
        ),
        "mark_transaction_rejected" => said(store.mark_transaction_rejected(t, false).await),
        "mark_transaction_rejected, a double spend" => {
            said(store.mark_transaction_rejected(t, true).await)
        }
        "mark_transaction_rejected_by A" => said(
            store
                .mark_transaction_rejected_by(t, "GorillaPoolArcBeef", false)
                .await,
        ),
        "mark_internalized_tx_failed" => said(store.mark_internalized_tx_failed(t).await),
        "update_transaction_status_after_broadcast, rejected" => said(
            store
                .update_transaction_status_after_broadcast(t, &refused())
                .await,
        ),
        "update_transaction_status_after_post, no guard" => {
            let words = services
                .post_beef(&bundle_of(p).await, std::slice::from_ref(&txid))
                .await
                .unwrap();
            let outcome = classify_broadcast_results(&words);
            said(
                store
                    .update_transaction_status_after_post(t, &outcome, &words, None)
                    .await,
            )
        }
        "the request written invalid"
        | "the request written doubleSpend"
        | "the request written nosend"
        | "the request written unfail"
        | "the request written failed" => {
            let word = match door.rsplit(' ').next().unwrap() {
                "invalid" => ProvenTxReqStatus::Invalid,
                "doubleSpend" => ProvenTxReqStatus::DoubleSpend,
                "nosend" => ProvenTxReqStatus::NoSend,
                "unfail" => ProvenTxReqStatus::Unfail,
                _ => ProvenTxReqStatus::Failed,
            };
            said(store.update_proven_tx_req_status(request, word).await)
        }
        "sendWith, P alone" => {
            let options = CreateActionOptions {
                send_with: Some(vec![t.parse().unwrap()]),
                accept_delayed_broadcast: Some(false),
                ..Default::default()
            };
            let args = CreateActionArgs {
                outputs: None,
                options: Some(options),
                ..pay(false)
            };
            said(
                wallet
                    .create_action(args, Some(ORIGIN))
                    .await
                    .map(|done| done.send_with_results.unwrap()[0].status),
            )
        }
        "a host's own post" => {
            let (beef, txids) = (bundle_of(p).await, [txid.clone()]);
            let post = store.host_post(&beef, &txids).await.unwrap();
            let words = services.post_beef(&beef, &txids).await.unwrap();
            said(post.report(&words).await)
        }
        "a new action that names the coin" => {
            let input = CreateActionInput {
                outpoint: coin,
                input_description: "the same coin".to_string(),
                unlocking_script: None,
                unlocking_script_length: Some(108),
                sequence_number: None,
            };
            let args = CreateActionArgs {
                inputs: Some(vec![input]),
                ..pay(true)
            };
            said(wallet.create_action(args, Some(ORIGIN)).await.map(|_| ()))
        }
        "a new action over what is there" => said(
            wallet
                .create_action(pay(true), Some(ORIGIN))
                .await
                .map(|_| ()),
        ),
        "relinquishOutput of the coin" => {
            let args = RelinquishOutputArgs {
                basket: "default".to_string(),
                output: coin,
            };
            said(wallet.relinquish_output(args, Some(ORIGIN)).await)
        }
        "the user's purge" => said(
            WalletStorageWriter::purge_data(&store, &p.auth, purge)
                .await
                .map(|done| done.count),
        ),
        "the monitor's purge" => said(
            MonitorStorage::purge_data(&store, purge)
                .await
                .map(|done| done.count),
        ),
        "index_inputs_again" => said(store.index_inputs_again().await),
        "a sync to another store" => {
            p.store = synced(p).await;
            p.coins = spent_by(&p.store, t).await;
            format!("{} coin", p.coins.len())
        }
        other => panic!("no such door: {other}"),
    }
}

async fn sync(from: &StorageSqlx, to: &StorageSqlx, identity: &str) {
    let names = "provenTx outputBasket outputTag txLabel transaction output txLabelMap \
                 outputTagMap certificate certificateField commission provenTxReq";
    let args = RequestSyncChunkArgs {
        from_storage_identity_key: from.storage_identity_key().to_string(),
        to_storage_identity_key: to.storage_identity_key().to_string(),
        identity_key: identity.into(),
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1000,
        offsets: names
            .split_whitespace()
            .map(|n| SyncOffset {
                name: n.into(),
                offset: 0,
            })
            .collect(),
    };
    let chunk = from.get_sync_chunk(args.clone()).await.unwrap();
    to.process_sync_chunk(args, chunk).await.unwrap();
}

/// (a) A's word leaves its holding not known, B refuses: the post is reported,
/// A alone is not known to keep nothing, `sent_standing` says to wait for it,
/// and the abort is refused, on A's word or, where A's was of another
/// transaction, on the note of the post, which reads as an acceptance.
#[tokio::test]
async fn one_word_not_known_keeps_the_abort_closed() {
    for a in NOT_KNOWN {
        let p = posted(a).await;
        assert_eq!(record(&p).await, A_NOT_KNOWN, "{a:?}");
        assert_eq!(standing(&p).await, WAIT_FOR_A, "{a:?}");
        let told = [
            "Bitails: last Invalid, first refusal Invalid",
            "GorillaPool: last Unclear, first refusal none",
            "TAAL: last FeeOrPolicy, first refusal FeeOrPolicy",
            "WhatsOnChain: last Invalid, first refusal Invalid",
        ];
        assert_eq!(words(&p).await, told, "{a:?}");
        assert_eq!(refusal(&p).await, abort_refused(a), "{a:?}");
        assert_eq!(p.abort().await, HELD, "{a:?}");
        assert_eq!(row(&p).await, WAITS, "{a:?}");
    }
}

/// (b) A week of passes once the settings name no A: P is posted to B at
/// hours 1, 3, 7, 15 and 31 and then once a day, alone each time, and refused
/// each time; A's word stays on the record, and on each day the abort is
/// refused, `sent_standing` says to wait for A, and the coin is held and given
/// to no action.
#[tokio::test]
async fn a_week_without_the_service_changes_nothing() {
    for a in NOT_KNOWN {
        let mut p = posted(a).await;
        let (services, table) = settings(A::Out, &p.txid);
        let (_folder, wallet) = restarted(&mut p, services).await;
        let week = run(&p, &table, 1..=168).await;
        let hours = [1, 3, 7, 15, 31, 55, 79, 103, 127, 151];
        assert_eq!(week.hours, hours, "{a:?}");
        assert_eq!(week.asked, one(ASKED), "{a:?}");
        assert_eq!(week.records, one(A_NOT_KNOWN), "{a:?}");
        assert_eq!((week.posts, week.reads), (30, 20), "{a:?}");
        let day = format!("{WAITS}; {WAIT_FOR_A}; abort refused");
        assert_eq!(week.days, one(&day), "{a:?}");
        let next = wallet.create_action(pay(true), Some(ORIGIN)).await;
        let short = "Insufficient funds: need 1005, have 0";
        assert_eq!(said(next.map(|_| ())), short, "{a:?}");
        // The payment's own change is counted meanwhile.
        assert_eq!(wallet.balance().await.unwrap().total, 8477, "{a:?}");
    }
}

/// (c) A named again after three days: nothing moves until the next post is
/// due, at hour 79, and A refuses in it. After a 5xx or no answer the abort is
/// then granted and the coin free. After a word of another transaction the
/// record says that nobody holds P, and the abort is refused still, on the
/// note of the first post.
#[tokio::test]
async fn the_service_named_again_and_refusing() {
    for a in NOT_KNOWN {
        let mut p = posted(a).await;
        let (services, table) = settings(A::Out, &p.txid);
        let (_out, _) = restarted(&mut p, services).await;
        run(&p, &table, 1..=72).await;
        let (services, table) = settings(A::Refuses, &p.txid);
        let (_back, _) = restarted(&mut p, services).await;
        assert_eq!(p.abort().await, HELD, "{a:?}");
        let before = run(&p, &table, 73..=78).await;
        assert_eq!((before.posts, before.reads), (0, 0), "{a:?}");
        assert_eq!(p.abort().await, HELD, "{a:?}");
        let post = run(&p, &table, 79..=79).await;
        assert_eq!((post.posts, post.reads), (4, 2), "{a:?}");
        assert_eq!(record(&p).await, NOBODY_HOLDS, "{a:?}");
        if matches!(a, A::OfAnother) {
            assert_eq!(standing(&p).await, WAIT_FOR_NOBODY);
            assert_eq!(refusal(&p).await, abort_refused(a));
            assert_eq!(p.abort().await, HELD);
            assert_eq!(row(&p).await, WAITS);
        } else {
            assert_eq!(standing(&p).await, MAY_ABORT, "{a:?}");
            assert_eq!(p.abort().await, FREED, "{a:?}");
            assert_eq!(row(&p).await, "failed/invalid, coin free", "{a:?}");
        }
    }
}

/// (d) The host's retire with A out of the settings is refused in both its
/// words, with the abort's reason: P waits as it did, its one input is held,
/// and a day of passes later the same.
#[tokio::test]
async fn the_hosts_retire_is_refused() {
    for a in NOT_KNOWN {
        let mut p = posted(a).await;
        let (services, _) = settings(A::Out, &p.txid);
        let (_folder, _) = restarted(&mut p, services).await;
        for word in ["invalid", "doubleSpend"] {
            let (services, _) = settings(A::Out, &p.txid);
            let done = p.store.retire_undeliverable_txid(&services, &p.txid, word);
            let told = said(done.await).replace(&p.txid, "P");
            assert_eq!(told, retire_refused(a), "{a:?}");
            assert_eq!(row(&p).await, WAITS, "{a:?}");
        }
        let (services, table) = settings(A::Out, &p.txid);
        p.store.set_services(Arc::new(services));
        let day = run(&p, &table, 1..=24).await;
        let told = format!("{WAITS}; {WAIT_FOR_A}; abort refused");
        assert_eq!(day.days, one(&told), "{a:?}");
    }
}

/// (e) A kept payment P that a new one's `sendWith` sends: each ARC answers
/// the post of both with a 465 that names no transaction. It is the word about
/// the new one, whose abort is granted; of P it leaves A and TAAL not known.
/// With A out of the settings P is then posted alone: TAAL's refusal settles
/// TAAL, and A's word stays for the week, as in (b).
#[tokio::test]
async fn a_payment_that_a_batch_carried() {
    let store = StorageSqlx::in_memory().await.unwrap();
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    store.migrate("batch", &identity).await.unwrap();
    store.make_available().await.unwrap();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    seed::seed_coins(&store, &root, user.user_id, 2, 9500).await;
    let (services, table) = settings(A::Refuses, "");
    let wallet = Wallet::new(Some(root.clone()), store.clone(), services);
    let wallet = wallet.await.unwrap();
    headers(&store).await;
    // The kept payment and the new one, a coin for each.
    let (mut both, mut sent) = (Vec::<Payment>::new(), Vec::new());
    for satoshis in [9500, 9501] {
        let offered = "UPDATE outputs SET spendable = (satoshis = ?) WHERE spent_by IS NULL";
        let offered = sqlx::query(offered).bind(satoshis);
        offered.execute(store.writer()).await.unwrap();
        let mut args = pay(false);
        let options = args.options.as_mut().unwrap();
        match both.first() {
            None => options.no_send = Some(true),
            Some(kept) => options.send_with = Some(vec![kept.txid.parse().unwrap()]),
        }
        let done = wallet.create_action(args, Some(ORIGIN)).await.unwrap();
        let results = done.send_with_results.unwrap();
        sent = results.iter().map(|sent| sent.status).collect();
        let txid = done.txid.unwrap().to_string();
        both.push(Payment {
            root: root.clone(),
            auth: AuthId::with_user_id(&identity, user.user_id),
            store: store.clone(),
            coins: spent_by(&store, &txid).await,
            txid,
        });
    }
    let [mut p, new] = both.try_into().ok().unwrap();
    let sending = SendWithResultStatus::Sending;
    assert_eq!(sent, [sending, sending]);
    // One post of both to each ARC, and one of each to each explorer.
    assert_eq!(posts(&table), 6);
    let carried = A_NOT_KNOWN.replace("465 (keeps nothing)", "serviceError (not known)");
    assert_eq!(record(&p).await, carried);
    let both_wait = WAIT_FOR_A.replace(r#""]"#, r#"","TAAL"]"#);
    assert_eq!(standing(&p).await, both_wait);
    assert_eq!(refusal(&p).await, abort_refused(A::Refuses));
    assert_eq!(record(&new).await, NOBODY_HOLDS);
    assert_eq!(standing(&new).await, MAY_ABORT);
    assert_eq!(new.abort().await, FREED);

    let (services, table) = settings(A::Out, &p.txid);
    let (_folder, _) = restarted(&mut p, services).await;
    let week = run(&p, &table, 1..=168).await;
    assert_eq!(week.hours, [1, 2, 4, 8, 16, 32, 56, 80, 104, 128, 152]);
    assert_eq!(week.posts, 33);
    assert_eq!(week.records, one(A_NOT_KNOWN));
    let day = format!("{WAITS}; {WAIT_FOR_A}; abort refused");
    assert_eq!(week.days, one(&day));
}

/// Each call and what it answers: `A` the abort's refusal, `R` the retire's.
const ENDS_NOTHING: [(&str, &str); 28] = [
    ("abortAction by its txid", "A"),
    ("abortAction by its reference", "A"),
    ("retire_undeliverable_txid, invalid", "R"),
    ("retire_undeliverable_txid, doubleSpend", "R"),
    ("retire_poisoned_chain", LEFT),
    ("retire_poisoned_chain_from", LEFT),
    ("retire_judged_chain", LEFT),
    ("raise_if_held", "false"),
    ("recheck_locked_inputs", "0"),
    ("mark_transaction_rejected", "false"),
    ("mark_transaction_rejected, a double spend", "false"),
    ("mark_transaction_rejected_by A", "false"),
    ("mark_internalized_tx_failed", "()"),
    ("update_transaction_status_after_broadcast, rejected", "()"),
    ("update_transaction_status_after_post, no guard", "()"),
    ("the request written invalid", "()"),
    ("the request written doubleSpend", "()"),
    ("the request written nosend", "()"),
    ("the request written unfail", "()"),
    ("the request written failed", "()"),
    ("sendWith, P alone", "Sending"),
    ("a host's own post", "()"),
    (
        "a new action that names the coin",
        "Validation error: The inputs[0] parameter must be an unmanaged input. \
         Change outputs are managed by your wallet.",
    ),
    (
        "relinquishOutput of the coin",
        "RelinquishOutputResult { relinquished: true }",
    ),
    ("the user's purge", "1"),
    ("the monitor's purge", "1"),
    ("index_inputs_again", "()"),
    ("a sync to another store", "1 coin"),
];
const PUTS_OFF: [&str; 4] = [
    "update_transaction_status_after_broadcast, rejected",
    "update_transaction_status_after_post, no guard",
    "sendWith, P alone",
    "a host's own post",
];
const LEFT: &str = "Held: it was handed to arcGorillaPool, which answered 'serviceError'";

/// THE ONE LINE: with A out of the settings, no call of a person or a host
/// ends P, opens its abort or frees its coin, at once or after a day of
/// passes; three words written on its request by a host only end its posts.
#[tokio::test]
async fn no_door_ends_it_while_the_settings_leave_the_service_out() {
    let mut wrong = Vec::new();
    for (door, told) in ENDS_NOTHING {
        let mut p = posted(A::Silent).await;
        let (services, table) = settings(A::Out, &p.txid);
        let (_folder, wallet) = restarted(&mut p, services).await;
        run(&p, &table, 1..=1).await;
        let (services, _) = settings(A::Out, &p.txid);
        let answer = through(door, &mut p, &wallet, &services).await;
        let told = match told {
            "A" => abort_refused(A::Silent),
            "R" => retire_refused(A::Silent),
            told => told.to_string(),
        };
        let (services, table) = settings(A::Out, &p.txid);
        p.store.set_services(Arc::new(services));
        let at_once = p.abort().await;
        let day = run(&p, &table, 2..=24).await;
        let (waits, hours) = match door.strip_prefix("the request written ") {
            Some(word @ ("doubleSpend" | "nosend" | "failed")) => {
                (format!("sending/{word}, coin held"), vec![])
            }
            // A post of its own, or its word, puts the next one off.
            _ if PUTS_OFF.contains(&door) => (WAITS.to_string(), vec![5, 13]),
            _ => (WAITS.to_string(), vec![3, 7, 15]),
        };
        let as_told = answer.replace(&p.txid, "P") == told
            && at_once == HELD
            && day.days == one(&format!("{waits}; {WAIT_FOR_A}; abort refused"))
            && day.hours == hours
            && record(&p).await == A_NOT_KNOWN;
        if !as_told {
            wrong.push(format!("{door}: {answer}, {at_once:?}, {day:?}"));
        }
    }
    all_as_told(&wrong);
}

/// The one call that asks A itself: a host's own post through services that
/// name A, while the wallet's settings leave it out. A refuses, and the abort
/// is granted and the coin free; not where A's first word was of another
/// transaction.
#[tokio::test]
async fn a_hosts_own_post_that_asks_the_service() {
    for a in NOT_KNOWN {
        let mut p = posted(a).await;
        let (services, _) = settings(A::Out, &p.txid);
        let (_folder, wallet) = restarted(&mut p, services).await;
        let (names_a, _) = settings(A::Refuses, &p.txid);
        assert_eq!(
            through("a host's own post", &mut p, &wallet, &names_a).await,
            "()"
        );
        assert_eq!(record(&p).await, NOBODY_HOLDS, "{a:?}");
        let (may, answer) = match a {
            A::OfAnother => (WAIT_FOR_NOBODY, HELD),
            _ => (MAY_ABORT, FREED),
        };
        assert_eq!(standing(&p).await, may, "{a:?}");
        assert_eq!(p.abort().await, answer, "{a:?}");
    }
}
