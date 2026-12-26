//! `abortAction` after a post through the REAL LADDER (#1021): the crate's
//! own `Services` with its real provider types, each at its production
//! address, answered in the process by a table of recorded answers
//! (`LoopbackTable`: no socket, nothing leaves this host). Every row runs in
//! the mode with Arcade and in the classic one, and in both ways a post
//! walks the rungs.
//!
//! Where each answer was recorded: Arcade's and ARC's words in
//! `tests/vectors/arcade_status_verdicts.json`, `tests/arcade_tests.rs` and
//! `tests/arc_broadcast_body_tests.rs`; the explorers' in
//! `src/services/already_known_tests.rs` and `provider_entry_tests.rs`, and
//! for missing inputs in the reference
//! (`src/services/processingErrors/arcSuccessError.json`).

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/sendwith_seed.rs"]
mod seed;

use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::MockChainTracker;
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionOptions, CreateActionOutput, WalletInterface,
};
use bsv_wallet_toolbox_rs::benchmark_support::{LoopbackAnswer, LoopbackTable};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::{Chain, Services, ServicesOptions};
use bsv_wallet_toolbox_rs::storage::{AuthId, MonitorStorage, WalletStorageReader};
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageProvider, WalletStorageWriter};

const ORIGIN: &str = "test.local";
const ARCADE: &str = "arcade.test";
const TAAL: &str = "taal.test";
const GORILLA: &str = "gorilla.test";
const BITAILS: &str = "api.bitails.io";
const WOC: &str = "api.whatsonchain.com";

/// The two modes, each with the hosts of its rungs, the first rung first.
#[derive(Clone, Copy, Debug)]
enum Mode {
    Arcade,
    Classic,
}

impl Mode {
    fn rungs(self) -> &'static [&'static str] {
        match self {
            Mode::Arcade => &[ARCADE, BITAILS, WOC],
            Mode::Classic => &[TAAL, GORILLA, BITAILS, WOC],
        }
    }
}

/// Every mode with every way a post walks the rungs.
const LADDERS: [(Mode, PostBeefMode); 4] = [
    (Mode::Arcade, PostBeefMode::PromiseAll),
    (Mode::Arcade, PostBeefMode::UntilSuccess),
    (Mode::Classic, PostBeefMode::PromiseAll),
    (Mode::Classic, PostBeefMode::UntilSuccess),
];

/// What one rung answers a post.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Says {
    /// Its own refusal: 465 of ARC and Arcade, the node's conflict relayed
    /// by an explorer.
    Refuses,
    /// Its refusal of missing inputs relayed by an explorer.
    MissingInputs,
    /// A script failure relayed by an explorer.
    ScriptFails,
    /// ARC's and Arcade's word for a double spend.
    DoubleSpend,
    Takes,
    /// It has it already.
    Has,
    /// No answer: the text of a timeout is that of any send fault.
    Silent,
}

fn post_path(host: &str) -> &'static str {
    match host {
        ARCADE => "/tx",
        BITAILS => "/tx/broadcast/multi",
        WOC => "/v1/bsv/main/tx/raw",
        _ => "/v1/tx",
    }
}

fn recorded(host: &str, says: Says, txid: &str) -> LoopbackAnswer {
    let text = |status, body: &str| {
        LoopbackAnswer::status(status, body).with_header("content-type", "application/json")
    };
    // As the service answers it: a JSON string in quotes, a newline after.
    let relayed = |said: &str| text(400, &format!("\"unexpected response code 500: {said}\"\n"));
    match (host, says) {
        (_, Says::Silent) => LoopbackAnswer::SendFault,
        (BITAILS, Says::Refuses) => text(
            201,
            r#"[{"error":{"code":-25,"message":"txn-mempool-conflict: double spend"}}]"#,
        ),
        (BITAILS, Says::MissingInputs) => text(
            201,
            r#"[{"error":{"code":-25,"message":"missing-inputs"}}]"#,
        ),
        (BITAILS, Says::ScriptFails) => text(
            201,
            r#"[{"error":{"code":-26,"message":"16: mandatory-script-verify-flag-failed"}}]"#,
        ),
        (BITAILS, Says::Takes) => text(201, &format!(r#"[{{"txid":"{txid}"}}]"#)),
        (BITAILS, Says::Has) => text(
            201,
            r#"[{"error":{"code":-27,"message":"already-in-mempool"}}]"#,
        ),
        (WOC, Says::Refuses) => relayed("258: txn-mempool-conflict"),
        (WOC, Says::MissingInputs) => relayed("Missing inputs"),
        (WOC, Says::ScriptFails) => relayed("16: mandatory-script-verify-flag-failed"),
        (WOC, Says::Takes) => text(200, &format!("\"{txid}\"")),
        (WOC, Says::Has) => relayed("Transaction already in the mempool"),
        (_, Says::Refuses | Says::MissingInputs | Says::ScriptFails) => text(
            465,
            r#"{"type":"error","title":"Fee too low","status":465}"#,
        ),
        (_, Says::DoubleSpend) => text(
            200,
            &format!(r#"{{"txid":"{txid}","txStatus":"DOUBLE_SPEND_ATTEMPTED"}}"#),
        ),
        (_, Says::Takes | Says::Has) => text(
            200,
            &format!(r#"{{"txid":"{txid}","txStatus":"SEEN_ON_NETWORK"}}"#),
        ),
    }
}

/// The real services of `ladder`, each rung answering as `says` tells for
/// its place (the first rung is 0), about `txid`.
#[allow(deprecated)] // the classic mode is named by its deprecated option
fn services(
    (mode, posts): (Mode, PostBeefMode),
    says: &dyn Fn(usize) -> Says,
    txid: &str,
) -> (Services, Arc<LoopbackTable>) {
    // A rung's gate is the process's, one a key: each ladder has its own.
    static KEY: AtomicUsize = AtomicUsize::new(0);
    let key = format!("key-{}", KEY.fetch_add(1, SeqCst));
    let table = LoopbackTable::new();
    for (place, host) in mode.rungs().iter().enumerate() {
        let answer = recorded(host, says(place), txid);
        table.on("POST", host, post_path(host), answer);
    }
    let options = ServicesOptions::mainnet()
        .with_woc_api_key(&key)
        .with_bitails_api_key(&key)
        .without_bananablocks();
    let options = match mode {
        Mode::Arcade => options.with_arcade(format!("http://{ARCADE}"), None),
        Mode::Classic => options
            .with_classic_arc(format!("http://{TAAL}"), None)
            .with_gorillapool(format!("http://{GORILLA}"), None),
    };
    let mut services = table
        .building(|| Services::with_options(Chain::Main, options))
        .unwrap();
    services.post_beef_mode = posts;
    (services, table)
}

/// A wallet's store with one queued payment, not posted yet.
struct Payment {
    auth: AuthId,
    store: StorageSqlx,
    txid: String,
    coins: Vec<i64>,
}

fn pay(delayed: bool) -> CreateActionArgs {
    CreateActionArgs {
        description: "a payment from the wallet".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: common::other_lock().to_binary(),
            satoshis: 1000,
            output_description: "a payment".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: Some(CreateActionOptions {
            accept_delayed_broadcast: Some(delayed),
            ..Default::default()
        }),
    }
}

/// `createAction` through a ladder that answers `says`: posted by the door,
/// or with `delayed` queued and not posted.
async fn payment(
    ladder: (Mode, PostBeefMode),
    delayed: bool,
    says: &dyn Fn(usize) -> Says,
) -> Payment {
    let store = StorageSqlx::in_memory().await.unwrap();
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    store.migrate("ladder", &identity).await.unwrap();
    store.make_available().await.unwrap();
    store
        .set_chain_tracker(Arc::new(MockChainTracker::always_valid(800_000)))
        .await;
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    seed::seed_coins(&store, &root, user.user_id, 1, 9500).await;
    let (services, table) = services(ladder, says, "");
    let wallet = Wallet::new(Some(root), store.clone(), services)
        .await
        .unwrap();
    // A post nobody took is the door's review answer, not a failure.
    let _ = wallet.create_action(pay(delayed), Some(ORIGIN)).await;
    let posted = posts(&table);
    let rungs = ladder.0.rungs().len();
    assert_eq!(posted, if delayed { 0 } else { rungs }, "{ladder:?}");
    let (id, txid): (i64, String) =
        sqlx::query_as("SELECT transaction_id, txid FROM transactions WHERE is_outgoing = 1")
            .fetch_one(store.pool())
            .await
            .unwrap();
    let coins = sqlx::query_scalar("SELECT output_id FROM outputs WHERE spent_by = ?")
        .bind(id)
        .fetch_all(store.pool())
        .await
        .unwrap();
    assert_eq!(coins.len(), 1, "it holds a coin");
    Payment {
        auth: AuthId::with_user_id(&identity, user.user_id),
        store,
        txid,
        coins,
    }
}

/// The rungs that were posted to (an explorer's status read is a `POST` too).
fn posts(table: &LoopbackTable) -> usize {
    let requests = table.requests();
    let posted = |r: &&String| {
        let ends = ["/tx", "/tx/raw", "/tx/broadcast/multi"];
        r.starts_with("POST ") && ends.iter().any(|end| r.ends_with(end))
    };
    requests.iter().filter(posted).count()
}

impl Payment {
    /// One post of the payment, alone: the Monitor's send-waiting pass,
    /// the last post a day old, through a ladder that answers `says`.
    async fn posted(&self, ladder: (Mode, PostBeefMode), says: &dyn Fn(usize) -> Says) {
        let (services, table) = services(ladder, says, &self.txid);
        self.store.set_services(Arc::new(services));
        let then = chrono::Utc::now() - chrono::Duration::days(1);
        sqlx::query("UPDATE proven_tx_reqs SET created_at = ?1")
            .bind(then)
            .execute(self.store.writer())
            .await
            .unwrap();
        offer_clock::last_post_at(&self.store, &self.txid, then).await;
        self.store
            .send_waiting_transactions(Duration::from_secs(1))
            .await
            .unwrap();
        assert!(posts(&table) > 0, "{ladder:?}: it was posted");
    }

    /// `abortAction`: its answer, and whether the coins are free.
    async fn abort(&self) -> (&'static str, bool) {
        let args = AbortActionArgs {
            reference: self.txid.clone(),
        };
        use bsv_wallet_toolbox_rs::Error::SdkError;
        let answer = match self.store.abort_action(&self.auth, args).await {
            Ok(done) if done.aborted => "aborted",
            Ok(_) => "left",
            Err(SdkError(bsv_rs::Error::AbortAccepted(_))) => "refused",
            Err(other) => panic!("not the typed refusal: {other}"),
        };
        let mut free = true;
        for coin in &self.coins {
            free &= sqlx::query_scalar::<_, bool>(
                "SELECT spendable = 1 AND spent_by IS NULL FROM outputs WHERE output_id = ?",
            )
            .bind(coin)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        }
        (answer, free)
    }

    /// The post record, for a failure's text.
    async fn record(&self) -> String {
        let record = self.store.post_record(&self.auth, &self.txid).await;
        format!("{:?}", record.unwrap())
    }
}

const HELD: (&str, bool) = ("refused", false);
const FREED: (&str, bool) = ("aborted", true);

/// The rows of `wrong` that differ, each named: a row's failure hides no
/// other.
fn all_as_told(wrong: &[String]) {
    assert!(wrong.is_empty(), "not as told:\n{}", wrong.join("\n"));
}

/// ROW (a): the first rung refuses and both explorers relay their node's
/// refusal, whatever its reason. After that one post alone, by the create
/// door or by the monitor, the abort is granted and the coin is free.
#[tokio::test]
async fn a_payment_every_rung_refuses_is_aborted_after_one_post() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        for refusal in [Says::Refuses, Says::MissingInputs, Says::ScriptFails] {
            for by_the_door in [true, false] {
                let p = payment(ladder, !by_the_door, &|_| refusal).await;
                if !by_the_door {
                    p.posted(ladder, &|_| refusal).await;
                }
                let record = p.record().await;
                let answer = p.abort().await;
                if answer != FREED {
                    wrong.push(format!(
                        "{ladder:?} {refusal:?} by the door {by_the_door}: {answer:?} {record}"
                    ));
                }
            }
        }
    }
    all_as_told(&wrong);
}

/// ROW (b): one rung does not answer, each in turn: held. A later post
/// alone that every rung answers with a refusal: granted.
#[tokio::test]
async fn a_silent_rung_holds_until_every_rung_refuses_a_later_post() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        for silent in 0..ladder.0.rungs().len() {
            let p = payment(ladder, true, &|_| Says::Silent).await;
            let one = |place| [Says::Refuses, Says::Silent][usize::from(place == silent)];
            p.posted(ladder, &one).await;
            let held = p.abort().await;
            p.posted(ladder, &|_| Says::Refuses).await;
            let record = p.record().await;
            let answers = (held, p.abort().await);
            if answers != (HELD, FREED) {
                wrong.push(format!(
                    "{ladder:?} rung {silent} silent: {answers:?} {record}"
                ));
            }
        }
    }
    all_as_told(&wrong);
}

/// ROW (c): any one rung takes it, or has it already, and the others
/// refuse: the abort is refused.
#[tokio::test]
async fn a_payment_any_rung_took_is_not_aborted() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        for taker in 0..ladder.0.rungs().len() {
            for word in [Says::Takes, Says::Has] {
                let p = payment(ladder, true, &|_| Says::Silent).await;
                let one = |place| [Says::Refuses, word][usize::from(place == taker)];
                p.posted(ladder, &one).await;
                let answer = p.abort().await;
                if answer != HELD {
                    wrong.push(format!("{ladder:?} rung {taker} {word:?}: {answer:?}"));
                }
            }
        }
    }
    all_as_told(&wrong);
}

/// ROW (d): the first rung answers a double-spend word, by which it keeps
/// the transaction contending, and the explorers refuse: held.
#[tokio::test]
async fn a_double_spend_word_of_the_first_rung_holds() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        let p = payment(ladder, true, &|_| Says::Silent).await;
        let first = |place| [Says::Refuses, Says::DoubleSpend][usize::from(place == 0)];
        p.posted(ladder, &first).await;
        let record = p.record().await;
        let answer = p.abort().await;
        if answer != HELD {
            wrong.push(format!("{ladder:?}: {answer:?} {record}"));
        }
    }
    all_as_told(&wrong);
}
