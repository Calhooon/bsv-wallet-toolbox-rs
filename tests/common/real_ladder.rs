//! The REAL LADDER for a test over a store (#1021): the crate's own `Services`
//! with its real provider types, each at its production address, answered in
//! the process by a table of recorded answers (`LoopbackTable`: no socket,
//! nothing leaves this host), and a wallet's store with one payment.
//!
//! Where each answer was recorded: Arcade's and ARC's words in
//! `tests/vectors/arcade_status_verdicts.json`, `tests/arcade_tests.rs` and
//! `tests/arc_broadcast_body_tests.rs`; the explorers' in
//! `src/services/already_known_tests.rs` and `provider_entry_tests.rs`, and
//! for missing inputs in the reference
//! (`src/services/processingErrors/arcSuccessError.json`).

#![allow(dead_code)]

use crate::with_and_without;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Beef, MockChainTracker, Transaction, TransactionOutput};
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionOptions, CreateActionOutput, WalletInterface,
};
use bsv_wallet_toolbox_rs::benchmark_support::{LoopbackAnswer, LoopbackTable};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::{Chain, Services, ServicesOptions};
use bsv_wallet_toolbox_rs::storage::{AuthId, MonitorStorage, PostRecord, WalletStorageReader};
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageProvider, WalletStorageWriter};

use crate::{bundle, common, offer_clock, seed};

pub const ORIGIN: &str = "test.local";
pub const ARCADE: &str = "arcade.test";
pub const TAAL: &str = "taal.test";
pub const GORILLA: &str = "gorilla.test";
pub const BITAILS: &str = "api.bitails.io";
pub const WOC: &str = "api.whatsonchain.com";

/// The two modes, each with the hosts of its rungs, the first rung first.
#[derive(Clone, Copy, Debug)]
pub enum Mode {
    Arcade,
    Classic,
}

impl Mode {
    pub fn rungs(self) -> &'static [&'static str] {
        match self {
            Mode::Arcade => &[ARCADE, BITAILS, WOC],
            Mode::Classic => &[TAAL, GORILLA, BITAILS, WOC],
        }
    }
}

/// Every mode with every way a post walks the rungs.
pub const LADDERS: [(Mode, PostBeefMode); 4] = [
    (Mode::Arcade, PostBeefMode::PromiseAll),
    (Mode::Arcade, PostBeefMode::UntilSuccess),
    (Mode::Classic, PostBeefMode::PromiseAll),
    (Mode::Classic, PostBeefMode::UntilSuccess),
];

/// What one rung answers a post.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Says {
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

pub fn post_path(host: &str) -> &'static str {
    match host {
        ARCADE => "/tx",
        BITAILS => "/tx/broadcast/multi",
        WOC => "/v1/bsv/main/tx/raw",
        _ => "/v1/tx",
    }
}

pub fn recorded(host: &str, says: Says, txid: &str) -> LoopbackAnswer {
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
pub fn services(
    (mode, posts): (Mode, PostBeefMode),
    says: &dyn Fn(usize) -> Says,
    txid: &str,
) -> (Services, Arc<LoopbackTable>) {
    let table = LoopbackTable::new();
    for (place, host) in mode.rungs().iter().enumerate() {
        let answer = recorded(host, says(place), txid);
        table.on("POST", host, post_path(host), answer);
    }
    (services_over((mode, posts), &table), table)
}

/// The real services of a ladder, answered by `table`.
#[allow(deprecated)] // the classic mode is named by its deprecated option
pub fn services_over((mode, posts): (Mode, PostBeefMode), table: &Arc<LoopbackTable>) -> Services {
    // A rung's gate is the process's, one a key: each ladder has its own.
    static KEY: AtomicUsize = AtomicUsize::new(0);
    let key = format!("key-{}", KEY.fetch_add(1, SeqCst));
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
    services
}

/// A wallet's store with one queued payment, not posted yet.
pub struct Payment {
    pub root: PrivateKey,
    pub auth: AuthId,
    pub store: StorageSqlx,
    pub txid: String,
    pub coins: Vec<i64>,
}

pub fn pay(delayed: bool) -> CreateActionArgs {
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
pub async fn payment(
    ladder: (Mode, PostBeefMode),
    delayed: bool,
    says: &dyn Fn(usize) -> Says,
) -> Payment {
    payment_in(
        StorageSqlx::in_memory().await.unwrap(),
        ladder,
        delayed,
        says,
    )
    .await
}

/// [`payment`] in `store`, which is new.
pub async fn payment_in(
    store: StorageSqlx,
    ladder: (Mode, PostBeefMode),
    delayed: bool,
    says: &dyn Fn(usize) -> Says,
) -> Payment {
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    store.migrate("ladder", &identity).await.unwrap();
    store.make_available().await.unwrap();
    with_and_without::on(store.writer()).await;
    store
        .set_chain_tracker(Arc::new(MockChainTracker::always_valid(800_000)))
        .await;
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    seed::seed_coins(&store, &root, user.user_id, 1, 9500).await;
    let (services, table) = services(ladder, says, "");
    let wallet = Wallet::new(Some(root.clone()), store.clone(), services)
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
        root,
        auth: AuthId::with_user_id(&identity, user.user_id),
        store,
        txid,
        coins,
    }
}

/// The bundle the host builds: the store's own stored one of the payment,
/// with the payment's raw bytes merged in.
pub async fn bundle_of(p: &Payment) -> Vec<u8> {
    stored_bundle(&p.store, &p.txid).await
}

/// [`bundle_of`] for the transaction `txid` of `store`.
pub async fn stored_bundle(store: &StorageSqlx, txid: &str) -> Vec<u8> {
    let (input, raw): (Vec<u8>, Vec<u8>) = sqlx::query_as(
        "SELECT coalesce(r.input_beef, t.input_beef), t.raw_tx FROM transactions t \
         JOIN proven_tx_reqs r ON r.txid = t.txid WHERE t.txid = ?",
    )
    .bind(txid)
    .fetch_one(store.pool())
    .await
    .unwrap();
    let mut beef = Beef::from_binary(&input).unwrap();
    beef.merge_raw_tx(raw, None).unwrap();
    beef.to_binary().unwrap()
}

/// The bundle of a transaction of another's that spends the payment's output
/// 0, over [`bundle_of`], and that transaction's txid.
pub async fn child_of(p: &Payment) -> (Vec<u8>, String) {
    let mut child = Transaction::new();
    child.inputs_mut().push(bundle::input(&p.txid, 0));
    child.outputs_mut().push(TransactionOutput {
        satoshis: Some(500),
        locking_script: bundle::anyone_lock(),
        change: false,
    });
    let mut beef = Beef::from_binary(&bundle_of(p).await).unwrap();
    beef.merge_raw_tx(child.to_binary(), None).unwrap();
    (beef.to_binary().unwrap(), child.id())
}

/// What the payment's transaction and its request read.
pub async fn status_of(p: &Payment) -> (String, String) {
    sqlx::query_as(
        "SELECT t.status, r.status FROM transactions t JOIN proven_tx_reqs r ON r.txid = t.txid \
         WHERE t.txid = ?",
    )
    .bind(&p.txid)
    .fetch_one(p.store.pool())
    .await
    .unwrap()
}

/// The rungs that were posted to (an explorer's status read is a `POST` too).
pub fn posts(table: &LoopbackTable) -> usize {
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
    pub async fn posted(&self, ladder: (Mode, PostBeefMode), says: &dyn Fn(usize) -> Says) {
        let (services, table) = services(ladder, says, &self.txid);
        self.posted_through(services, &table).await;
    }

    /// The same through `services`, answered by `table`.
    pub async fn posted_through(&self, services: Services, table: &LoopbackTable) {
        self.store.set_services(Arc::new(services));
        self.last_posted_a_day_ago().await;
        self.pass().await;
        assert!(posts(table) > 0, "it was posted");
    }

    /// The payment is a day old, and so is its last post.
    pub async fn last_posted_a_day_ago(&self) {
        let then = chrono::Utc::now() - chrono::Duration::days(1);
        sqlx::query("UPDATE proven_tx_reqs SET created_at = ?1")
            .bind(then)
            .execute(self.store.writer())
            .await
            .unwrap();
        offer_clock::last_post_at(&self.store, &self.txid, then).await;
    }

    /// The Monitor's send-waiting pass.
    pub async fn pass(&self) {
        self.store
            .send_waiting_transactions(Duration::from_secs(1))
            .await
            .unwrap();
    }

    /// `abortAction`: its answer, and whether the coins are free.
    pub async fn abort(&self) -> (&'static str, bool) {
        let args = AbortActionArgs {
            reference: self.txid.clone(),
        };
        use bsv_wallet_toolbox_rs::Error::SdkError;
        let answer = self.store.abort_action(&self.auth, args).await;
        with_and_without::heard(&answer);
        let answer = match answer {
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
    pub async fn record(&self) -> String {
        format!("{:?}", self.read().await)
    }

    /// The post record.
    pub async fn read(&self) -> PostRecord {
        let record = self.store.post_record(&self.auth, &self.txid).await;
        record.unwrap()
    }
}

pub const HELD: (&str, bool) = ("refused", false);
pub const FREED: (&str, bool) = ("aborted", true);

/// The rows of `wrong` that differ, each named: a row's failure hides no
/// other.
pub fn all_as_told(wrong: &[String]) {
    assert!(wrong.is_empty(), "not as told:\n{}", wrong.join("\n"));
}
