//! A node's word of a payment (`broadcast_seen`: `seen`, `mined`) and what is
//! told after it; and which presentation says how a received payment arrived.
//! What this store does, read step by step, an own payment beside a received
//! one. The crate's own `Services` over recorded answers, or mocks; nothing
//! leaves the process.
//!
//! A line reads: the words on record by who said each; `node`, a node's word
//! on record (`a_node_holds`); `taken` (`was_taken`); the payment's row and
//! its request; for coins, the balance and what a plain action is offered.

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/received_word.rs"]
mod common;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/real_ladder.rs"]
mod real_ladder;
#[path = "common/received_roads.rs"]
mod roads;
#[path = "common/sendwith_seed.rs"]
mod seed;
#[path = "common/with_and_without.rs"]
mod with_and_without;

use std::future::Future;
use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::ProtocolEra;
use bsv_rs::transaction::{Beef, MerklePath, MockChainTracker};
use bsv_rs::wallet::{AbortActionArgs, CreateActionArgs, WalletInterface};
use bsv_rs::Txid;
use bsv_wallet_toolbox_rs::benchmark_support::{LoopbackAnswer as Answer, LoopbackTable};
use bsv_wallet_toolbox_rs::monitor::{reprove_anchor, ReproveOutcome};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::{
    GetMerklePathResult, Said, Services, StatusWord, TxStatusDetail,
};
use bsv_wallet_toolbox_rs::{
    AuthId, BroadcastOutcome, GetStatusForTxidsResult, Monitor, MonitorOptions, MonitorStorage,
    ReceivedTake, StorageSqlx, Wallet, WalletStorageProvider, WalletStorageWriter,
};
use common::{paying_out, Payment, Post, World, ORIGIN};
use real_ladder::{over, posts, recorded, Mode, Says, ARCADE, BITAILS, WOC};
use roads::{over_an_unproven_parent, Named, Road};
use serde_json::json;

/// The names two services are kept under.
const A: &str = "ArcadeV2";
const B: &str = "Bitails";
const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 102;
const ALL: (Mode, PostBeefMode) = (Mode::Arcade, PostBeefMode::PromiseAll);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    /// The wallet made it and posted it.
    OwnPosted,
    /// The wallet made it; a host posted it, and the memory alone says so.
    OwnMemoryAlone,
    Received,
}
use Kind::{OwnMemoryAlone, OwnPosted, Received};

/// The first word of the payment, service A's.
#[derive(Clone, Copy, Debug, PartialEq)]
enum First {
    Seen,
    Accepted,
    /// None: of the wallet's own payment alone.
    NoWord,
}
use First::{Accepted, NoWord, Seen};

/// The word told after it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Later {
    Refusal,
    RefusalPushed,
    DoubleSpend,
    DoubleSpendPushed,
    Unknown,
    UnknownPushed,
}
const LATER: [Later; 6] = [
    Later::Refusal,
    Later::RefusalPushed,
    Later::DoubleSpend,
    Later::DoubleSpendPushed,
    Later::Unknown,
    Later::UnknownPushed,
];

struct Scene {
    kind: Kind,
    root: PrivateKey,
    store: StorageSqlx,
    auth: AuthId,
    txid: String,
}

fn arcade(word: &str, txid: &str) -> Answer {
    Answer::json(200, &json!({ "txid": txid, "txStatus": word }))
}

/// The crate's services: a post is answered by `a` and `b`, silence where
/// none; every status source answers that it does not know `txid`.
fn net(txid: &str, a: Option<Answer>, b: Option<Answer>) -> (Services, Arc<LoopbackTable>) {
    let table = LoopbackTable::new();
    table.on("POST", ARCADE, "/tx", a.unwrap_or(Answer::SendFault));
    let to_b = "/tx/broadcast/multi";
    table.on("POST", BITAILS, to_b, b.unwrap_or(Answer::SendFault));
    table.on("GET", ARCADE, "/tx/*", Answer::status(404, ""));
    table.on("GET", BITAILS, "/tx/*", Answer::status(404, ""));
    let unknown = Answer::json(200, &json!([{ "txid": txid, "error": "unknown" }]));
    table.on("POST", WOC, "/v1/bsv/main/txs/status", unknown);
    (over(ALL, &table), table)
}

/// Mock services with headers: the status sources answer `status` of `txid`,
/// and no broadcaster answers a post.
fn mock(txid: &str, status: &str) -> MockWalletServices {
    MockWalletServices::builder()
        .get_status_for_txids_response(MockResponse::Success(mock_answer(txid, status)))
        .post_beef_response(MockResponse::Success(vec![]))
        .build()
}

/// The status sources answer `status` of `txid`.
fn mock_answer(txid: &str, status: &str) -> GetStatusForTxidsResult {
    GetStatusForTxidsResult {
        heard: Vec::new(),
        name: "a source".to_string(),
        status: "success".to_string(),
        error: None,
        results: vec![TxStatusDetail {
            txid: txid.to_string(),
            status: status.to_string(),
            ..Default::default()
        }],
    }
}

impl Scene {
    async fn new(kind: Kind, first: First) -> Self {
        let root = PrivateKey::random();
        let identity = root.public_key().to_hex();
        let store = StorageSqlx::in_memory().await.unwrap();
        store.migrate("word", &identity).await.unwrap();
        store.make_available().await.unwrap();
        let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
        let auth = AuthId::with_user_id(&identity, user.user_id);
        let mut scene = Self {
            kind,
            root,
            store,
            auth,
            txid: String::new(),
        };
        scene.headers().await;
        let word = match first {
            Seen => "SEEN_ON_NETWORK",
            Accepted => "RECEIVED",
            NoWord => "",
        };
        if kind == Received {
            let paid = Payment::to(&scene.root);
            scene.txid = paid.txid.clone();
            let (services, _) = net(&paid.txid, Some(arcade(word, &paid.txid)), None);
            let wallet = scene.wallet(services).await;
            let answer = wallet.internalize_action(paid.unmined, Some(ORIGIN)).await;
            let answer = common::answer_word(answer, "the payment");
            assert_eq!(answer, if first == Seen { "accepted" } else { "held" });
            return scene;
        }
        seed::seed_coins(&scene.store, &scene.root, user.user_id, 1, 9_500).await;
        let wallet = scene.wallet(mock("", "unknown")).await;
        let queued = wallet.create_action(real_ladder::pay(true), Some(ORIGIN));
        queued.await.unwrap();
        scene.txid = scene
            .one("SELECT txid FROM transactions WHERE is_outgoing = 1")
            .await;
        if first == NoWord {
            return scene;
        }
        if kind == OwnPosted {
            // The answer names the payment, so it is posted once its txid is
            // known: by the pass that posts what waits.
            let answer = arcade(word, &scene.txid);
            assert_eq!(scene.posted_again(Some(answer), None).await, "waiting");
        } else {
            let word = if first == Seen { "seen" } else { "accepted" };
            let told = scene.store.record_broadcast_seen(&scene.txid, A, word);
            told.await.unwrap();
        }
        scene
    }

    async fn headers(&self) {
        let headers = Arc::new(MockChainTracker::always_valid(800_000));
        self.store.set_chain_tracker(headers).await;
        let gate = self.store.set_max_acceptable_proof_height(800_000);
        gate.await.unwrap();
    }

    async fn wallet<V: bsv_wallet_toolbox_rs::WalletServices + 'static>(
        &self,
        services: V,
    ) -> Wallet<StorageSqlx, V> {
        let wallet = Wallet::new(Some(self.root.clone()), self.store.clone(), services)
            .await
            .unwrap();
        self.headers().await;
        wallet
    }

    async fn one(&self, sql: &'static str) -> String {
        let read = sqlx::query_scalar(sql).bind(&self.txid);
        read.fetch_one(self.store.pool()).await.unwrap()
    }

    async fn tell(&self, by: &str, later: Later) {
        let (store, txid) = (&self.store, self.txid.as_str());
        let pushed = |word| Said {
            word: Some(word),
            ..Default::default()
        };
        match later {
            Later::Refusal => {
                let told = store.mark_transaction_rejected_by(txid, by, false).await;
                told.unwrap();
            }
            Later::DoubleSpend => {
                let told = store.mark_transaction_rejected_by(txid, by, true).await;
                told.unwrap();
            }
            Later::Unknown => {
                let told = store.record_broadcast_status(txid, by, "unknown").await;
                told.unwrap();
            }
            Later::RefusalPushed => {
                let said = pushed(StatusWord::Rejected);
                store.hear_pushed_word(txid, by, &said).await.unwrap();
            }
            Later::DoubleSpendPushed => {
                let said = pushed(StatusWord::DoubleSpend);
                store.hear_pushed_word(txid, by, &said).await.unwrap();
            }
            Later::UnknownPushed => {
                let said = pushed(StatusWord::Unknown);
                store.hear_pushed_word(txid, by, &said).await.unwrap();
            }
        }
    }

    /// The words, whether they are a node's, the row and the request.
    async fn words(&self) -> String {
        words(&self.store, &self.txid).await
    }

    async fn balance(&self) -> u64 {
        let wallet = self.wallet(mock(&self.txid, "unknown")).await;
        wallet.balance().await.unwrap().total
    }

    /// Whether a plain action is offered a coin of the payment. The action is
    /// kept by its caller and aborted after, so the coin is free again.
    async fn pick(&self) -> &'static str {
        let wallet = self.wallet(mock(&self.txid, "unknown")).await;
        match wallet
            .create_action(paying_out(1_000, &[]), Some(ORIGIN))
            .await
        {
            Ok(made) => {
                let reference = made.txid.unwrap().to_string();
                let args = AbortActionArgs { reference };
                let done = self.store.abort_action(&self.auth, args).await;
                assert!(done.unwrap().aborted);
                "offered"
            }
            Err(e) if e.to_string().starts_with("Insufficient funds") => "not offered",
            Err(e) => panic!("{e}"),
        }
    }

    async fn all(&self) -> String {
        let (words, balance) = (self.words().await, self.balance().await);
        format!("{words}; balance {balance}, {}", self.pick().await)
    }

    /// What `abortAction` answers, and whether the payment's input is free.
    async fn abort(&self) -> String {
        let args = AbortActionArgs {
            reference: self.txid.clone(),
        };
        let answer = match self.store.abort_action(&self.auth, args).await {
            Ok(done) if done.aborted => "granted",
            Ok(_) => "left",
            Err(_) => "refused",
        };
        let free: bool = sqlx::query_scalar(
            "SELECT spendable = 1 AND spent_by IS NULL FROM outputs WHERE satoshis = 9500",
        )
        .fetch_one(self.store.pool())
        .await
        .unwrap();
        format!(
            "abort {answer}, coin {}",
            if free { "free" } else { "held" }
        )
    }

    /// The payment, its last post and its last word are a day old.
    async fn a_day_passes(&self) {
        let then = chrono::Utc::now() - chrono::Duration::days(1);
        sqlx::query("UPDATE proven_tx_reqs SET created_at = ? WHERE txid = ?")
            .bind(then)
            .bind(&self.txid)
            .execute(self.store.writer())
            .await
            .unwrap();
        offer_clock::last_post_at(&self.store, &self.txid, then).await;
    }

    /// Both status reviews: the user's and the monitor's.
    async fn reviews(&self) {
        let of_user =
            WalletStorageWriter::review_status(&self.store, &self.auth, chrono::Utc::now());
        of_user.await.unwrap();
        MonitorStorage::review_status(&self.store).await.unwrap();
    }

    /// One whole monitor pass at a new block, a day later; whether it asked
    /// the status sources about the payment, and whether it posted.
    async fn monitor_pass(&self, status: &str) -> String {
        self.a_day_passes().await;
        let services = Arc::new(mock(&self.txid, status));
        self.store.set_services(services.clone());
        let gate = self.store.set_max_acceptable_proof_height(800_001);
        gate.await.unwrap();
        let store = Arc::new(self.store.clone());
        let monitor = Monitor::with_options(store, services.clone(), MonitorOptions::default());
        monitor.run_once().await.unwrap();
        let asked = services
            .call_history()
            .iter()
            .any(|c| c.method == "get_status_for_txids" && c.args[0].contains(&self.txid));
        let posted = services.call_count("post_beef");
        format!("asked {}, posts {posted}", u8::from(asked))
    }

    /// Both passes a day later, each broadcaster refusing what it is posted;
    /// whether the payment was.
    async fn a_refused_day(&self) -> &'static str {
        self.a_day_passes().await;
        let (services, table) = net(
            &self.txid,
            Some(arcade("REJECTED", &self.txid)),
            Some(Answer::json(400, &json!({ "error": "refused" }))),
        );
        self.store.set_services(Arc::new(services));
        let pass = self
            .store
            .send_waiting_transactions(std::time::Duration::from_secs(1));
        pass.await.unwrap();
        self.store.synchronize_transaction_statuses().await.unwrap();
        if posts(&table) > 0 {
            "posted"
        } else {
            "not posted"
        }
    }

    /// The payment is posted again by the pass whose it is: the one that posts
    /// what waits, or the proof pass's offer of a payment no source knows.
    async fn posted_again(&self, a: Option<Answer>, b: Option<Answer>) -> &'static str {
        self.a_day_passes().await;
        let (services, table) = net(&self.txid, a, b);
        self.store.set_services(Arc::new(services));
        let gate = self.store.set_max_acceptable_proof_height(800_001);
        gate.await.unwrap();
        let waits = self
            .one("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .await
            == "unsent";
        if self.kind == Received && !waits {
            self.stores_the_parent().await;
        }
        if waits {
            let pass = self
                .store
                .send_waiting_transactions(std::time::Duration::from_secs(1));
            pass.await.unwrap();
        } else {
            self.store.synchronize_transaction_statuses().await.unwrap();
        }
        assert!(posts(&table) > 0, "{:?}: it was posted", self.kind);
        if waits {
            "waiting"
        } else {
            "offered"
        }
    }

    /// The payment's parent and its proof, which came in its bundle alone, are
    /// rows of the store too: the offer of a payment no source knows is built
    /// from these, or from what a service answers of the parent.
    async fn stores_the_parent(&self) {
        let bundle: Vec<u8> =
            sqlx::query_scalar("SELECT input_beef FROM transactions WHERE txid = ?")
                .bind(&self.txid)
                .fetch_one(self.store.pool())
                .await
                .unwrap();
        let bundle = Beef::from_binary(&bundle).unwrap();
        let parent = bundle.txs().iter().find(|t| t.txid() != self.txid).unwrap();
        let path = &bundle.bumps()[0];
        sqlx::query(
            "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, \
             raw_tx, created_at, updated_at) \
             VALUES (?1, ?2, 0, ?3, ?1, ?4, ?5, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
        )
        .bind(parent.txid().to_string())
        .bind(i64::from(path.block_height))
        .bind("ab".repeat(32))
        .bind(path.to_binary().unwrap())
        .bind(parent.raw_tx().unwrap())
        .execute(self.store.writer())
        .await
        .unwrap();
    }

    /// An action of the wallet spends a coin of the payment, and is taken.
    async fn spent_by_an_action(&self) -> String {
        let wallet = self.wallet(mock(&self.txid, "unknown")).await;
        let mut args: CreateActionArgs = paying_out(1_000, &[]);
        args.options.as_mut().unwrap().no_send = Some(false);
        let made = wallet.create_action(args, Some(ORIGIN)).await.unwrap();
        let action = made.txid.unwrap().to_string();
        let taken = self
            .store
            .update_transaction_status_after_broadcast(&action, &BroadcastOutcome::Success);
        taken.await.unwrap();
        action
    }

    async fn the_spent_coin(&self, action: &str) -> String {
        let (free, by): (bool, Option<String>) = sqlx::query_as(
            "SELECT o.spendable, s.txid FROM outputs o \
             LEFT JOIN transactions s ON s.transaction_id = o.spent_by \
             WHERE o.txid = ? AND o.change = 1",
        )
        .bind(&self.txid)
        .fetch_one(self.store.pool())
        .await
        .unwrap();
        let row: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
            .bind(action)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
        let by = if by.as_deref() == Some(action) {
            "the action"
        } else {
            "another"
        };
        format!(
            "coin spent by {by}, spendable {}, action {row}",
            u8::from(free)
        )
    }

    /// The payment's proof is checked and stored.
    async fn mined(&self) {
        self.headers().await;
        let id = Txid::from_hex(&self.txid).unwrap();
        let path = MerklePath::from_coinbase_txid(id, HEIGHT)
            .to_binary()
            .unwrap();
        let hash = "bb".repeat(32);
        let done = self
            .store
            .ingest_merkle_proof(&self.txid, &path, HEIGHT, &hash, None);
        done.await.unwrap();
    }

    /// The payment's block leaves: what the reorganisation's task does with
    /// each proof of a height, `reprove_anchor` over the mock's headers.
    async fn block_leaves(&self) {
        let services = mock(&self.txid, "unknown");
        let anchors = self.store.find_proven_txs_in_heights(HEIGHT, HEIGHT);
        let anchors = anchors.await.unwrap();
        let anchor = anchors.iter().find(|a| a.txid == self.txid).unwrap();
        let done = reprove_anchor(&self.store, &services, anchor).await;
        assert!(matches!(done, ReproveOutcome::Demoted { .. }), "{done:?}");
    }
}

/// `a_node_holds` and `was_taken` of `src/storage/sqlx/held_receipts.rs` are
/// the crate's own: their conditions are written here again, over the same
/// list of words, for a store that takes a payment on a node's word and holds
/// no rival's proof (asserted).
async fn words(store: &StorageSqlx, txid: &str) -> String {
    let source = include_str!("../src/storage/sqlx/held_receipts.rs");
    assert!(source.contains("const NODE_WORDS: &str = \"'seen', 'mined'\";"));
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT provider, status FROM broadcast_seen WHERE txid = ? ORDER BY provider",
    )
    .bind(txid)
    .fetch_all(store.pool())
    .await
    .unwrap();
    let (node, proof, beaten): (bool, bool, bool) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM broadcast_seen WHERE txid = ?1 \
                        AND status IN ('seen', 'mined')), \
                EXISTS (SELECT 1 FROM proven_txs p JOIN proof_root_checks c \
                        ON c.txid = p.txid AND c.height = p.height \
                        AND c.merkle_root = lower(p.merkle_root) \
                        AND length(p.raw_tx) <> 64 WHERE p.txid = ?1), \
                EXISTS (SELECT 1 FROM action_relations WHERE kind = 'beatenBy') \
                OR EXISTS (SELECT 1 FROM monitor_state WHERE key = 'received_take')",
    )
    .bind(txid)
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert!(!beaten);
    let (row, request): (String, String) = sqlx::query_as(
        "SELECT t.status, r.status FROM transactions t \
         JOIN proven_tx_reqs r ON r.txid = t.txid WHERE t.txid = ?",
    )
    .bind(txid)
    .fetch_one(store.pool())
    .await
    .unwrap();
    let rows: Vec<String> = rows
        .iter()
        .map(|(by, word)| format!("{by}={word}"))
        .collect();
    let holds = u8::from(node || proof);
    format!(
        "[{}] node {holds} taken {holds}, {row}/{request}",
        rows.join(" ")
    )
}

/// What each of `scenes` reads, in their order. They run beside each other, on
/// this one thread, each over a store of its own: a receipt that no node
/// answers for waits out the services' whole wait for one, and so all of them
/// wait it out once, not one after another.
async fn side_by_side<T>(scenes: impl Iterator<Item = impl Future<Output = T>>) -> Vec<T> {
    // Boxed: a scene is a large future.
    futures::future::join_all(scenes.map(Box::pin)).await
}

/// The lines read are those told, in order.
fn told(read: &[String], told: &[&str]) {
    for line in read {
        println!("{line}");
    }
    assert_eq!(read, told);
}

// ---------------------------------------------------------------- scene 1

async fn same_service(kind: Kind) -> Vec<String> {
    let mut read = Vec::new();
    for first in [Seen, Accepted] {
        let scene = Scene::new(kind, first).await;
        read.push(format!(
            "{first:?}: {}; {}",
            scene.words().await,
            scene.abort().await
        ));
        for later in LATER {
            let scene = Scene::new(kind, first).await;
            scene.tell(A, later).await;
            let words = scene.words().await;
            read.push(format!(
                "{first:?}, {later:?}: {words}; {}",
                scene.abort().await
            ));
        }
    }
    read
}

#[tokio::test]
async fn scene_1_own_posted_the_first_word_is_kept_beside_a_later_one_and_the_abort_stays_refused()
{
    told(&same_service(OwnPosted).await, &[
        "Seen: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, Refusal: [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, RefusalPushed: [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, DoubleSpend: [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, DoubleSpendPushed: [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, Unknown: [ArcadeV2=unknown kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, UnknownPushed: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Accepted: [ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, Refusal: [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, RefusalPushed: [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, DoubleSpend: [ArcadeV2=doubleSpend kept:ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, DoubleSpendPushed: [ArcadeV2=doubleSpend kept:ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, Unknown: [ArcadeV2=unknown kept:ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, UnknownPushed: [ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
    ]);
}

#[tokio::test]
async fn scene_1_own_memory_alone_the_first_word_is_kept_beside_a_later_one_and_the_abort_stays_refused(
) {
    told(&same_service(OwnMemoryAlone).await, &[
        "Seen: [ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, Refusal: [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, RefusalPushed: [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, DoubleSpend: [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, DoubleSpendPushed: [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, Unknown: [ArcadeV2=unknown kept:ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, UnknownPushed: [ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Accepted: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, Refusal: [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, RefusalPushed: [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, DoubleSpend: [ArcadeV2=doubleSpend kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, DoubleSpendPushed: [ArcadeV2=doubleSpend kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, Unknown: [ArcadeV2=unknown kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, UnknownPushed: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
    ]);
}

#[tokio::test]
async fn scene_1_received_seen_is_kept_beside_a_later_word_and_the_coin_stays_offered() {
    let of = |first, later: Option<Later>| async move {
        let scene = Scene::new(Received, first).await;
        let Some(later) = later else {
            return vec![format!("{first:?}: {}", scene.all().await)];
        };
        scene.tell(A, later).await;
        let mut read = vec![format!("{first:?}, {later:?}: {}", scene.all().await)];
        scene.reviews().await;
        read.push(format!("  reviewed: {}", scene.all().await));
        for status in ["unknown", "known"] {
            let pass = scene.monitor_pass(status).await;
            read.push(format!(
                "  a pass, sources say {status} ({pass}): {}",
                scene.all().await
            ));
        }
        read
    };
    let laters = || std::iter::once(None).chain(LATER.map(Some));
    let scenes = [Seen, Accepted].map(|first| laters().map(move |later| of(first, later)));
    let read = side_by_side(scenes.into_iter().flatten()).await.concat();
    told(&read, &[
        "Seen: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, Refusal: [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  reviewed: [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say unknown (asked 1, posts 0): [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, RefusalPushed: [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  reviewed: [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say unknown (asked 1, posts 0): [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, DoubleSpend: [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  reviewed: [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say unknown (asked 1, posts 0): [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, DoubleSpendPushed: [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  reviewed: [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say unknown (asked 1, posts 0): [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, Unknown: [ArcadeV2=unknown kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  reviewed: [ArcadeV2=unknown kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say unknown (asked 1, posts 0): [ArcadeV2=unknown kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=unknown kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, UnknownPushed: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  reviewed: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say unknown (asked 1, posts 0): [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Accepted: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "Accepted, Refusal: [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  reviewed: [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say unknown (asked 1, posts 1): [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=rejected chain=seen kept:ArcadeV2=accepted] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Accepted, RefusalPushed: [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  reviewed: [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say unknown (asked 1, posts 1): [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=rejected chain=seen kept:ArcadeV2=accepted] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Accepted, DoubleSpend: [ArcadeV2=doubleSpend kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  reviewed: [ArcadeV2=doubleSpend kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say unknown (asked 1, posts 1): [ArcadeV2=doubleSpend kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=doubleSpend chain=seen kept:ArcadeV2=accepted] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Accepted, DoubleSpendPushed: [ArcadeV2=doubleSpend kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  reviewed: [ArcadeV2=doubleSpend kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say unknown (asked 1, posts 1): [ArcadeV2=doubleSpend kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=doubleSpend chain=seen kept:ArcadeV2=accepted] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Accepted, Unknown: [ArcadeV2=unknown kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  reviewed: [ArcadeV2=unknown kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say unknown (asked 1, posts 1): [ArcadeV2=unknown kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=unknown chain=seen kept:ArcadeV2=accepted] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Accepted, UnknownPushed: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  reviewed: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say unknown (asked 1, posts 1): [ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "  a pass, sources say known (asked 1, posts 0): [ArcadeV2=accepted chain=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
    ]);
}

#[tokio::test]
async fn scene_1_received_a_coin_already_spent_stays_as_it_is_when_a_later_word_comes() {
    let mut read = Vec::new();
    for later in [Later::Refusal, Later::DoubleSpend, Later::Unknown] {
        let scene = Scene::new(Received, Seen).await;
        let action = scene.spent_by_an_action().await;
        let line = |s: String, c: String, b: u64| format!("{s}; {c}; balance {b}");
        let now = || async {
            line(
                scene.words().await,
                scene.the_spent_coin(&action).await,
                scene.balance().await,
            )
        };
        read.push(format!("spent: {}", now().await));
        scene.tell(A, later).await;
        read.push(format!(
            "{later:?}: {}; change {}",
            now().await,
            scene.pick().await
        ));
        scene.reviews().await;
        read.push(format!(
            "  reviewed: {}; change {}",
            now().await,
            scene.pick().await
        ));
        let pass = scene.monitor_pass("unknown").await;
        read.push(format!(
            "  a pass ({pass}): {}; change {}",
            now().await,
            scene.pick().await
        ));
    }
    told(&read, &[
        "spent: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477",
        "Refusal: [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477; change offered",
        "  reviewed: [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477; change offered",
        "  a pass (asked 1, posts 0): [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477; change offered",
        "spent: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477",
        "DoubleSpend: [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477; change offered",
        "  reviewed: [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477; change offered",
        "  a pass (asked 1, posts 0): [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477; change offered",
        "spent: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477",
        "Unknown: [ArcadeV2=unknown kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477; change offered",
        "  reviewed: [ArcadeV2=unknown kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477; change offered",
        "  a pass (asked 1, posts 0): [ArcadeV2=unknown kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; coin spent by the action, spendable 0, action unproven; balance 3477; change offered",
    ]);
}

// ---------------------------------------------------------------- scene 2

/// What service A answers a later post.
fn answers(txid: &str) -> Vec<(&'static str, Answer)> {
    vec![
        ("refusal", recorded(ARCADE, Says::Refuses, txid)),
        ("REJECTED", arcade("REJECTED", txid)),
        ("double spend", recorded(ARCADE, Says::DoubleSpend, txid)),
        ("UNKNOWN", arcade("UNKNOWN", txid)),
        ("503", Answer::status(503, "")),
    ]
}

async fn later_post(kind: Kind) -> Vec<String> {
    let of = |first, i| async move {
        let scene = Scene::new(kind, first).await;
        let (name, answer) = answers(&scene.txid).swap_remove(i);
        let road = scene.posted_again(Some(answer), None).await;
        let after = if kind == Received {
            scene.all().await
        } else {
            format!("{}; {}", scene.words().await, scene.abort().await)
        };
        format!("{first:?}, {road}, {name}: {after}")
    };
    let scenes = [Seen, Accepted].map(|first| (0..5).map(move |i| of(first, i)));
    side_by_side(scenes.into_iter().flatten()).await
}

#[tokio::test]
async fn scene_2_own_posted_the_answer_to_a_later_post_leaves_the_word() {
    told(&later_post(OwnPosted).await, &[
        "Seen, offered, refusal: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, offered, REJECTED: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, offered, double spend: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, offered, UNKNOWN: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, offered, 503: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Accepted, offered, refusal: [ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, offered, REJECTED: [ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, offered, double spend: [ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, offered, UNKNOWN: [ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, offered, 503: [ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
    ]);
}

#[tokio::test]
async fn scene_2_own_memory_alone_the_answer_to_a_later_post_leaves_the_word() {
    told(&later_post(OwnMemoryAlone).await, &[
        "Seen, waiting, refusal: [ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, waiting, REJECTED: [ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, waiting, double spend: [ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, waiting, UNKNOWN: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, waiting, 503: [ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Accepted, waiting, refusal: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, waiting, REJECTED: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, waiting, double spend: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, waiting, UNKNOWN: [ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, waiting, 503: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
    ]);
}

#[tokio::test]
async fn scene_2_received_the_answer_to_a_later_post_leaves_the_word() {
    told(&later_post(Received).await, &[
        "Seen, offered, refusal: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, offered, REJECTED: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, offered, double spend: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, offered, UNKNOWN: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, offered, 503: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Accepted, waiting, refusal: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "Accepted, waiting, REJECTED: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "Accepted, waiting, double spend: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "Accepted, waiting, UNKNOWN: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "Accepted, waiting, 503: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
    ]);
}

/// The post of an action built on the payment, ten minutes after A's word:
/// the services ask A about the payment, by its id. One that A says it has not
/// goes with its child (`/txs`); one it still says it has does not (`/tx`).
#[tokio::test]
async fn scene_2_the_read_of_a_payment_by_its_id_before_a_child_is_posted_keeps_seen_and_sends_the_parent(
) {
    let mut read = Vec::new();
    for kind in [OwnPosted, Received] {
        for (name, says) in [
            ("SEEN_ON_NETWORK", Some("SEEN_ON_NETWORK")),
            ("404", None),
            ("REJECTED", Some("REJECTED")),
            ("DOUBLE_SPEND_ATTEMPTED", Some("DOUBLE_SPEND_ATTEMPTED")),
        ] {
            let scene = Scene::new(kind, Seen).await;
            let request = "SELECT status FROM proven_tx_reqs WHERE txid = ?";
            let request = (request, scene.one(request).await);
            scene.a_day_passes().await;
            let table = LoopbackTable::new();
            table.on("POST", ARCADE, "/tx", arcade("SEEN_ON_NETWORK", ""));
            let two = json!({ "submitted": 2, "duplicates": 0, "total": 2 });
            table.on("POST", ARCADE, "/txs", Answer::json(202, &two));
            let status = says.map_or(Answer::status(404, ""), |w| arcade(w, &scene.txid));
            table.on("GET", ARCADE, &format!("/tx/{}", scene.txid), status);
            let one_by_one = (Mode::Arcade, PostBeefMode::UntilSuccess);
            let wallet = scene.wallet(over(one_by_one, &table)).await;
            let args = real_ladder::pay(false);
            wallet.create_action(args, Some(ORIGIN)).await.unwrap();
            let sent = table.requests();
            let sent: Vec<&str> = sent
                .iter()
                .filter(|r| r.starts_with("POST ") && r.contains(ARCADE))
                .filter_map(|r| r.rsplit('/').next())
                .collect();
            assert_eq!(scene.one(request.0).await, request.1);
            read.push(format!(
                "{kind:?}, {name}: posted to /{}; {}; balance {}",
                sent.join(" /"),
                scene.words().await,
                scene.balance().await
            ));
        }
    }
    told(&read, &[
        "OwnPosted, SEEN_ON_NETWORK: posted to /tx; [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 7454",
        "OwnPosted, 404: posted to /txs; [ArcadeV2=unknown kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 7454",
        "OwnPosted, REJECTED: posted to /txs; [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 7454",
        "OwnPosted, DOUBLE_SPEND_ATTEMPTED: posted to /txs; [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 7454",
        "Received, SEEN_ON_NETWORK: posted to /tx; [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 3477",
        "Received, 404: posted to /txs; [ArcadeV2=unknown kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 3477",
        "Received, REJECTED: posted to /txs; [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 3477",
        "Received, DOUBLE_SPEND_ATTEMPTED: posted to /txs; [ArcadeV2=doubleSpend kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 3477",
    ]);
}

// ---------------------------------------------------------------- scene 3

async fn two_services(kind: Kind) -> Vec<String> {
    let of = |first, later: Option<Later>| async move {
        let scene = Scene::new(kind, first).await;
        let Some(later) = later else {
            let refusal = recorded(BITAILS, Says::Refuses, &scene.txid);
            let road = scene.posted_again(None, Some(refusal)).await;
            let words = scene.words().await;
            return format!("{first:?}, {road}, B refuses: {words}");
        };
        scene.tell(B, later).await;
        let after = if kind == Received {
            scene.all().await
        } else {
            format!("{}; {}", scene.words().await, scene.abort().await)
        };
        format!("{first:?}, {later:?} of B: {after}")
    };
    let laters = || LATER.map(Some).into_iter().chain([None]);
    let scenes = [Seen, Accepted].map(|first| laters().map(move |later| of(first, later)));
    side_by_side(scenes.into_iter().flatten()).await
}

#[tokio::test]
async fn scene_3_own_posted_the_word_of_another_service_leaves_the_first() {
    told(&two_services(OwnPosted).await, &[
        "Seen, Refusal of B: [ArcadeV2=seen Bitails=rejected] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, RefusalPushed of B: [ArcadeV2=seen Bitails=rejected] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, DoubleSpend of B: [ArcadeV2=seen Bitails=doubleSpend] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, DoubleSpendPushed of B: [ArcadeV2=seen Bitails=doubleSpend] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, Unknown of B: [ArcadeV2=seen Bitails=unknown] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, UnknownPushed of B: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; abort refused, coin held",
        "Seen, offered, B refuses: [ArcadeV2=seen] node 1 taken 1, unproven/unmined",
        "Accepted, Refusal of B: [ArcadeV2=accepted Bitails=rejected] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, RefusalPushed of B: [ArcadeV2=accepted Bitails=rejected] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, DoubleSpend of B: [ArcadeV2=accepted Bitails=doubleSpend] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, DoubleSpendPushed of B: [ArcadeV2=accepted Bitails=doubleSpend] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, Unknown of B: [ArcadeV2=accepted Bitails=unknown] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, UnknownPushed of B: [ArcadeV2=accepted] node 0 taken 0, unproven/unmined; abort refused, coin held",
        "Accepted, offered, B refuses: [ArcadeV2=accepted] node 0 taken 0, unproven/unmined",
    ]);
}

#[tokio::test]
async fn scene_3_own_memory_alone_the_word_of_another_service_leaves_the_first() {
    told(&two_services(OwnMemoryAlone).await, &[
        "Seen, Refusal of B: [ArcadeV2=seen Bitails=rejected] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, RefusalPushed of B: [ArcadeV2=seen Bitails=rejected] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, DoubleSpend of B: [ArcadeV2=seen Bitails=doubleSpend] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, DoubleSpendPushed of B: [ArcadeV2=seen Bitails=doubleSpend] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, Unknown of B: [ArcadeV2=seen Bitails=unknown] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, UnknownPushed of B: [ArcadeV2=seen] node 1 taken 1, sending/unsent; abort refused, coin held",
        "Seen, waiting, B refuses: [ArcadeV2=seen] node 1 taken 1, sending/unsent",
        "Accepted, Refusal of B: [ArcadeV2=accepted Bitails=rejected] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, RefusalPushed of B: [ArcadeV2=accepted Bitails=rejected] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, DoubleSpend of B: [ArcadeV2=accepted Bitails=doubleSpend] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, DoubleSpendPushed of B: [ArcadeV2=accepted Bitails=doubleSpend] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, Unknown of B: [ArcadeV2=accepted Bitails=unknown] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, UnknownPushed of B: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; abort refused, coin held",
        "Accepted, waiting, B refuses: [ArcadeV2=accepted] node 0 taken 0, sending/unsent",
    ]);
}

#[tokio::test]
async fn scene_3_received_the_word_of_another_service_leaves_the_first() {
    told(&two_services(Received).await, &[
        "Seen, Refusal of B: [ArcadeV2=seen Bitails=rejected] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, RefusalPushed of B: [ArcadeV2=seen Bitails=rejected] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, DoubleSpend of B: [ArcadeV2=seen Bitails=doubleSpend] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, DoubleSpendPushed of B: [ArcadeV2=seen Bitails=doubleSpend] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, Unknown of B: [ArcadeV2=seen Bitails=unknown] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, UnknownPushed of B: [ArcadeV2=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, offered, B refuses: [ArcadeV2=seen] node 1 taken 1, unproven/unmined",
        "Accepted, Refusal of B: [ArcadeV2=accepted Bitails=rejected] node 0 taken 0, sending/unsent; balance 0, not offered",
        "Accepted, RefusalPushed of B: [ArcadeV2=accepted Bitails=rejected] node 0 taken 0, sending/unsent; balance 0, not offered",
        "Accepted, DoubleSpend of B: [ArcadeV2=accepted Bitails=doubleSpend] node 0 taken 0, sending/unsent; balance 0, not offered",
        "Accepted, DoubleSpendPushed of B: [ArcadeV2=accepted Bitails=doubleSpend] node 0 taken 0, sending/unsent; balance 0, not offered",
        "Accepted, Unknown of B: [ArcadeV2=accepted Bitails=unknown] node 0 taken 0, sending/unsent; balance 0, not offered",
        "Accepted, UnknownPushed of B: [ArcadeV2=accepted] node 0 taken 0, sending/unsent; balance 0, not offered",
        "Accepted, waiting, B refuses: [ArcadeV2=accepted] node 0 taken 0, sending/unsent",
    ]);
}

// ---------------------------------------------------------------- scene 4

async fn a_block_leaves(kind: Kind) -> Vec<String> {
    let mut read = Vec::new();
    for (first, told_mined) in [(Seen, false), (Seen, true), (Accepted, false)] {
        let scene = Scene::new(kind, first).await;
        let name = if told_mined {
            format!("{first:?}, then MINED pushed by A")
        } else {
            format!("{first:?}")
        };
        if told_mined {
            let told = scene.store.record_broadcast_status(&scene.txid, A, "mined");
            told.await.unwrap();
        }
        scene.mined().await;
        read.push(format!("{name}: proven: {}", scene.all().await));
        if kind != Received {
            read.push(format!("  {}", scene.abort().await));
        }
        scene.block_leaves().await;
        read.push(format!("  the block left: {}", scene.all().await));
        if kind != Received {
            read.push(format!("  {}", scene.abort().await));
        }
        scene.reviews().await;
        read.push(format!("  reviewed: {}", scene.all().await));
        let pass = scene.monitor_pass("unknown").await;
        read.push(format!("  a pass ({pass}): {}", scene.all().await));
        if kind != Received {
            read.push(format!("  {}", scene.abort().await));
        }
    }
    read
}

#[tokio::test]
async fn scene_4_own_posted_a_block_that_leaves_is_kept_as_a_word_and_the_payment_is_offered_again()
{
    told(&a_block_leaves(OwnPosted).await, &[
        "Seen: proven: [ArcadeV2=seen chain=mined] node 1 taken 1, completed/completed; balance 8477, offered",
        "  abort refused, coin held",
        "  the block left: [ArcadeV2=seen replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
        "  reviewed: [ArcadeV2=seen replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  a pass (asked 1, posts 1): [ArcadeV2=seen replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
        "Seen, then MINED pushed by A: proven: [ArcadeV2=mined chain=mined] node 1 taken 1, completed/completed; balance 8477, offered",
        "  abort refused, coin held",
        "  the block left: [replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
        "  reviewed: [replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  a pass (asked 1, posts 1): [replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
        "Accepted: proven: [ArcadeV2=accepted chain=mined] node 1 taken 1, completed/completed; balance 8477, offered",
        "  abort refused, coin held",
        "  the block left: [ArcadeV2=accepted replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
        "  reviewed: [ArcadeV2=accepted replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  a pass (asked 1, posts 1): [ArcadeV2=accepted replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
    ]);
}

#[tokio::test]
async fn scene_4_own_memory_alone_a_block_that_leaves_is_kept_as_a_word_and_the_payment_is_offered_again(
) {
    told(&a_block_leaves(OwnMemoryAlone).await, &[
        "Seen: proven: [ArcadeV2=seen chain=mined] node 1 taken 1, completed/completed; balance 8477, offered",
        "  abort refused, coin held",
        "  the block left: [ArcadeV2=seen replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
        "  reviewed: [ArcadeV2=seen replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  a pass (asked 1, posts 1): [ArcadeV2=seen replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
        "Seen, then MINED pushed by A: proven: [ArcadeV2=mined chain=mined] node 1 taken 1, completed/completed; balance 8477, offered",
        "  abort refused, coin held",
        "  the block left: [replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
        "  reviewed: [replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  a pass (asked 1, posts 1): [replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
        "Accepted: proven: [ArcadeV2=accepted chain=mined] node 1 taken 1, completed/completed; balance 8477, offered",
        "  abort refused, coin held",
        "  the block left: [ArcadeV2=accepted replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
        "  reviewed: [ArcadeV2=accepted replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  a pass (asked 1, posts 1): [ArcadeV2=accepted replaced-block=seen] node 1 taken 1, unproven/unmined; balance 8477, offered",
        "  abort refused, coin held",
    ]);
}

#[tokio::test]
async fn scene_4_received_a_block_that_leaves_is_kept_as_a_word() {
    told(&a_block_leaves(Received).await, &[
        "Seen: proven: [ArcadeV2=seen chain=mined] node 1 taken 1, completed/completed; balance 4500, offered",
        "  the block left: [ArcadeV2=seen replaced-block=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  reviewed: [ArcadeV2=seen replaced-block=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass (asked 1, posts 0): [ArcadeV2=seen replaced-block=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Seen, then MINED pushed by A: proven: [ArcadeV2=mined chain=mined] node 1 taken 1, completed/completed; balance 4500, offered",
        "  the block left: [replaced-block=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  reviewed: [replaced-block=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass (asked 1, posts 0): [replaced-block=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "Accepted: proven: [ArcadeV2=accepted chain=mined] node 1 taken 1, completed/completed; balance 4500, offered",
        "  the block left: [ArcadeV2=accepted replaced-block=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  reviewed: [ArcadeV2=accepted replaced-block=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
        "  a pass (asked 1, posts 0): [ArcadeV2=accepted replaced-block=seen] node 1 taken 1, unproven/unmined; balance 4500, offered",
    ]);
}

// ---------------------------------------------------------------- scene 5

/// A payment to `root` in two bundles: its parent with no proof (`unmined`),
/// and the same parent with one (`mined`, which here names the parent's).
fn two_bundles(root: &PrivateKey) -> Payment {
    let (over_unproven, txid) = over_an_unproven_parent(root);
    let from = Beef::from_binary(&over_unproven.tx).unwrap();
    let id = Txid::from_hex(&txid).unwrap();
    let raw = |id: &Txid| from.find_txid(*id).unwrap().raw_tx().unwrap().to_vec();
    let paid = bsv_rs::transaction::Transaction::from_binary(&raw(&id)).unwrap();
    let parent = Txid::from_hex(&paid.inputs()[0].get_source_txid().unwrap().to_string()).unwrap();
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(parent, HEIGHT));
    beef.merge_raw_tx(raw(&parent), Some(bump)).unwrap();
    beef.merge_raw_tx(raw(&id), None).unwrap();
    let mut over_proven = over_unproven.clone();
    over_proven.tx = beef.to_binary_atomic(id).unwrap();
    Payment {
        txid,
        unmined: over_unproven,
        mined: over_proven,
    }
}

async fn arrival(w: &World) -> String {
    let read: Option<Option<bool>> = sqlx::query_scalar(
        "SELECT a.over_unproven FROM transactions t \
         LEFT JOIN action_records a ON a.transaction_id = t.transaction_id WHERE t.txid = ?",
    )
    .bind(&w.paid.txid)
    .fetch_optional(w.store().pool())
    .await
    .unwrap();
    match read.flatten() {
        Some(true) => "over unproven",
        Some(false) => "over proven",
        None => "none",
    }
    .to_string()
}

#[derive(Clone, Copy, PartialEq)]
enum Bundle {
    Proven,
    Unproven,
}

async fn arrivals(first: Bundle, erased: bool, second: Bundle, reopened: bool) -> Vec<String> {
    let mut read = Vec::new();
    for (road, named) in [
        (Road::Pick, Named::Nothing),
        (Road::MustSpend, Named::Nothing),
        (Road::Allocator, Named::Nothing),
        (Road::Pick, Named::Whole),
        (Road::Pick, Named::ThisPayment),
    ] {
        let root = PrivateKey::random();
        let paid = two_bundles(&root);
        let store = common::in_memory(&root.public_key().to_hex()).await;
        let least = ReceivedTake::Node;
        let w = World::over(store, root, paid, &[Post::Silent], &["unknown"], least).await;
        let w = &w;
        let present = |bundle| async move {
            let answer = if bundle == Bundle::Proven {
                w.presented_mined().await
            } else {
                w.presented().await
            };
            format!("{answer}, record {}", arrival(w).await)
        };
        let mut steps = vec![format!("first {}", present(first).await)];
        if erased {
            w.run("DELETE FROM action_records").await;
            steps.push(format!("erased, record {}", arrival(w).await));
        }
        steps.push(format!("again {}", present(second).await));
        if reopened {
            w.store().make_available().await.unwrap();
            steps.push(format!("opened again, record {}", arrival(w).await));
        }
        w.push().await;
        steps.push(format!("held by a node, record {}", arrival(w).await));
        if read.is_empty() {
            read.push(steps.join("; "));
        }
        let did = w.does_naming(road, named).await;
        read.push(format!("  {road:?}, naming {named:?}: {did:?}"));
    }
    read
}

#[tokio::test]
async fn scene_5_a_first_over_a_proven_parent_a_plain_spend_takes_the_coin() {
    told(&arrivals(Bundle::Proven, false, Bundle::Unproven, false).await, &[
        "first held, record over proven; again held, record over proven; held by a node, record over proven",
        "  Pick, naming Nothing: Spent { labelled: true }",
        "  MustSpend, naming Nothing: Spent { labelled: true }",
        "  Allocator, naming Nothing: Spent { labelled: true }",
        "  Pick, naming Whole: Spent { labelled: true }",
        "  Pick, naming ThisPayment: Spent { labelled: true }",
    ]);
}

#[tokio::test]
async fn scene_5_b_first_over_an_unproven_parent_a_plain_spend_is_offered_nothing() {
    told(&arrivals(Bundle::Unproven, false, Bundle::Proven, false).await, &[
        "first held, record over unproven; again held, record over unproven; held by a node, record over unproven",
        "  Pick, naming Nothing: NotOffered",
        "  MustSpend, naming Nothing: PaymentHeld",
        "  Allocator, naming Nothing: NotOffered",
        "  Pick, naming Whole: Spent { labelled: true }",
        "  Pick, naming ThisPayment: Spent { labelled: true }",
    ]);
}

#[tokio::test]
async fn scene_5_c_no_record_then_over_a_proven_parent_a_plain_spend_is_offered_nothing() {
    let mut read = arrivals(Bundle::Unproven, true, Bundle::Proven, false).await;
    read.extend(arrivals(Bundle::Unproven, true, Bundle::Proven, true).await);
    told(&read, &[
        "first held, record over unproven; erased, record none; again held, record none; held by a node, record none",
        "  Pick, naming Nothing: NotOffered",
        "  MustSpend, naming Nothing: PaymentHeld",
        "  Allocator, naming Nothing: NotOffered",
        "  Pick, naming Whole: Spent { labelled: true }",
        "  Pick, naming ThisPayment: Spent { labelled: true }",
        "first held, record over unproven; erased, record none; again held, record none; opened again, record over unproven; held by a node, record over unproven",
        "  Pick, naming Nothing: NotOffered",
        "  MustSpend, naming Nothing: PaymentHeld",
        "  Allocator, naming Nothing: NotOffered",
        "  Pick, naming Whole: Spent { labelled: true }",
        "  Pick, naming ThisPayment: Spent { labelled: true }",
    ]);
}

#[tokio::test]
async fn scene_5_d_no_record_then_over_an_unproven_parent_a_plain_spend_is_offered_nothing() {
    let mut read = arrivals(Bundle::Unproven, true, Bundle::Unproven, false).await;
    read.extend(arrivals(Bundle::Unproven, true, Bundle::Unproven, true).await);
    told(&read, &[
        "first held, record over unproven; erased, record none; again held, record none; held by a node, record none",
        "  Pick, naming Nothing: NotOffered",
        "  MustSpend, naming Nothing: PaymentHeld",
        "  Allocator, naming Nothing: NotOffered",
        "  Pick, naming Whole: Spent { labelled: true }",
        "  Pick, naming ThisPayment: Spent { labelled: true }",
        "first held, record over unproven; erased, record none; again held, record none; opened again, record over unproven; held by a node, record over unproven",
        "  Pick, naming Nothing: NotOffered",
        "  MustSpend, naming Nothing: PaymentHeld",
        "  Allocator, naming Nothing: NotOffered",
        "  Pick, naming Whole: Spent { labelled: true }",
        "  Pick, naming ThisPayment: Spent { labelled: true }",
    ]);
}

/// Beside the four: the row's kept bundle is over a proven parent, and the
/// one presented again is not.
#[tokio::test]
async fn scene_5_e_no_record_the_kept_bundle_decides_once_the_store_is_opened_again() {
    let mut read = arrivals(Bundle::Proven, true, Bundle::Unproven, false).await;
    read.extend(arrivals(Bundle::Proven, true, Bundle::Unproven, true).await);
    told(&read, &[
        "first held, record over proven; erased, record none; again held, record none; held by a node, record none",
        "  Pick, naming Nothing: NotOffered",
        "  MustSpend, naming Nothing: PaymentHeld",
        "  Allocator, naming Nothing: NotOffered",
        "  Pick, naming Whole: Spent { labelled: true }",
        "  Pick, naming ThisPayment: Spent { labelled: true }",
        "first held, record over proven; erased, record none; again held, record none; opened again, record over proven; held by a node, record over proven",
        "  Pick, naming Nothing: Spent { labelled: true }",
        "  MustSpend, naming Nothing: Spent { labelled: true }",
        "  Allocator, naming Nothing: Spent { labelled: true }",
        "  Pick, naming Whole: Spent { labelled: true }",
        "  Pick, naming ThisPayment: Spent { labelled: true }",
    ]);
}

// ---------------------------------------------------------------- scene 6

impl Scene {
    /// The pass that posts what waits, alone: A answers `a`, and both
    /// explorers refuse with nothing kept.
    async fn posted_and_refused(&self, a: Says) {
        self.a_day_passes().await;
        let table = LoopbackTable::new();
        for (host, path, says) in [
            (ARCADE, "/tx", a),
            (BITAILS, "/tx/broadcast/multi", Says::Refuses),
            (WOC, "/v1/bsv/main/tx/raw", Says::Refuses),
        ] {
            table.on("POST", host, path, recorded(host, says, &self.txid));
        }
        self.store.set_services(Arc::new(over(ALL, &table)));
        let pass = self
            .store
            .send_waiting_transactions(std::time::Duration::from_secs(1));
        pass.await.unwrap();
        assert_eq!(posts(&table), 3);
    }

    /// What the post record keeps of A, and what the abort then answers.
    async fn kept_of_a(&self) -> String {
        let history = "SELECT history FROM proven_tx_reqs WHERE txid = ?";
        let history: serde_json::Value = serde_json::from_str(&self.one(history).await).unwrap();
        let word = &history["posts"]["words"][A];
        let (answer, nothing) = (word["answer"].as_str(), &word["keepsNothing"]);
        let answer = answer.unwrap_or("null");
        let abort = self.abort().await;
        format!("answer {answer}, keeps nothing {nothing}; {abort}")
    }
}

/// `DOUBLE_SPEND_ATTEMPTED` says that the service keeps both transactions. It
/// holds the payment the same whichever way it is heard, and the report of a
/// later post, out alone, settles it the same.
#[tokio::test]
async fn scene_6_a_double_spend_word_is_kept_the_same_pushed_or_in_a_posts_answer() {
    let mut read = Vec::new();
    for how in ["never posted", "refused", "in the answer"] {
        for pushed in [
            None,
            Some(Later::DoubleSpendPushed),
            Some(Later::RefusalPushed),
        ] {
            for again in [false, true] {
                let scene = Scene::new(OwnMemoryAlone, NoWord).await;
                match how {
                    "refused" => scene.posted_and_refused(Says::Refuses).await,
                    "in the answer" => scene.posted_and_refused(Says::DoubleSpend).await,
                    _ => {}
                }
                if let Some(pushed) = pushed {
                    scene.tell(A, pushed).await;
                }
                if again {
                    scene.posted_and_refused(Says::Refuses).await;
                }
                let then = if again {
                    ", then a post refused by all"
                } else {
                    ""
                };
                let pushed = pushed.map_or("nothing".to_string(), |p| format!("{p:?}"));
                let kept = scene.kept_of_a().await;
                read.push(format!("{how}, {pushed}{then}: {kept}"));
            }
        }
    }
    told(&read, &[
        "never posted, nothing: answer null, keeps nothing null; abort granted, coin free",
        "never posted, nothing, then a post refused by all: answer serviceError, keeps nothing true; abort granted, coin free",
        "never posted, DoubleSpendPushed: answer doubleSpend, keeps nothing false; abort refused, coin held",
        "never posted, DoubleSpendPushed, then a post refused by all: answer serviceError, keeps nothing true; abort granted, coin free",
        "never posted, RefusalPushed: answer null, keeps nothing null; abort granted, coin free",
        "never posted, RefusalPushed, then a post refused by all: answer serviceError, keeps nothing true; abort granted, coin free",
        "refused, nothing: answer serviceError, keeps nothing true; abort granted, coin free",
        "refused, nothing, then a post refused by all: answer serviceError, keeps nothing true; abort granted, coin free",
        "refused, DoubleSpendPushed: answer doubleSpend, keeps nothing false; abort refused, coin held",
        "refused, DoubleSpendPushed, then a post refused by all: answer serviceError, keeps nothing true; abort granted, coin free",
        "refused, RefusalPushed: answer serviceError, keeps nothing true; abort granted, coin free",
        "refused, RefusalPushed, then a post refused by all: answer serviceError, keeps nothing true; abort granted, coin free",
        "in the answer, nothing: answer doubleSpend, keeps nothing false; abort refused, coin held",
        "in the answer, nothing, then a post refused by all: answer serviceError, keeps nothing true; abort granted, coin free",
        "in the answer, DoubleSpendPushed: answer doubleSpend, keeps nothing false; abort refused, coin held",
        "in the answer, DoubleSpendPushed, then a post refused by all: answer serviceError, keeps nothing true; abort granted, coin free",
        "in the answer, RefusalPushed: answer doubleSpend, keeps nothing false; abort refused, coin held",
        "in the answer, RefusalPushed, then a post refused by all: answer serviceError, keeps nothing true; abort granted, coin free",
    ]);
}

// ---------------------------------------------------------------- scene 7

/// A payment no service ever said it has is given up as before, whatever
/// refusal or "unknown" is on record.
#[tokio::test]
async fn scene_7_a_payment_no_service_said_it_has_is_aborted() {
    let mut read = Vec::new();
    for later in [
        None,
        Some(Later::Refusal),
        Some(Later::RefusalPushed),
        Some(Later::Unknown),
        Some(Later::UnknownPushed),
    ] {
        let scene = Scene::new(OwnMemoryAlone, NoWord).await;
        if let Some(later) = later {
            scene.tell(A, later).await;
        }
        let words = scene.words().await;
        read.push(format!("{later:?}: {words}; {}", scene.abort().await));
    }
    told(&read, &[
        "None: [] node 0 taken 0, sending/unsent; abort granted, coin free",
        "Some(Refusal): [ArcadeV2=rejected] node 0 taken 0, sending/unsent; abort granted, coin free",
        "Some(RefusalPushed): [ArcadeV2=rejected] node 0 taken 0, sending/unsent; abort granted, coin free",
        "Some(Unknown): [ArcadeV2=unknown] node 0 taken 0, sending/unsent; abort granted, coin free",
        "Some(UnknownPushed): [] node 0 taken 0, sending/unsent; abort granted, coin free",
    ]);
}

/// The passes that bring a payment back or write it off, over one whose
/// service said it has it and then refused it, beside one it only refused.
#[tokio::test]
async fn scene_7_the_unfail_pass_and_the_reviews_beside_a_kept_word() {
    let mut read = Vec::new();
    for first in [NoWord, Accepted, Seen] {
        for (row, asks) in [
            ("failed", "unfail"),
            ("failed", "invalid"),
            ("sending", "invalid"),
            ("unproven", "unmined"),
        ] {
            let scene = Scene::new(OwnMemoryAlone, first).await;
            scene.tell(A, Later::Refusal).await;
            for (statement, word) in [
                ("UPDATE transactions SET status = ? WHERE txid = ?", row),
                ("UPDATE proven_tx_reqs SET status = ? WHERE txid = ?", asks),
            ] {
                let set = sqlx::query(statement).bind(word).bind(&scene.txid);
                set.execute(scene.store.writer()).await.unwrap();
            }
            scene.a_day_passes().await;
            let no_proof = GetMerklePathResult {
                name: Some("a source".to_string()),
                merkle_path: None,
                header: None,
                error: None,
                notes: vec![],
            };
            let answer = mock_answer(&scene.txid, "unknown");
            let services = MockWalletServices::builder()
                .get_status_for_txids_response(MockResponse::Success(answer))
                .get_merkle_path_response(MockResponse::Success(no_proof))
                .build();
            scene.store.set_services(Arc::new(services));
            scene.store.un_fail().await.unwrap();
            let unfail = scene.words().await;
            scene.reviews().await;
            let words = scene.words().await;
            read.push(format!(
                "{first:?}, {row}/{asks}: unfail {unfail}; reviews {words}"
            ));
        }
    }
    told(&read, &[
        "NoWord, failed/unfail: unfail [ArcadeV2=rejected] node 0 taken 0, failed/invalid; reviews [ArcadeV2=rejected] node 0 taken 0, failed/invalid",
        "NoWord, failed/invalid: unfail [ArcadeV2=rejected] node 0 taken 0, failed/invalid; reviews [ArcadeV2=rejected] node 0 taken 0, failed/invalid",
        "NoWord, sending/invalid: unfail [ArcadeV2=rejected] node 0 taken 0, sending/invalid; reviews [ArcadeV2=rejected] node 0 taken 0, failed/invalid",
        "NoWord, unproven/unmined: unfail [ArcadeV2=rejected] node 0 taken 0, unproven/unmined; reviews [ArcadeV2=rejected] node 0 taken 0, unproven/unmined",
        "Accepted, failed/unfail: unfail [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, failed/invalid; reviews [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, failed/invalid",
        "Accepted, failed/invalid: unfail [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, failed/invalid; reviews [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, failed/invalid",
        "Accepted, sending/invalid: unfail [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, sending/invalid; reviews [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, sending/unmined",
        "Accepted, unproven/unmined: unfail [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, unproven/unmined; reviews [ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, unproven/unmined",
        "Seen, failed/unfail: unfail [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, failed/invalid; reviews [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, failed/invalid",
        "Seen, failed/invalid: unfail [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, failed/invalid; reviews [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, failed/invalid",
        "Seen, sending/invalid: unfail [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, sending/invalid; reviews [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, sending/unmined",
        "Seen, unproven/unmined: unfail [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined; reviews [ArcadeV2=rejected kept:ArcadeV2=seen] node 1 taken 1, unproven/unmined",
    ]);
}

// ---------------------------------------------------------------- scene 8

impl Scene {
    /// The wallet has a coin of its own of 9500 beside the payment.
    async fn has_a_coin(&self) {
        let identity = self.root.public_key().to_hex();
        let (user, _) = self.store.find_or_insert_user(&identity).await.unwrap();
        seed::seed_coins(&self.store, &self.root, user.user_id, 1, 9_500).await;
    }

    /// How many coins the payment holds, and whether the wallet's own is free.
    async fn coins_held(&self) -> String {
        let (held, free): (i64, bool) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM outputs o JOIN transactions t \
                     ON t.transaction_id = o.spent_by WHERE t.txid = ?), \
                    (SELECT spendable = 1 AND spent_by IS NULL FROM outputs \
                     WHERE satoshis = 9500)",
        )
        .bind(&self.txid)
        .fetch_one(self.store.pool())
        .await
        .unwrap();
        let free = if free { "free" } else { "held" };
        format!("holds {held} coins, the wallet's own {free}")
    }
}

/// A received payment that a service took and then refused, and that no source
/// knows: eight offers that a broadcaster refuses are the last, and it is posted
/// no more; an offer that no broadcaster answers counts for none, and is made
/// again the next day. It does not end, for a broadcaster said that it has it:
/// it waits in no balance and holds no coin of the wallet's, until a node's word
/// or its proof takes it.
#[tokio::test]
async fn scene_8_a_received_payment_refused_after_accepted_waits_and_locks_no_coin() {
    let of = |(ends, answered)| async move {
        let scene = Scene::new(Received, Accepted).await;
        scene.has_a_coin().await;
        scene.tell(A, Later::Refusal).await;
        let now = || async { format!("{}; {}", scene.all().await, scene.coins_held().await) };
        let mut read = vec![format!("refused: {}", now().await)];
        for day in 1..=12 {
            let posts = if answered {
                scene.a_refused_day().await.to_string()
            } else {
                scene.monitor_pass("unknown").await
            };
            read.push(format!("day {day} ({posts}): {}", now().await));
        }
        if ends == "a node's word" {
            let told = scene
                .store
                .mark_transaction_seen_on_network_by(&scene.txid, B);
            told.await.unwrap();
        } else {
            scene.mined().await;
        }
        read.push(format!("{ends}: {}", now().await));
        read
    };
    let ends = [("a node's word", true), ("its proof", false)];
    let read = side_by_side(ends.into_iter().map(of)).await;
    let waits = "[ArcadeV2=rejected kept:ArcadeV2=accepted] node 0 taken 0, sending/unsent; \
                 balance 9500, offered; holds 0 coins, the wallet's own free";
    let words = [
        "[ArcadeV2=rejected Bitails=seen kept:ArcadeV2=accepted] node 1 taken 1, unproven/unmined",
        "[ArcadeV2=rejected chain=mined kept:ArcadeV2=accepted] node 1 taken 1, completed/completed",
    ];
    for ((read, (ends, answered)), words) in read.iter().zip(ends).zip(words) {
        let mut want = vec![format!("refused: {waits}")];
        want.extend((1..=12).map(|day| {
            let posts = match (answered, day) {
                (false, _) => "asked 1, posts 1",
                (true, 1..=8) => "posted",
                (true, _) => "not posted",
            };
            format!("day {day} ({posts}): {waits}")
        }));
        want.push(format!(
            "{ends}: {words}; balance 14000, offered; holds 0 coins, the wallet's own free"
        ));
        let want: Vec<&str> = want.iter().map(String::as_str).collect();
        told(read, &want);
    }
}
