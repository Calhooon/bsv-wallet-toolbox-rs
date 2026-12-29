//! A payment the network forgot is offered again (#943): when, to whom, and
//! what an offer may change. The clock is the store's own, moved by hand
//! (`common/offer_clock.rs`); the status answer is one the check at each
//! block reads anyway.
#![cfg(feature = "sqlite")]

#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/sendwith_seed.rs"]
mod sendwith_seed;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionOptions, CreateActionOutput, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::cadence::OfferPace;
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::{
    Chain, GetStatusForTxidsResult, Holding, Monitor, MonitorOptions, MonitorStorage,
    PostBeefResult, PostTxResultForTxid, Services, ServicesOptions, StorageSqlx, TxStatusDetail,
    Wallet, WalletServices, WalletStorageProvider, WalletStorageWriter,
};
use offer_clock::last_post_at;

/// What the broadcaster answers.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Post {
    Takes,
    /// It does not hold the parent.
    Orphan,
    /// Fee too low.
    Refuses,
    /// It names another spend of the coin.
    NamesRival,
    /// One broadcaster takes it while another names a rival.
    TakesBesideRival,
    /// A 503.
    Unavailable,
    /// The call itself fails.
    Unreachable,
}

/// What the status sources answer.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Status {
    Absent,
    Held,
    /// Arcade holds it as an orphan, and no other source knows it.
    Orphan,
    /// An answer that says a source was not heard, and names no transaction.
    Gap,
    Fault,
}

const RIVAL: &str = "cc";

fn post_answer(post: Post, txid: &str) -> MockResponse<Vec<PostBeefResult>> {
    if post == Post::TakesBesideRival {
        let both = [Post::Takes, Post::NamesRival].map(|p| match post_answer(p, txid) {
            MockResponse::Success(words) => words,
            other => panic!("{other:?}"),
        });
        return MockResponse::Success(both.concat());
    }
    if post == Post::Unreachable {
        return MockResponse::Error(MockErrorKind::NetworkError, "connection refused".into());
    }
    let word = match post {
        Post::Takes => "success",
        Post::Refuses => "465",
        _ => "error",
    };
    MockResponse::Success(vec![PostBeefResult {
        answers: Default::default(),
        name: "arcade".to_string(),
        status: if post == Post::Takes {
            "success"
        } else {
            "error"
        }
        .to_string(),
        txid_results: vec![PostTxResultForTxid {
            txid: txid.to_string(),
            status: word.to_string(),
            double_spend: post == Post::NamesRival,
            orphan_mempool: post == Post::Orphan,
            competing_txs: (post == Post::NamesRival).then(|| vec![RIVAL.repeat(32)]),
            data: Some(format!("{post:?}")),
            service_error: post == Post::Unavailable,
            taken_by: if post == Post::Takes {
                bsv_wallet_toolbox_rs::services::TakenBy::Node
            } else {
                bsv_wallet_toolbox_rs::services::TakenBy::Broadcaster
            },
            holding: match post {
                Post::Takes | Post::NamesRival | Post::Orphan => Holding::Holds,
                Post::Refuses => Holding::DoesNotHold,
                _ => Holding::NotKnown,
            },
            block_hash: None,
            block_height: None,
            notes: vec![],
        }],
        error: None,
        notes: vec![],
    }])
}

fn status_answer(status: Status, txids: &[String]) -> MockResponse<GetStatusForTxidsResult> {
    let word = match status {
        Status::Fault => {
            return MockResponse::Error(MockErrorKind::ServiceError, "no source".into());
        }
        Status::Held => "known",
        Status::Orphan => "orphan",
        _ => "unknown",
    };
    MockResponse::Success(GetStatusForTxidsResult {
        heard: Vec::new(),
        name: "mock".to_string(),
        status: if status == Status::Gap {
            "error"
        } else {
            "success"
        }
        .to_string(),
        error: (status == Status::Gap).then(|| "could not look".to_string()),
        results: txids
            .iter()
            .filter(|_| status != Status::Gap)
            .map(|t| TxStatusDetail {
                txid: t.clone(),
                status: word.to_string(),
                ..Default::default()
            })
            .collect(),
    })
}

struct World {
    wallet: Wallet<StorageSqlx, MockWalletServices>,
    height: u32,
}

impl World {
    /// A wallet of four coins whose broadcaster answers `post`.
    async fn new(post: Post) -> World {
        let storage = StorageSqlx::in_memory().await.unwrap();
        let root = PrivateKey::random();
        let identity = root.public_key().to_hex();
        storage.migrate("offer-again", &identity).await.unwrap();
        storage.make_available().await.unwrap();
        let (user, _) = storage.find_or_insert_user(&identity).await.unwrap();
        sendwith_seed::seed_coins(&storage, &root, user.user_id, 4, 50_000).await;
        // The mock's own success names every txid it is asked to post.
        let builder = MockWalletServices::builder();
        let mock = match post {
            Post::Takes => builder.build(),
            _ => builder.post_beef_response(post_answer(post, "")).build(),
        };
        let wallet = Wallet::new(Some(root), storage, mock).await.unwrap();
        World {
            wallet,
            height: 200_000,
        }
    }

    fn store(&self) -> &StorageSqlx {
        self.wallet.storage()
    }

    /// Pay someone, posted within the call; the txid.
    async fn pay(&self) -> String {
        let args = CreateActionArgs {
            description: "pay someone".to_string(),
            input_beef: None,
            inputs: None,
            outputs: Some(vec![CreateActionOutput {
                locking_script: sendwith_seed::p2pkh_lock(&[2; 33]),
                satoshis: 1_000,
                output_description: "payment".to_string(),
                basket: None,
                custom_instructions: None,
                tags: None,
            }]),
            lock_time: None,
            version: None,
            labels: None,
            options: Some(CreateActionOptions {
                accept_delayed_broadcast: Some(false),
                ..Default::default()
            }),
        };
        let made = self.wallet.create_action(args, Some("app.test")).await;
        made.unwrap().txid.unwrap().to_string()
    }

    fn answering(&self, post: Post, status: Status, txids: &[String]) -> Arc<MockWalletServices> {
        let mock = Arc::new(
            MockWalletServices::builder()
                .post_beef_response(post_answer(post, &txids[0]))
                .get_status_for_txids_response(status_answer(status, txids))
                .build(),
        );
        WalletStorageProvider::set_services(self.store(), mock.clone() as Arc<dyn WalletServices>);
        mock
    }

    /// The pass at a new block, `txids` answered `status` and offers `post`:
    /// how often it read their status, and how many posts it made.
    async fn pass_at_block(
        &mut self,
        post: Post,
        status: Status,
        txids: &[String],
    ) -> (usize, usize) {
        self.height += 1;
        let height = self.height;
        let store = self.store();
        store.set_max_acceptable_proof_height(height).await.unwrap();
        self.pass(post, status, txids).await
    }

    /// The pass with no new block.
    async fn pass(&self, post: Post, status: Status, txids: &[String]) -> (usize, usize) {
        let mock = self.answering(post, status, txids);
        let store = self.store();
        store.synchronize_transaction_statuses().await.unwrap();
        // The seed's own parents are asked after at every pass.
        let read = mock
            .call_history()
            .iter()
            .filter(|c| c.method == "get_status_for_txids" && c.args[0].contains(&txids[0]))
            .count();
        (read, mock.call_count("post_beef"))
    }

    /// The posts of [`Self::pass_at_block`].
    async fn block(&mut self, post: Post, status: Status, txids: &[String]) -> usize {
        self.pass_at_block(post, status, txids).await.1
    }

    /// Every row of `txid` as one a payer gave the wallet.
    async fn received(&self, txid: &str) {
        sqlx::query("UPDATE transactions SET is_outgoing = 0 WHERE txid = ?")
            .bind(txid)
            .execute(self.store().writer())
            .await
            .unwrap();
    }

    /// The send-waiting pass; how many posts it made.
    async fn send_waiting(&self, post: Post, txids: &[String]) -> usize {
        self.send_waiting_told(post, Status::Absent, txids).await.1
    }

    /// The send-waiting pass, `txids` answered `status`: how often it read
    /// their status, and how many posts it made.
    async fn send_waiting_told(
        &self,
        post: Post,
        status: Status,
        txids: &[String],
    ) -> (usize, usize) {
        let mock = self.answering(post, status, txids);
        let store = self.store();
        store
            .send_waiting_transactions(Duration::ZERO)
            .await
            .unwrap();
        (
            mock.call_count("get_status_for_txids"),
            mock.call_count("post_beef"),
        )
    }

    /// One pass in which the broadcasters answer the posts of `txids` as
    /// `posts`, in turn, and no source knows any: how many it made. `block`
    /// picks the proof pass at a new block, else the send-waiting one.
    async fn pass_in_turn(&mut self, posts: [Post; 2], txids: &[String; 2], block: bool) -> usize {
        let answers = [0, 1].map(|n| post_answer(posts[n], &txids[n]));
        let mock = Arc::new(
            MockWalletServices::builder()
                .post_beef_response(MockResponse::Sequence(answers.to_vec()))
                .get_status_for_txids_response(status_answer(Status::Absent, txids))
                .build(),
        );
        self.height += 1;
        let store = self.store();
        WalletStorageProvider::set_services(store, mock.clone() as Arc<dyn WalletServices>);
        if block {
            let gate = self.height;
            store.set_max_acceptable_proof_height(gate).await.unwrap();
            store.synchronize_transaction_statuses().await.unwrap();
        } else {
            let min_age = Duration::ZERO;
            store.send_waiting_transactions(min_age).await.unwrap();
        }
        mock.call_count("post_beef")
    }

    /// `provider` pushes that the network holds `txid`.
    async fn pushed(&self, txid: &str, provider: &str) {
        self.store()
            .mark_transaction_seen_on_network_by(txid, provider)
            .await
            .unwrap();
    }

    /// The last post of `txid`, or the take, was `minutes` ago.
    async fn after(&self, minutes: i64, txid: &str) {
        let at = chrono::Utc::now() - chrono::Duration::minutes(minutes);
        last_post_at(self.store(), txid, at).await;
    }

    /// (transaction, request) as they read.
    async fn words(&self, txid: &str) -> (String, String) {
        sqlx::query_as(
            "SELECT t.status, r.status FROM transactions t JOIN proven_tx_reqs r ON r.txid = t.txid \
             WHERE t.txid = ?",
        )
        .bind(txid)
        .fetch_one(self.store().pool())
        .await
        .unwrap()
    }

    async fn history(&self, txid: &str) -> serde_json::Value {
        let text: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_one(self.store().pool())
            .await
            .unwrap();
        serde_json::from_str(&text).unwrap()
    }

    /// Who the store says took `txid`, with the word.
    async fn takers(&self, txid: &str) -> Vec<(String, String)> {
        sqlx::query_as(
            "SELECT provider, status FROM broadcast_seen WHERE txid = ? ORDER BY provider",
        )
        .bind(txid)
        .fetch_all(self.store().pool())
        .await
        .unwrap()
    }

    /// Every coin the payment spends is still its own.
    async fn inputs_held(&self, txid: &str) -> bool {
        let held: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM outputs o JOIN transactions t ON o.spent_by = t.transaction_id \
             WHERE t.txid = ? AND o.spendable = 0",
        )
        .bind(txid)
        .fetch_one(self.store().pool())
        .await
        .unwrap();
        held > 0
    }

    /// What `abortAction` and the two retire calls answer for `txid`.
    async fn ways_out(&self, txid: &str) -> [String; 3] {
        let mock = self.answering(Post::Refuses, Status::Fault, &[txid.to_string()]);
        let args = AbortActionArgs {
            reference: txid.into(),
        };
        let abort = self.wallet.abort_action(args, Some("app.test")).await;
        let store = self.store();
        let retire = store
            .retire_undeliverable_txid(&*mock, txid, "invalid")
            .await;
        let chain = store
            .retire_poisoned_chain(&*mock, txid, "invalid", true)
            .await;
        [
            format!("{:?}", abort.map(|a| a.aborted).map_err(|e| e.to_string())),
            format!("{:?}", retire.map_err(|e| e.to_string())),
            format!("{:?}", chain.map_err(|e| e.to_string())),
        ]
    }
}

fn taken() -> (String, String) {
    ("unproven".to_string(), "unmined".to_string())
}

#[tokio::test]
async fn a_forgotten_payment_is_offered_after_an_hour_doubling_to_a_day() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    assert_eq!(w.words(&t[0]).await, taken());
    for pause in [60, 120, 240, 480, 960, 1440, 1440, 1440] {
        w.after(pause - 1, &t[0]).await;
        let early = w.block(Post::Orphan, Status::Absent, &t).await;
        assert_eq!(early, 0, "a minute short of {pause}");
        w.after(pause, &t[0]).await;
        let due = w.block(Post::Orphan, Status::Absent, &t).await;
        assert_eq!(due, 1, "at {pause} minutes");
        assert_eq!(w.words(&t[0]).await, taken());
        assert!(w.inputs_held(&t[0]).await);
    }
}

/// Only an answer is an absence: a source that erred or left it out is not.
#[tokio::test]
async fn could_not_look_is_never_absent() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    for status in [Status::Fault, Status::Gap] {
        w.after(10_000, &t[0]).await;
        assert_eq!(w.block(Post::Takes, status, &t).await, 0, "{status:?}");
    }
    w.after(60, &t[0]).await;
    assert_eq!(w.block(Post::Takes, Status::Absent, &t).await, 1);
}

/// A node that holds it starts the wait again and never the count: after two
/// re-asks the next one is four hours from the node's word.
#[tokio::test]
async fn a_node_that_holds_it_starts_the_wait_again_and_not_the_count() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    for pause in [60, 120] {
        w.after(pause, &t[0]).await;
        assert_eq!(w.block(Post::Takes, Status::Absent, &t).await, 1);
    }
    w.after(200, &t[0]).await;
    assert_eq!(w.block(Post::Takes, Status::Held, &t).await, 0);
    assert_eq!(w.pass(Post::Takes, Status::Absent, &t).await, (0, 0));
    w.after(239, &t[0]).await;
    assert_eq!(w.block(Post::Takes, Status::Absent, &t).await, 0);
    w.after(240, &t[0]).await;
    assert_eq!(w.block(Post::Takes, Status::Absent, &t).await, 1);
}

/// The taker is named by the write itself, whatever services a host built.
#[tokio::test]
async fn an_offer_taken_names_the_taker() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    // Of a take no provider recorded, the wait runs from the request.
    for sql in [
        "DELETE FROM broadcast_seen",
        "UPDATE proven_tx_reqs SET created_at = '2020-01-01T00:00:00+00:00'",
    ] {
        sqlx::query(sql).execute(w.store().writer()).await.unwrap();
    }
    w.after(60, &t[0]).await;
    assert_eq!(w.block(Post::Takes, Status::Absent, &t).await, 1);
    assert_eq!(w.words(&t[0]).await, taken());
    let named = ("arcade".to_string(), "seen".to_string());
    assert_eq!(w.takers(&t[0]).await, [named]);
}

/// Refused, whatever the word: the status, the coins and the record of the
/// take stay, the refusal is one note, the rival named is asked for its
/// proof, and the next offer stands.
#[tokio::test]
async fn a_refused_offer_is_a_note_and_nothing_else() {
    for post in [Post::Orphan, Post::Refuses, Post::NamesRival] {
        let mut w = World::new(Post::Takes).await;
        let t = [w.pay().await];
        let took = w.takers(&t[0]).await;
        for pause in [60, 120, 240] {
            w.after(pause, &t[0]).await;
            assert_eq!(w.block(post, Status::Absent, &t).await, 1, "{post:?}");
            assert_eq!(w.words(&t[0]).await, taken(), "{post:?}");
            assert_eq!(w.takers(&t[0]).await, took, "{post:?}");
            assert!(w.inputs_held(&t[0]).await, "{post:?}");
        }
        let history = w.history(&t[0]).await;
        let notes = history["notes"].as_array().unwrap();
        let ours: Vec<_> = notes
            .iter()
            .filter(|n| n["what"] == "offeredAgain")
            .collect();
        assert_eq!(ours.len(), 1, "the newest alone: {history}");
        assert_eq!(ours[0]["words"][0]["txids"][0]["data"], format!("{post:?}"));
        let rival = history["competitorsQueued"][0].as_str();
        let named = (post == Post::NamesRival).then(|| RIVAL.repeat(32));
        assert_eq!(rival, named.as_deref(), "{post:?}");
    }
}

/// The three ways out answer the same at every step as right after the
/// take, and each step leaves the payment as it was.
#[tokio::test]
async fn the_ways_out_answer_as_before_at_every_step() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    let before = w.ways_out(&t[0]).await;
    assert!(before[0].contains("Err"), "a taken payment: {before:?}");
    let steps = [
        ("absent, not due", 10, Post::Takes, Status::Absent, 0),
        ("nobody could look", 60, Post::Takes, Status::Fault, 0),
        (
            "no broadcaster answers",
            60,
            Post::Unavailable,
            Status::Absent,
            1,
        ),
        ("refused", 60, Post::Refuses, Status::Absent, 1),
        ("a rival named", 120, Post::NamesRival, Status::Absent, 1),
        ("taken again", 240, Post::Takes, Status::Absent, 1),
        ("held", 10, Post::Takes, Status::Held, 0),
        ("asked again", 480, Post::Takes, Status::Held, 0),
    ];
    for (step, minutes, post, status, posts) in steps {
        w.after(minutes, &t[0]).await;
        assert_eq!(w.block(post, status, &t).await, posts, "{step}");
        assert_eq!(w.ways_out(&t[0]).await, before, "{step}");
        assert_eq!(w.words(&t[0]).await, taken(), "{step}");
        assert!(!w.takers(&t[0]).await.is_empty(), "{step}");
    }
}

/// Silence is the broadcasters': of three payments due, one is tried, none
/// is counted, and the next try waits for the broadcasters' own pause. The
/// first answer offers all three.
#[tokio::test]
async fn silent_broadcasters_are_left_alone_together() {
    for post in [Post::Unavailable, Post::Unreachable] {
        let mut w = World::new(Post::Takes).await;
        let t = [w.pay().await, w.pay().await, w.pay().await];
        for txid in &t {
            w.after(60, txid).await;
        }
        assert_eq!(
            w.block(post, Status::Absent, &t).await,
            1,
            "{post:?}: one try"
        );
        let paused = w.block(Post::Orphan, Status::Absent, &t).await;
        assert_eq!(paused, 0, "{post:?}: left alone");
        for txid in &t {
            assert_eq!(w.words(txid).await, taken(), "{post:?}");
            let counted = w.history(txid).await["reasks"]["reasks"].as_u64();
            assert_eq!(counted.unwrap_or(0), 0, "{post:?}");
            w.after(60, txid).await;
        }
        let back = w.block(Post::Orphan, Status::Absent, &t).await;
        assert!(back >= 1, "{post:?}: the road is open");
    }
}

/// An own payment nobody took: the same pace, past any count, `sending`, its
/// coins held. RED at the base, where it was posted after 1, 2, 4 minutes.
#[tokio::test]
async fn an_own_payment_nobody_took_keeps_the_pace_without_end() {
    let w = World::new(Post::Refuses).await;
    let t = [w.pay().await];
    let posts = &w.history(&t[0]).await["offers"]["posts"];
    assert_eq!(posts, 1, "the door's own post, refused");
    for pause in [60, 120, 240, 480, 960, 1440, 1440, 1440, 1440, 1440, 1440] {
        w.after(pause - 1, &t[0]).await;
        assert_eq!(w.send_waiting(Post::Refuses, &t).await, 0, "{pause}");
        w.after(pause, &t[0]).await;
        assert_eq!(w.send_waiting(Post::Refuses, &t).await, 1, "{pause}");
        let words = w.words(&t[0]).await;
        assert_eq!(words, ("sending".to_string(), "unsent".to_string()));
        assert!(w.inputs_held(&t[0]).await);
    }
}

/// A received payment nobody took: one post and eight offers, and with the
/// eighth its hold ends in the same pass, with the reason: the row `failed`,
/// its outputs no longer listed, the request `invalid`, nothing posted after.
/// RED before, where it stayed `sending` for ever.
#[tokio::test]
async fn a_received_payment_nobody_took_ends_at_its_eighth_offer() {
    let mut w = World::new(Post::Refuses).await;
    let t = [w.pay().await];
    w.received(&t[0]).await;
    for (offer, pause) in [60, 120, 240, 480, 960, 1440, 1440, 1440]
        .into_iter()
        .enumerate()
    {
        let words = w.words(&t[0]).await;
        assert_eq!(words, ("sending".to_string(), "unsent".to_string()));
        w.after(pause - 1, &t[0]).await;
        assert_eq!(w.send_waiting(Post::Refuses, &t).await, 0, "{offer}");
        w.after(pause, &t[0]).await;
        assert_eq!(w.send_waiting(Post::Refuses, &t).await, 1, "{offer}");
    }
    let words = w.words(&t[0]).await;
    assert_eq!(words, ("failed".to_string(), "invalid".to_string()));
    let listed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM outputs o JOIN transactions t USING (transaction_id) \
         WHERE t.txid = ? AND o.spendable = 1",
    )
    .bind(&t[0])
    .fetch_one(w.store().pool())
    .await
    .unwrap();
    assert_eq!(listed, 0);
    let history = w.history(&t[0]).await;
    let last = history["notes"].as_array().unwrap().last().unwrap();
    assert_eq!(last["what"], "holdEnded", "{history}");
    assert_eq!(last["why"], "noBroadcasterTookIt");
    assert_eq!(last["offers"], 8);
    w.after(10_000, &t[0]).await;
    assert_eq!(w.send_waiting(Post::Refuses, &t).await, 0);
    assert_eq!(w.block(Post::Refuses, Status::Absent, &t).await, 0);
}

/// Where one broadcaster takes a payment while another names a rival, that
/// is an answer and no take. Both may keep it, so eight such offers, every
/// source answering that it is absent, end no received payment.
#[tokio::test]
async fn a_take_beside_a_named_rival_is_no_take() {
    let w = World::new(Post::Refuses).await;
    let t = [w.pay().await];
    w.received(&t[0]).await;
    for pause in [60, 120, 240, 480, 960, 1440, 1440, 1440] {
        let words = w.words(&t[0]).await;
        assert_eq!(words, ("sending".to_string(), "unsent".to_string()));
        w.after(pause, &t[0]).await;
        assert_eq!(w.send_waiting(Post::TakesBesideRival, &t).await, 1);
    }
    let words = w.words(&t[0]).await;
    assert_eq!(words, ("sending".to_string(), "unsent".to_string()));
}

/// Where a source could not look, holds it as an orphan, or a broadcaster's
/// take is on record, the eighth offer ends nothing: the payment gains no
/// offer, and is asked about again a day later. It ends when every source
/// answers and no take is on record.
#[tokio::test]
async fn a_received_payment_ends_on_answers_and_never_over_a_take() {
    let still = ("sending".to_string(), "unsent".to_string());
    for (status, take) in [
        (Status::Fault, false),
        (Status::Gap, false),
        (Status::Orphan, false),
        (Status::Absent, true),
    ] {
        let w = World::new(Post::Refuses).await;
        let t = [w.pay().await];
        w.received(&t[0]).await;
        if take {
            let recorded = w.store().record_broadcast_seen(&t[0], "arcade", "accepted");
            recorded.await.unwrap();
        }
        for offer in 1..=8 {
            w.after(10_000, &t[0]).await;
            let made = w.send_waiting_told(Post::Refuses, status, &t).await.1;
            assert_eq!(made, 1, "{status:?}, offer {offer}");
        }
        for day in 1..=3 {
            assert_eq!(w.words(&t[0]).await, still, "{status:?}, day {day}");
            assert_eq!(w.history(&t[0]).await["offers"]["posts"], 9, "{status:?}");
            w.after(1_439, &t[0]).await;
            let early = w.send_waiting_told(Post::Refuses, status, &t).await;
            assert_eq!(early, (0, 0), "{status:?}, day {day}");
            w.after(1_440, &t[0]).await;
            let due = w.send_waiting_told(Post::Refuses, status, &t).await;
            assert_eq!(due, (1, 0), "{status:?}, day {day}");
        }
        assert_eq!(w.words(&t[0]).await, still, "{status:?}");
        sqlx::query("DELETE FROM broadcast_seen WHERE txid = ?")
            .bind(&t[0])
            .execute(w.store().writer())
            .await
            .unwrap();
        w.after(1_440, &t[0]).await;
        let last = w.send_waiting_told(Post::Refuses, Status::Absent, &t).await;
        assert_eq!(last, (1, 0), "{status:?}");
        assert_eq!(w.words(&t[0]).await.0, "failed", "{status:?}");
    }
}

/// The hold is not ended over a source that holds the payment: it is taken.
#[tokio::test]
async fn a_received_payment_a_source_holds_is_taken_and_not_ended() {
    let w = World::new(Post::Refuses).await;
    let t = [w.pay().await];
    w.received(&t[0]).await;
    for _ in 0..7 {
        w.after(10_000, &t[0]).await;
        assert_eq!(w.send_waiting(Post::Refuses, &t).await, 1);
    }
    w.after(10_000, &t[0]).await;
    w.answering(Post::Unavailable, Status::Held, &t);
    w.answering(Post::Refuses, Status::Held, &t);
    w.store()
        .send_waiting_transactions(Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(w.words(&t[0]).await, taken());
}

/// Taken and with no push: its status is read at each of the first six new
/// blocks, at no later one, and asked after when the wait has passed, block
/// or none. RED before, where every block read it and nothing else did.
#[tokio::test]
async fn a_taken_payment_is_read_at_six_blocks_and_then_asked_after() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    for block in 1..=6 {
        let read = w.pass_at_block(Post::Takes, Status::Held, &t).await;
        assert_eq!(read, (1, 0), "block {block}");
        assert_eq!(w.pass(Post::Takes, Status::Held, &t).await, (0, 0));
    }
    for block in 7..=12 {
        let read = w.pass_at_block(Post::Takes, Status::Held, &t).await;
        assert_eq!(read, (0, 0), "block {block}");
    }
    for pause in [60, 120, 240, 480, 960, 1440, 1440] {
        w.after(pause - 1, &t[0]).await;
        assert_eq!(w.pass(Post::Takes, Status::Held, &t).await, (0, 0));
        w.after(pause, &t[0]).await;
        assert_eq!(w.pass(Post::Takes, Status::Held, &t).await, (1, 0));
    }
}

/// Offered again and taken, its six blocks are counted from that take: the
/// proof of one mined ten minutes later is asked for at the next block, not
/// two hours on.
#[tokio::test]
async fn a_payment_taken_again_is_read_at_the_blocks_after_that_take() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    for _ in 0..7 {
        w.pass_at_block(Post::Takes, Status::Absent, &t).await;
    }
    let read = w.pass_at_block(Post::Takes, Status::Absent, &t).await;
    assert_eq!(read, (0, 0), "past the first take's blocks");
    w.after(60, &t[0]).await;
    assert_eq!(w.pass(Post::Takes, Status::Absent, &t).await, (1, 1));
    for block in 1..=6 {
        let read = w.pass_at_block(Post::Takes, Status::Held, &t).await;
        assert_eq!(read, (1, 0), "block {block}");
    }
    let read = w.pass_at_block(Post::Takes, Status::Held, &t).await;
    assert_eq!(read, (0, 0), "a seventh block");
    assert_eq!(w.history(&t[0]).await["reasks"]["reasks"], 1);
}

/// Whichever comes first: the wait of a payment still in its first blocks
/// passes with no block, and it is asked after then.
#[tokio::test]
async fn a_wait_that_passes_before_the_next_block_is_a_reask() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    assert_eq!(w.block(Post::Takes, Status::Absent, &t).await, 0);
    w.after(60, &t[0]).await;
    assert_eq!(w.pass(Post::Orphan, Status::Absent, &t).await, (1, 1));
    w.after(119, &t[0]).await;
    assert_eq!(w.pass(Post::Orphan, Status::Absent, &t).await, (0, 0));
    w.after(120, &t[0]).await;
    assert_eq!(w.pass(Post::Orphan, Status::Absent, &t).await, (1, 1));
}

/// Taken by a broadcaster that pushes: no block reads it, the wait does,
/// and a pushed word starts the wait again. RED before.
#[tokio::test]
async fn a_payment_whose_broadcaster_pushes_is_never_read_at_a_block() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    let seen = || {
        w.store()
            .mark_transaction_seen_on_network_by(&t[0], "MockProvider")
    };
    seen().await.unwrap();
    for block in 1..=3 {
        let read = w.pass_at_block(Post::Takes, Status::Absent, &t).await;
        assert_eq!(read, (0, 0), "block {block}");
    }
    w.after(60, &t[0]).await;
    w.store()
        .mark_transaction_seen_on_network_by(&t[0], "MockProvider")
        .await
        .unwrap();
    assert_eq!(w.pass(Post::Takes, Status::Absent, &t).await, (0, 0));
    w.after(60, &t[0]).await;
    assert_eq!(w.pass(Post::Orphan, Status::Absent, &t).await, (1, 1));
}

/// A broadcaster pushed its word once, every node then forgot the payment,
/// and another broadcaster took the offer: its six blocks are read, whatever
/// the first one pushed before that take or pushes after it. RED before,
/// where any broadcaster's push skipped them for good.
#[tokio::test]
async fn an_old_push_skips_no_block_after_another_broadcasters_take() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    w.pushed(&t[0], "MockProvider").await;
    let read = w.pass_at_block(Post::Takes, Status::Absent, &t).await;
    assert_eq!(read, (0, 0), "its taker pushes");
    w.after(60, &t[0]).await;
    assert_eq!(w.pass(Post::Takes, Status::Absent, &t).await, (1, 1));
    for block in 1..=5 {
        let read = w.pass_at_block(Post::Takes, Status::Held, &t).await;
        assert_eq!(read, (1, 0), "block {block}");
        w.pushed(&t[0], "MockProvider").await;
    }
    // The one that took it last pushes: no block is read from there on.
    w.pushed(&t[0], "arcade").await;
    let read = w.pass_at_block(Post::Takes, Status::Held, &t).await;
    assert_eq!(read, (0, 0), "its last taker pushes");
}

/// The post's answer was lost and the broadcaster's push is the take: it is
/// the last taker and it pushes. Without this store's own record of the word,
/// as in a store another one synced the request to, the blocks are read.
#[tokio::test]
async fn a_push_that_is_the_take_skips_the_blocks_in_its_own_store_alone() {
    let mut w = World::new(Post::Unavailable).await;
    let t = [w.pay().await];
    w.pushed(&t[0], "ArcadeV2").await;
    assert_eq!(w.words(&t[0]).await, taken());
    let read = w.pass_at_block(Post::Takes, Status::Held, &t).await;
    assert_eq!(read, (0, 0), "its taker pushes");
    sqlx::query("DELETE FROM broadcast_seen WHERE txid = ?")
        .bind(&t[0])
        .execute(w.store().writer())
        .await
        .unwrap();
    let read = w.pass_at_block(Post::Takes, Status::Held, &t).await;
    assert_eq!(read, (1, 0), "no push to this host on record");
}

/// Taken again by the broadcaster that once pushed: a push from before that
/// take skips nothing, its next one does.
#[tokio::test]
async fn a_push_from_before_the_last_take_skips_no_block() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    for _ in 0..2 {
        w.after(60 * 24, &t[0]).await;
        assert_eq!(w.pass(Post::Takes, Status::Absent, &t).await, (1, 1));
        let read = w.pass_at_block(Post::Takes, Status::Held, &t).await;
        assert_eq!(read, (1, 0), "no push since the take");
        w.pushed(&t[0], "arcade").await;
        let read = w.pass_at_block(Post::Takes, Status::Held, &t).await;
        assert_eq!(read, (0, 0), "pushed since the take");
    }
}

/// On a host that posts until one broadcaster takes it, the post of a child
/// asks Arcade for the status of a parent it leaves out and records the
/// answer as Arcade's `seen`: that is a read, no push, and the parent's
/// blocks are read. RED before, where none was.
#[tokio::test]
async fn a_status_read_by_a_childs_post_skips_no_block() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    let store = w.store();
    let memory = store.broadcast_memory().expect("the store's memory");
    for word in ["chain", "network"] {
        memory
            .record_broadcast_status(&t[0], word, "seen")
            .await
            .unwrap();
    }
    w.after(20, &t[0]).await;

    // The child: any transaction that spends the payment.
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM proven_tx_reqs WHERE txid = ?")
        .bind(&t[0])
        .fetch_one(store.pool())
        .await
        .unwrap();
    let parent = Transaction::from_binary(&raw).unwrap();
    let mut grandparents = Beef::new();
    for input in parent.inputs() {
        let source = input.get_source_txid().unwrap().to_string();
        let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM proven_txs WHERE txid = ? UNION ALL SELECT raw_tx FROM transactions WHERE txid = ?1 AND raw_tx IS NOT NULL LIMIT 1")
            .bind(&source)
            .fetch_one(store.pool())
            .await
            .unwrap();
        let bump =
            MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(&source).unwrap(), 800_000);
        let bump = grandparents.merge_bump(bump);
        grandparents.merge_raw_tx(raw, Some(bump)).unwrap();
    }
    let mut spend = TransactionInput::new(bsv_rs::Txid::from_hex(&t[0]).unwrap(), 0);
    spend.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    let mut child = Transaction::new();
    child.inputs_mut().push(spend);
    child.outputs_mut().push(TransactionOutput {
        satoshis: Some(500),
        locking_script: LockingScript::from_binary(&sendwith_seed::p2pkh_lock(&[3; 33])).unwrap(),
        change: false,
    });
    let child_id = child.id();
    let mut beef = grandparents;
    beef.merge_raw_tx(raw, None).unwrap();
    beef.merge_raw_tx(child.to_binary(), None).unwrap();

    let mut arcade = mockito::Server::new_async().await;
    let read = arcade
        .mock("GET", format!("/tx/{}", t[0]).as_str())
        .with_status(200)
        .with_body(format!(
            r#"{{"txid":"{}","txStatus":"SEEN_ON_NETWORK"}}"#,
            t[0]
        ))
        .expect(1)
        .create_async()
        .await;
    let post = arcade
        .mock("POST", "/tx")
        .with_status(202)
        .with_body(format!(r#"{{"txid":"{child_id}","txStatus":"RECEIVED"}}"#))
        .expect(1)
        .create_async()
        .await;
    let options = ServicesOptions::mainnet().with_arcade(arcade.url(), None);
    let mut services = Services::with_options(Chain::Main, options).unwrap();
    services.set_post_beef_mode(PostBeefMode::UntilSuccess);
    services.set_broadcast_memory(memory);
    services
        .post_beef(&beef.to_binary().unwrap(), &[child_id])
        .await
        .unwrap();
    read.assert_async().await;
    post.assert_async().await;
    let word = ("ArcadeV2".to_string(), "seen".to_string());
    assert!(w.takers(&t[0]).await.contains(&word), "the read's record");

    for block in 1..=6 {
        let read = w.pass_at_block(Post::Takes, Status::Held, &t).await;
        assert_eq!(read, (1, 0), "block {block}");
    }
}

/// A word that it is in a block, with no proof stored: every pass asks for
/// the proof, far past the first blocks, until every source calls it absent.
#[tokio::test]
async fn a_payment_said_to_be_in_a_block_is_asked_for_its_proof_at_every_pass() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    for _ in 0..8 {
        w.pass_at_block(Post::Takes, Status::Held, &t).await;
    }
    assert_eq!(w.pass(Post::Takes, Status::Held, &t).await, (0, 0));
    w.store().ask_for_proof_next(&t[0]).await.unwrap();
    for _ in 0..2 {
        assert_eq!(w.pass(Post::Takes, Status::Held, &t).await, (1, 0));
    }
    assert_eq!(w.pass(Post::Takes, Status::Absent, &t).await, (1, 0));
    assert_eq!(w.pass(Post::Takes, Status::Absent, &t).await, (0, 0));
}

/// The counts go when the payment leaves the schedule, and only then: a
/// stored proof that is refuted later starts at an hour again.
#[tokio::test]
async fn a_proof_that_is_refuted_starts_the_count_at_nothing() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    for pause in [60, 120, 240] {
        w.after(pause, &t[0]).await;
        assert_eq!(w.block(Post::Takes, Status::Absent, &t).await, 1);
    }
    assert_eq!(w.history(&t[0]).await["reasks"]["reasks"], 3);
    for sql in [
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at) \
         SELECT txid, 1, 0, 'aa', 'bb', x'00', raw_tx, created_at, updated_at FROM proven_tx_reqs WHERE txid = ?",
        "UPDATE proven_tx_reqs SET status = 'completed', proven_tx_id = (SELECT MAX(proven_tx_id) FROM proven_txs) WHERE txid = ?",
        "UPDATE transactions SET status = 'completed', proven_tx_id = (SELECT MAX(proven_tx_id) FROM proven_txs) WHERE txid = ?",
    ] {
        sqlx::query(sql).bind(&t[0]).execute(w.store().writer()).await.unwrap();
    }
    assert!(w.store().demote_stale_proof(&t[0]).await.unwrap());
    assert_eq!(w.words(&t[0]).await, taken());
    assert!(w.history(&t[0]).await.get("reasks").is_none());
}

/// The host's three settings: its own threshold, cap and count are the ones
/// kept, and a threshold of zero is no monitor.
#[tokio::test]
async fn a_host_names_its_threshold_its_cap_and_its_count() {
    let w = World::new(Post::Refuses).await;
    let t = [w.pay().await];
    w.received(&t[0]).await;
    let monitor = |threshold, cap, received_offers| {
        Monitor::with_offer_pace(
            Arc::new(w.store().clone()),
            Arc::new(MockWalletServices::new()),
            MonitorOptions::default(),
            OfferPace {
                threshold: Duration::from_secs(threshold),
                cap: Duration::from_secs(cap),
                received_offers,
            },
        )
    };
    let refused = monitor(0, 86_400, 8).err().unwrap().to_string();
    assert!(refused.contains("threshold"), "{refused}");
    assert!(monitor(3_600, 0, 8).is_err());
    // Refused, it changed nothing.
    w.after(59, &t[0]).await;
    assert_eq!(w.send_waiting(Post::Refuses, &t).await, 0);
    monitor(600, 1_500, 3).unwrap();
    for pause in [10, 20, 25] {
        w.after(pause - 1, &t[0]).await;
        assert_eq!(w.send_waiting(Post::Refuses, &t).await, 0, "{pause}");
        assert_eq!(w.words(&t[0]).await.0, "sending");
        w.after(pause, &t[0]).await;
        assert_eq!(w.send_waiting(Post::Refuses, &t).await, 1, "{pause}");
    }
    assert_eq!(w.words(&t[0]).await.0, "failed", "the third was the last");
}

/// The check-for-proofs task runs its pass when a re-ask is due, with no new
/// block and no two hours gone by, and not a minute before.
#[tokio::test]
async fn the_proof_task_runs_when_a_reask_is_due() {
    let w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    let store = Arc::new(w.store().clone());
    assert!(store.reask_is_due(), "no pass has looked yet");
    assert_eq!(w.pass(Post::Takes, Status::Held, &t).await, (0, 0));
    assert!(!store.reask_is_due());
    // A minute of the hour is left when the pass looks.
    let pace = |secs| OfferPace {
        threshold: Duration::from_secs(secs),
        ..OfferPace::default()
    };
    store.set_offer_pace(pace(1)).unwrap();
    w.pass(Post::Takes, Status::Held, &t).await;
    assert!(!store.reask_is_due());
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert!(store.reask_is_due());
}

/// One payment that draws no answer while others are answered is its own
/// trouble: it waits its own wait, uncounted, and never keeps the others
/// waiting.
#[tokio::test]
async fn a_payment_no_broadcaster_can_read_keeps_no_other_waiting() {
    let w = World::new(Post::Refuses).await;
    let odd = w.pay().await;
    let fine = w.pay().await;
    let both = [odd.clone(), fine.clone()];
    let refused = post_answer(Post::Refuses, &fine);
    let silent = post_answer(Post::Unavailable, &odd);
    let mock = |answers: Vec<MockResponse<Vec<PostBeefResult>>>| {
        let mock = MockWalletServices::builder()
            .post_beef_response(MockResponse::Sequence(answers))
            .get_status_for_txids_response(status_answer(Status::Absent, &both))
            .build();
        WalletStorageProvider::set_services(w.store(), Arc::new(mock) as Arc<dyn WalletServices>);
    };
    // The odd one first: nobody answered, so the pass ends there and the
    // silence is the broadcasters'. Each has the door's own post behind it.
    w.after(80, &odd).await;
    w.after(70, &fine).await;
    mock(vec![silent.clone()]);
    w.store()
        .send_waiting_transactions(Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(w.history(&odd).await["offers"]["posts"], 1);
    assert_eq!(w.history(&fine).await["offers"]["posts"], 1);
    // Then the other one's turn: answered, and the odd one not counted.
    w.after(70, &odd).await;
    w.after(80, &fine).await;
    mock(vec![refused, silent]);
    w.store()
        .send_waiting_transactions(Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(w.history(&fine).await["offers"]["posts"], 2);
    assert_eq!(w.history(&odd).await["offers"]["posts"], 1);
}

/// One payment answered, then one met by silence, pass after pass: the
/// second one's count stays, it does not end, and it waits its hour each
/// time and not a minute.
#[tokio::test]
async fn silence_beside_an_answer_feeds_no_count() {
    for silence in [Post::Unavailable, Post::Unreachable] {
        // The door's own post of both was answered, or not.
        for (door, posts) in [(Post::Refuses, 1), (silence, 0)] {
            let mut w = World::new(door).await;
            let t = [w.pay().await, w.pay().await];
            w.received(&t[1]).await;
            for pass in 1..=9 {
                w.after(10_000, &t[0]).await;
                w.after(if pass == 1 { 9_000 } else { 60 }, &t[1]).await;
                let made = w.pass_in_turn([Post::Refuses, silence], &t, false).await;
                assert_eq!(made, 2, "{silence:?} after {door:?}, pass {pass}");
                let kept = w.history(&t[1]).await["offers"]["posts"].clone();
                assert_eq!(kept, posts, "{silence:?} after {door:?}, pass {pass}");
                w.after(59, &t[1]).await;
                let early = w.pass_in_turn([silence, silence], &t, false).await;
                assert_eq!(early, 0, "{silence:?} after {door:?}, pass {pass}");
            }
            assert_eq!(w.words(&t[1]).await.0, "sending", "{silence:?}");
        }
    }
}

/// The same for payments a broadcaster took once.
#[tokio::test]
async fn silence_beside_an_answer_feeds_no_count_of_a_taken_payment() {
    for silence in [Post::Unavailable, Post::Unreachable] {
        let mut w = World::new(Post::Takes).await;
        let t = [w.pay().await, w.pay().await];
        for pass in 1..=4 {
            w.after(10_000, &t[0]).await;
            w.after(60, &t[1]).await;
            let made = w.pass_in_turn([Post::Refuses, silence], &t, true).await;
            assert_eq!(made, 2, "{silence:?}, pass {pass}");
            let counted = w.history(&t[1]).await["reasks"]["reasks"].as_u64();
            assert_eq!(counted, Some(0), "{silence:?}, pass {pass}");
            w.after(59, &t[1]).await;
            let early = w.pass_in_turn([silence, silence], &t, true).await;
            assert_eq!(early, 0, "{silence:?}, pass {pass}");
        }
        assert_eq!(w.words(&t[1]).await, taken(), "{silence:?}");
    }
}

/// Arcade holds it as an orphan and no other source knows it: a payment a
/// broadcaster took is offered again, its ancestors with it.
#[tokio::test]
async fn an_orphan_is_offered_again() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    w.after(60, &t[0]).await;
    assert_eq!(w.block(Post::Orphan, Status::Orphan, &t).await, 1);
    assert_eq!(w.words(&t[0]).await, taken());
}
