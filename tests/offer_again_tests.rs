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
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, CreateActionOptions, CreateActionOutput, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::{
    GetStatusForTxidsResult, MonitorStorage, PostBeefResult, PostTxResultForTxid, StorageSqlx,
    TxStatusDetail, Wallet, WalletServices, WalletStorageProvider, WalletStorageWriter,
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
    /// An answer that says a source was not heard, and names no transaction.
    Gap,
    Fault,
}

const RIVAL: &str = "cc";

fn post_answer(post: Post, txid: &str) -> MockResponse<Vec<PostBeefResult>> {
    if post == Post::Unreachable {
        return MockResponse::Error(MockErrorKind::NetworkError, "connection refused".into());
    }
    let word = match post {
        Post::Takes => "success",
        Post::Refuses => "465",
        _ => "error",
    };
    MockResponse::Success(vec![PostBeefResult {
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
        _ => "unknown",
    };
    MockResponse::Success(GetStatusForTxidsResult {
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

    /// The check made at a new block, `txids` answered `status` and offers
    /// `post`. How many posts it made; it asks the status sources once.
    async fn block(&mut self, post: Post, status: Status, txids: &[String]) -> usize {
        let mock = self.answering(post, status, txids);
        self.height += 1;
        let store = self.store();
        store
            .set_max_acceptable_proof_height(self.height)
            .await
            .unwrap();
        store.synchronize_transaction_statuses().await.unwrap();
        assert_eq!(mock.call_count("get_status_for_txids"), 1, "asked once");
        mock.call_count("post_beef")
    }

    /// The send-waiting pass; how many posts it made.
    async fn send_waiting(&self, post: Post, txids: &[String]) -> usize {
        let mock = self.answering(post, Status::Absent, txids);
        let store = self.store();
        store
            .send_waiting_transactions(Duration::ZERO)
            .await
            .unwrap();
        mock.call_count("post_beef")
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
        assert!(w.history(&t[0]).await.get("offers").is_none(), "{status:?}");
    }
    w.after(60, &t[0]).await;
    assert_eq!(w.block(Post::Takes, Status::Absent, &t).await, 1);
}

/// A node that holds it again ends the run; the next one starts at an hour.
#[tokio::test]
async fn a_payment_a_node_holds_starts_its_schedule_afresh() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    for pause in [60, 120] {
        w.after(pause, &t[0]).await;
        assert_eq!(w.block(Post::Takes, Status::Absent, &t).await, 1);
    }
    assert_eq!(w.block(Post::Takes, Status::Held, &t).await, 0);
    assert!(w.history(&t[0]).await.get("offers").is_none());
    w.after(60, &t[0]).await;
    assert_eq!(w.block(Post::Takes, Status::Absent, &t).await, 1);
}

/// The taker is named by the write itself, whatever services a host built.
#[tokio::test]
async fn an_offer_taken_names_the_taker() {
    let mut w = World::new(Post::Takes).await;
    let t = [w.pay().await];
    sqlx::query("DELETE FROM broadcast_seen")
        .execute(w.store().writer())
        .await
        .unwrap();
    w.after(60, &t[0]).await;
    assert_eq!(w.block(Post::Takes, Status::Absent, &t).await, 1);
    assert_eq!(w.words(&t[0]).await, taken());
    let named = ("arcade".to_string(), "accepted".to_string());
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
            assert_eq!(w.history(txid).await["offers"]["posts"], 0, "{post:?}");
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

/// A received payment nobody took: one post and eight offers. It keeps
/// `sending`; nothing is ended; the check at each block still reads it, and a
/// node that holds it has it offered and taken.
#[tokio::test]
async fn a_received_payment_nobody_took_is_offered_eight_times() {
    let mut w = World::new(Post::Refuses).await;
    let t = [w.pay().await];
    sqlx::query("UPDATE transactions SET is_outgoing = 0 WHERE txid = ?")
        .bind(&t[0])
        .execute(w.store().writer())
        .await
        .unwrap();
    let mut offers = 0;
    for _ in 0..20 {
        w.after(10_000, &t[0]).await;
        offers += w.send_waiting(Post::Refuses, &t).await;
    }
    assert_eq!(offers, 8);
    let words = w.words(&t[0]).await;
    assert_eq!(words, ("sending".to_string(), "sending".to_string()));
    assert_eq!(w.block(Post::Refuses, Status::Absent, &t).await, 0);
    assert_eq!(w.block(Post::Refuses, Status::Held, &t).await, 0);
    w.after(1, &t[0]).await;
    assert_eq!(w.send_waiting(Post::Takes, &t).await, 1);
    assert_eq!(w.words(&t[0]).await, taken());
}

/// One payment that draws no answer while others are answered is its own
/// trouble: it is counted, and never keeps the others waiting.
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
    // Then the other one's turn: answered, and the odd one counted.
    w.after(70, &odd).await;
    w.after(80, &fine).await;
    mock(vec![refused, silent]);
    w.store()
        .send_waiting_transactions(Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(w.history(&fine).await["offers"]["posts"], 2);
    assert_eq!(w.history(&odd).await["offers"]["posts"], 2);
}
