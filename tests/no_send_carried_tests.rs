//! A `noSend` PAYMENT WHOSE BYTES LEFT INSIDE ANOTHER PAYMENT'S BUNDLE
//! (#1024) is a sent payment from the start of that post: what the store does
//! of it, step by step. P is signed with `noSend` and keeps two outputs; C is
//! built on one of them and posted, and its bundle carries P whole. Each test is one story told as text, and the text is
//! asserted whole: each coin, each row's word with its request's, the balance,
//! who was asked of what since the last reading, the post record as the abort
//! reads it, and each answer of `abortAction`.
//!
//! Every post goes through the crate's own `Services` over recorded answers
//! (`common/real_ladder.rs`, and the answers to a batch below), in the mode
//! with Arcade or in the classic one. The wallet, the clock and the Monitor:
//! `common/coins_back.rs`.
#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/coins_back.rs"]
mod coins_back;
#[path = "common/received_spend.rs"]
mod common;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/real_ladder.rs"]
mod real_ladder;
#[path = "common/sendwith_seed.rs"]
mod seed;
#[path = "common/with_and_without.rs"]
mod with_and_without;

use std::fmt::Write as _;
use std::sync::Arc;

use bsv_rs::transaction::Beef;
use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, WalletInterface};
use bsv_wallet_toolbox_rs::benchmark_support::{LoopbackAnswer, LoopbackTable};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::storage::{AuthId, WalletStorageReader};
use bsv_wallet_toolbox_rs::{WalletStorageProvider, WalletStorageWriter};
use coins_back::{Made, Scene, APP};
use real_ladder::{Mode, Says, ARCADE};

/// The rung of the ladder that takes what it is posted. Each other refuses: as
/// a conflict where nobody takes it, and as a script that fails beside a taker,
/// since a conflict would contest the take.
#[derive(Clone, Copy, Debug)]
enum Taker {
    Nobody,
    /// The first rung, whose read of each member of a batch says a node has it.
    First,
    /// The first rung, whose read of each member of a batch fails.
    FirstUnread,
    /// Bitails, which is sent the named transaction alone.
    Bitails,
}

/// A story: the wallet, the mode its posts are made in, and what was told.
struct Story {
    s: Scene,
    mode: Mode,
    ends: PostBeefMode,
    told: String,
}

impl Story {
    /// P, kept by its caller: it spends K, and keeps outputs 0 and 1.
    async fn of_p(mode: Mode) -> Self {
        let mut s = Scene::with(&[]).await;
        s.open_coin("K").await;
        let p = s.act_on_output("P", ("K", 0), &[4_000, 3_000], Made::NoSend);
        p.await.unwrap();
        s.forget_who_was_asked();
        let told = String::new();
        let ends = PostBeefMode::PromiseAll;
        let mut story = Self {
            s,
            mode,
            ends,
            told,
        };
        story.answered(Taker::Nobody, "P");
        story
    }

    /// The broadcasters answer so from here on, of `name` where one takes it.
    fn answered(&mut self, taker: Taker, name: &str) {
        let txid = self.s.txid(name);
        let table = LoopbackTable::new();
        for (place, host) in self.mode.rungs().iter().enumerate() {
            let takes = match taker {
                Taker::Nobody => false,
                Taker::First | Taker::FirstUnread => place == 0,
                Taker::Bitails => *host == real_ladder::BITAILS,
            };
            let says = match (takes, taker) {
                (true, _) => Says::Takes,
                (false, Taker::Nobody) => Says::Refuses,
                (false, _) => Says::ScriptFails,
            };
            let answer = real_ladder::recorded(host, says, &txid);
            table.on("POST", host, real_ladder::post_path(host), answer);
        }
        // Arcade's answers to a batch (`tests/arcade_tests.rs`), and to the
        // read of each member (`tests/batch_member_read_tests.rs`).
        let batch = match taker {
            Taker::First | Taker::FirstUnread => {
                LoopbackAnswer::status(202, r#"{"duplicates":0,"submitted":2,"total":2}"#)
            }
            _ => LoopbackAnswer::status(422, "unprocessable"),
        };
        table.on("POST", ARCADE, "/txs", batch);
        if matches!(taker, Taker::First) {
            for member in ["P", name] {
                let txid = self.s.txid(member);
                let word = format!(r#"{{"txid":"{txid}","txStatus":"SEEN_ON_NETWORK"}}"#);
                let word = LoopbackAnswer::status(200, word);
                table.on("GET", ARCADE, &format!("/tx/{txid}"), word);
            }
        }
        let ladder = real_ladder::over((self.mode, self.ends), &table);
        self.s.net.posts_through(Arc::new(ladder));
    }

    /// The payment `name` over output `vout` of P, made as `made`.
    async fn child(&mut self, name: &str, vout: u32, made: Made) {
        let child = self.s.act_on_output(name, ("P", vout), &[2_000], made);
        child.await.unwrap();
    }

    /// The queued `name` is posted by the Monitor's next pass and `taker` takes
    /// it; every status source then has it.
    async fn taken(&mut self, taker: Taker, name: &str) {
        self.answered(taker, name);
        let bytes = self.s.bytes(name).await;
        self.s.net.knows(&self.s.txid(name), bytes);
        self.s.next_pass().await;
    }

    fn says(&mut self, line: &str) {
        writeln!(self.told, "{line}").unwrap();
    }

    /// The store as it reads now, with the post record of each of `names`.
    async fn reads(&mut self, moment: &str, names: &[&str]) {
        let reading = self.s.reading().await;
        self.says(&format!("== {moment}\n{reading}"));
        for name in names {
            let record = self.record(name).await;
            self.says(&format!("record of {name}: {record}"));
        }
    }

    /// The post record of `name`, as the abort reads it.
    async fn record(&self, name: &str) -> String {
        let identity = self.s.root.public_key().to_hex();
        let (user, _) = self.s.store.find_or_insert_user(&identity).await.unwrap();
        let auth = AuthId::with_user_id(&identity, user.user_id);
        let kept = self.s.store.post_record(&auth, &self.s.txid(name)).await;
        let kept = kept.unwrap();
        if !kept.written_as_leaving {
            assert!(!kept.unreported && kept.answers.is_empty(), "{kept:?}");
            return "never left".into();
        }
        let alone = if kept.unreported {
            "no post of it alone"
        } else {
            "a post of it alone"
        };
        let said = format!("left, {alone} has reported");
        if kept.answers.iter().all(|a| a.answer.is_none()) {
            return format!("{said}; each of {} silent", kept.answers.len());
        }
        let words = kept.answers.iter().map(|a| {
            let said = a.answer.as_deref().unwrap_or("silent");
            let kept = if a.keeps_nothing {
                "keeps nothing"
            } else {
                "may hold it"
            };
            format!("{} {said}, {kept}", a.broadcaster)
        });
        let words: Vec<String> = words.collect();
        format!("{said}; {}", words.join("; "))
    }

    /// The rows the broadcast memory keeps of `name`.
    async fn heard(&self, name: &str) -> String {
        let rows = "SELECT provider || ' ' || status FROM broadcast_seen WHERE txid = ? ORDER BY 1";
        let rows: Vec<String> = sqlx::query_scalar(rows)
            .bind(self.s.txid(name))
            .fetch_all(self.s.store.pool())
            .await
            .unwrap();
        if rows.is_empty() {
            return format!("memory of {name}: no row");
        }
        format!("memory of {name}: {}", rows.join(", "))
    }

    async fn aborts(&mut self, name: &str) {
        let answer = self.s.abort(name).await;
        self.says(&format!("abort {name}: {answer}"));
    }

    /// Six passes of every task of the Monitor but the daily one, ten minutes
    /// apart.
    async fn an_hour(&mut self) {
        for _ in 0..6 {
            self.s.next_pass().await;
        }
    }

    /// `names`, kept by their caller, named in one `sendWith`.
    async fn sends(&mut self, names: &[&str]) {
        let txids = names.iter().map(|name| self.s.txid(name).parse().unwrap());
        let args = CreateActionArgs {
            description: "payments sent".into(),
            input_beef: None,
            inputs: None,
            outputs: None,
            lock_time: None,
            version: None,
            labels: None,
            options: Some(CreateActionOptions {
                accept_delayed_broadcast: Some(false),
                send_with: Some(txids.collect()),
                ..Default::default()
            }),
        };
        let answer = match self.s.w.create_action(args, APP).await {
            Ok(sent) => {
                let sent = sent.send_with_results.unwrap_or_default();
                let sent: Vec<String> = sent.iter().map(|s| format!("{:?}", s.status)).collect();
                sent.join(", ")
            }
            Err(e) => self.s.in_names(&e.to_string()),
        };
        self.says(&format!("sendWith {}: {answer}", names.join(", ")));
    }

    /// What a host sees of P and of its free output: the word `listActions`
    /// has, the coins each allocator counts, and what an action answers that
    /// must spend that output, or that names none.
    async fn seen_by_a_host(&mut self, moment: &str) {
        let listed = self.listed("P").await;
        let identity = self.s.root.public_key().to_hex();
        let (user, _) = self.s.store.find_or_insert_user(&identity).await.unwrap();
        let store = &self.s.store;
        let basket = store.find_or_create_default_basket(user.user_id).await;
        let basket = basket.unwrap().basket_id;
        let with_sending = store.count_change_inputs(user.user_id, basket, false).await;
        let without = store.count_change_inputs(user.user_id, basket, true).await;
        let (with_sending, without) = (with_sending.unwrap(), without.unwrap());
        let named = self.s.try_pay("N", &["P"], 500, Made::Queued).await;
        let plain = self.pays(&[]).await;
        self.says(&format!(
            "== {moment}\nlistActions: P {listed}\n\
             offered: {with_sending}, without what is sending: {without}\n\
             an action over P's change: {named:?}\nan action that names no coin: {plain}"
        ));
    }

    /// The word `listActions` has of `name`.
    async fn listed(&self, name: &str) -> String {
        let args = serde_json::json!({ "labels": [], "limit": 100 });
        let args = serde_json::from_value(args).unwrap();
        let actions = self.s.w.list_actions(args, APP).await.unwrap().actions;
        let txid: bsv_rs::Txid = self.s.txid(name).parse().unwrap();
        let action = actions.iter().find(|a| a.txid == txid);
        format!("{:?}", action.unwrap().status)
    }

    /// A payment of 500 satoshis posted in the call, named N where it is made,
    /// beside `send_with`: what its answer says of each.
    async fn pays(&mut self, send_with: &[&str]) -> String {
        let txids = send_with.iter().map(|name| self.s.txid(name));
        let args = serde_json::json!({
            "description": "a payment out",
            "outputs": [{
                "lockingScript": bundle::anyone_lock().to_hex(),
                "satoshis": 500,
                "outputDescription": "a payment",
            }],
            "options": {
                "acceptDelayedBroadcast": false,
                "sendWith": txids.collect::<Vec<_>>(),
            },
        });
        let args: CreateActionArgs = serde_json::from_value(args).unwrap();
        match self.s.w.create_action(args, APP).await {
            Ok(made) => {
                self.s.name("N", &made.txid.unwrap().to_string());
                let sent = made.send_with_results.unwrap_or_default();
                let sent = sent
                    .iter()
                    .map(|s| format!("{} {:?}", self.s.in_names(&s.txid.to_string()), s.status));
                sent.collect::<Vec<_>>().join(", ")
            }
            Err(e) => self.s.in_names(&e.to_string()),
        }
    }

    /// The row's word, the request's, and the notes on the request of each of
    /// `names`, by what they are and whom they name.
    async fn notes(&mut self, moment: &str, names: &[&str]) {
        self.says(&format!("== {moment}"));
        for name in names {
            let row: (String, String, String) = sqlx::query_as(
                "SELECT t.status, r.status, r.history FROM transactions t \
                 JOIN proven_tx_reqs r ON r.txid = t.txid WHERE t.txid = ?",
            )
            .bind(self.s.txid(name))
            .fetch_one(self.s.store.pool())
            .await
            .unwrap();
            let history: serde_json::Value = serde_json::from_str(&row.2).unwrap();
            let notes = history["notes"].as_array().cloned().unwrap_or_default();
            let notes = notes.iter().map(|note| {
                let what = note["what"].as_str().unwrap();
                match note.get("by") {
                    Some(by) => format!("{what} by {}", self.s.in_names(&by.to_string())),
                    None => what.to_string(),
                }
            });
            let notes = notes.collect::<Vec<_>>().join(", ");
            self.says(&format!("{name} {}/{}: [{notes}]", row.0, row.1));
        }
    }

    /// The start of a host's own post of `name`, over `bytes`, which ends
    /// with no report.
    async fn host_starts(&mut self, name: &str, bytes: &[u8]) {
        let named = [self.s.txid(name)];
        let answer = match self.s.store.host_post(bytes, &named).await {
            Ok(_) => "started".into(),
            Err(e) => self.s.in_names(&e.to_string()),
        };
        self.says(&format!("the host posts {name}: {answer}"));
    }

    /// What was told is `expected`, line for line.
    fn is(&self, expected: &str) {
        let expected: Vec<&str> = expected.trim().lines().map(str::trim).collect();
        assert_eq!(
            self.told.trim(),
            expected.join("\n"),
            "told:\n{}",
            self.told
        );
    }
}

// ---- (a) every broadcaster refuses the child's bundle

/// P is offered alone after its refused child; refused alone by all, it is aborted and its coin is free.
#[tokio::test]
async fn a_payment_whose_child_was_refused_is_offered_alone_and_aborted() {
    let mut t = Story::of_p(Mode::Classic).await;
    t.child("C", 0, Made::Posted).await;
    t.reads("C is posted and refused", &["P", "C"]).await;
    t.aborts("P").await;
    t.aborts("C").await;
    t.reads("C is aborted", &["P"]).await;
    t.aborts("P").await;
    t.an_hour().await;
    t.reads("an hour later", &["P"]).await;
    t.s.the_day().await;
    t.reads("a day later", &["P"]).await;
    t.aborts("P").await;
    t.reads("P is aborted", &[]).await;
    t.is("
        == C is posted and refused
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: post C x1, root K x1, status C x1
        record of P: left, no post of it alone has reported; each of 4 silent
        record of C: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        abort C: aborted: true
        == C is aborted
        K: held by P
        P sending/unsent, outputs free
        C failed/invalid, outputs closed
        balance 2984
        asked: nobody
        record of P: left, no post of it alone has reported; each of 4 silent
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        == an hour later
        K: held by P
        P sending/unsent, outputs free
        C failed/invalid, outputs closed
        balance 2984
        asked: header x15, path C x1, post P x1, root K x1, status C x1, status P x1
        record of P: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        == a day later
        K: held by P
        P sending/unsent, outputs free
        C failed/invalid, outputs closed
        balance 2984
        asked: header x429, path C x20, post P x4, root K x4, status C x20, status P x4
        record of P: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        abort P: aborted: true
        == P is aborted
        K: free
        P failed/invalid, outputs closed
        C failed/invalid, outputs closed
        balance 0
        asked: nobody
    ");
}

/// With Arcade both are offered again, each beside the other's post, and neither is aborted.
#[tokio::test]
async fn a_child_refused_in_a_batch_is_offered_beside_the_payment_it_carried() {
    let mut t = Story::of_p(Mode::Arcade).await;
    t.child("C", 0, Made::Posted).await;
    t.reads("C is posted and refused", &["P", "C"]).await;
    t.aborts("C").await;
    t.aborts("P").await;
    t.an_hour().await;
    t.reads("an hour later", &["P", "C"]).await;
    t.s.the_day().await;
    t.reads("a day later", &["P", "C"]).await;
    t.aborts("C").await;
    t.aborts("P").await;
    t.is("
        == C is posted and refused
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: post C x1, root K x1
        record of P: left, no post of it alone has reported; each of 3 silent
        record of C: left, a post of it alone has reported; ArcadeV2 serviceError, may hold it; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        abort C: Invalid transaction status: cannot abort action: transaction C was handed to ArcadeV2, which answered 'serviceError'; only a transaction every broadcaster keeps nothing of can be aborted
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        == an hour later
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: header x15, path P x1, post C x1, post P x1, root K x2, status C x1, status P x1
        record of P: left, no post of it alone has reported; each of 3 silent
        record of C: left, a post of it alone has reported; ArcadeV2 serviceError, may hold it; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        == a day later
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: header x429, post C x4, post P x4, root K x8, status C x4, status P x4
        record of P: left, no post of it alone has reported; each of 3 silent
        record of C: left, a post of it alone has reported; ArcadeV2 serviceError, may hold it; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        abort C: Invalid transaction status: cannot abort action: transaction C was handed to ArcadeV2, which answered 'serviceError'; only a transaction every broadcaster keeps nothing of can be aborted
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
    ");
}

/// A source's word takes P within the hour and its proof completes it; a proven rival of its coin ends it.
#[tokio::test]
async fn a_carried_payment_is_settled_by_a_proof() {
    let mut t = Story::of_p(Mode::Classic).await;
    t.child("C", 0, Made::Posted).await;
    t.aborts("C").await;
    let bytes = t.s.bytes("P").await;
    t.s.net.mines_bytes(&t.s.txid("P"), bytes);
    t.an_hour().await;
    t.reads("P is mined, an hour later", &["P"]).await;
    t.s.the_day().await;
    t.reads("a day later", &["P"]).await;

    let mut u = Story::of_p(Mode::Classic).await;
    u.child("C", 0, Made::Posted).await;
    u.aborts("C").await;
    let (x, told) = u.s.payment_in("X", "K", 9_000);
    let height = u.s.net.mines(&x);
    u.s.paid_to_us("X", &x, height, told).await.unwrap();
    u.reads("X, mined, spends P's coin", &["P"]).await;
    t.told.push_str(&u.told);
    t.is("
        abort C: aborted: true
        == P is mined, an hour later
        K: held by P
        P unproven/unmined, outputs free
        C failed/invalid, outputs closed
        balance 2984
        asked: header x15, path C x1, post C x1, post P x1, root K x2, status C x2, status P x1
        record of P: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        == a day later
        K: held by P
        P completed/completed, outputs free
        C failed/invalid, outputs closed
        balance 2984
        asked: header x429, path C x20, path P x1, root P x1, status C x20, status P x1
        record of P: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        abort C: aborted: true
        == X, mined, spends P's coin
        K: held by P (spent-proven)
        P failed/doubleSpend, outputs closed
        C failed/invalid, outputs closed
        X completed/no request, outputs free
        balance 9000
        asked: header x1, post C x1, root K x1, root X x1, status C x1
        record of P: left, no post of it alone has reported; each of 4 silent
    ");
}

// ---- (b) one broadcaster takes the child's bundle

/// P is offered alone and taken, whoever took its child and in either mode; it is not aborted.
#[tokio::test]
async fn a_carried_payment_whose_child_was_taken_is_offered_alone_and_taken() {
    let mut told = String::new();
    for (mode, taker, ends) in [
        (Mode::Classic, Taker::First, PostBeefMode::PromiseAll),
        (Mode::Classic, Taker::Bitails, PostBeefMode::PromiseAll),
        (Mode::Arcade, Taker::First, PostBeefMode::PromiseAll),
        (Mode::Arcade, Taker::FirstUnread, PostBeefMode::PromiseAll),
        (Mode::Classic, Taker::First, PostBeefMode::UntilSuccess),
        (Mode::Arcade, Taker::First, PostBeefMode::UntilSuccess),
    ] {
        let mut t = Story::of_p(mode).await;
        t.ends = ends;
        t.child("C", 0, Made::Queued).await;
        t.taken(taker, "C").await;
        t.says(&format!("==== {mode:?}, {taker:?}, {ends:?}"));
        t.reads("C is posted and taken", &["P", "C"]).await;
        let heard = t.heard("P").await;
        t.says(&heard);
        t.aborts("P").await;
        t.aborts("C").await;
        t.answered(taker, "P");
        t.an_hour().await;
        t.reads("an hour later", &["P"]).await;
        t.aborts("P").await;
        told.push_str(&t.told);
    }
    let t = Story {
        told,
        ..Story::of_p(Mode::Classic).await
    };
    t.is("
        ==== Classic, First, PromiseAll
        == C is posted and taken
        K: held by P
        P sending/unsent, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x1, path P x1, post C x1, root K x2
        record of P: left, no post of it alone has reported; each of 4 silent
        record of C: left, a post of it alone has reported; Bitails serviceError, keeps nothing; WoC serviceError, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal success, may hold it
        memory of P: no row
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        abort C: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        == an hour later
        K: held by P
        P unproven/unmined, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x17, post P x1, root K x1, status C x1
        record of P: left, a post of it alone has reported; Bitails serviceError, keeps nothing; WoC serviceError, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal success, may hold it
        abort P: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        ==== Classic, Bitails, PromiseAll
        == C is posted and taken
        K: held by P
        P sending/unsent, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x1, path P x1, post C x1, root K x2
        record of P: left, no post of it alone has reported; each of 4 silent
        record of C: left, a post of it alone has reported; Bitails success, may hold it; WoC serviceError, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        memory of P: no row
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        abort C: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        == an hour later
        K: held by P
        P unproven/unmined, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x17, post P x1, root K x1, status C x1
        record of P: left, a post of it alone has reported; Bitails success, may hold it; WoC serviceError, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        abort P: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        ==== Arcade, First, PromiseAll
        == C is posted and taken
        K: held by P
        P sending/unsent, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x1, path P x1, post C x1, root K x2
        record of P: left, no post of it alone has reported; ArcadeV2 success, may hold it; Bitails silent, may hold it; WoC silent, may hold it
        record of C: left, a post of it alone has reported; ArcadeV2 success, may hold it; Bitails serviceError, keeps nothing; WoC serviceError, keeps nothing
        memory of P: no row
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        abort C: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        == an hour later
        K: held by P
        P unproven/unmined, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x17, post P x1, root K x1, status C x1
        record of P: left, a post of it alone has reported; ArcadeV2 success, may hold it; Bitails serviceError, keeps nothing; WoC serviceError, keeps nothing
        abort P: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        ==== Arcade, FirstUnread, PromiseAll
        == C is posted and taken
        K: held by P
        P sending/unsent, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x1, path P x1, post C x1, root K x2, status C x1
        record of P: left, no post of it alone has reported; each of 3 silent
        record of C: left, a post of it alone has reported; ArcadeV2 silent, may hold it; Bitails serviceError, keeps nothing; WoC serviceError, keeps nothing
        memory of P: no row
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        abort C: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        == an hour later
        K: held by P
        P unproven/unmined, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x17, post P x1, root K x1, status C x1
        record of P: left, a post of it alone has reported; ArcadeV2 success, may hold it; Bitails serviceError, keeps nothing; WoC serviceError, keeps nothing
        abort P: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        ==== Classic, First, UntilSuccess
        == C is posted and taken
        K: held by P
        P sending/unsent, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x1, path P x1, post C x1, root K x2
        record of P: left, no post of it alone has reported; each of 1 silent
        record of C: left, a post of it alone has reported; arcTaal success, may hold it
        memory of P: TaalArcBeef handed
        abort P: Invalid transaction status: cannot abort action: transaction P has a recorded acceptance (TaalArcBeef recorded 'handed'); only a transaction never accepted can be retired
        abort C: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        == an hour later
        K: held by P
        P unproven/unmined, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x17, post P x1, root K x1, status C x1
        record of P: left, a post of it alone has reported; arcTaal success, may hold it
        abort P: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        ==== Arcade, First, UntilSuccess
        == C is posted and taken
        K: held by P
        P sending/unsent, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x1, path P x1, post C x1, root K x2
        record of P: left, no post of it alone has reported; ArcadeV2 success, may hold it
        record of C: left, a post of it alone has reported; ArcadeV2 success, may hold it
        memory of P: ArcadeV2 seen
        abort P: Invalid transaction status: cannot abort action: transaction P has a recorded acceptance (ArcadeV2 recorded 'seen'); only a transaction never accepted can be retired
        abort C: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        == an hour later
        K: held by P
        P unproven/unmined, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x17, post P x1, root K x1, status C x1
        record of P: left, a post of it alone has reported; ArcadeV2 success, may hold it
        abort P: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
    ");
}

/// A node's word of P, pushed, makes it a payment taken, and its pushed proof completes it.
#[tokio::test]
async fn a_nodes_word_and_a_proof_of_a_carried_payment_raise_it() {
    let mut t = Story::of_p(Mode::Classic).await;
    t.child("C", 0, Made::Queued).await;
    t.taken(Taker::First, "C").await;
    let bytes = t.s.bytes("P").await;
    t.s.net.knows(&t.s.txid("P"), bytes);
    t.s.event("P", "SEEN_ON_NETWORK", &[]).await;
    t.reads("a node has P", &["P"]).await;
    t.aborts("P").await;
    t.an_hour().await;
    t.reads("an hour later", &["P"]).await;
    let bytes = t.s.bytes("P").await;
    t.s.net.mines_bytes(&t.s.txid("P"), bytes);
    let pushed = t.s.proof_pushed("P").await;
    t.says(&format!("the proof of P: {pushed}"));
    t.reads("P is proven", &["P"]).await;
    t.aborts("P").await;
    t.is("
        == a node has P
        K: held by P
        P unproven/unmined, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x1, path P x1, post C x1, root K x2
        record of P: left, no post of it alone has reported; each of 4 silent
        abort P: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        == an hour later
        K: held by P
        P unproven/unmined, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: header x17, status C x1, status P x1
        record of P: left, no post of it alone has reported; each of 4 silent
        the proof of P: Some(Ingested
        == P is proven
        K: held by P
        P completed/completed, outputs held by C and free
        C unproven/unmined, outputs free
        balance 4971
        asked: root P x1
        record of P: left, no post of it alone has reported; each of 4 silent
        abort P: Invalid transaction status: cannot abort action: action with status 'completed' cannot be aborted
    ");
}

/// The status of a carried P is read, so a source that has it makes it a payment taken.
#[tokio::test]
async fn a_source_that_has_a_carried_payment_makes_it_a_taken_one() {
    let mut t = Story::of_p(Mode::Classic).await;
    t.child("C", 0, Made::Posted).await;
    t.aborts("C").await;
    let bytes = t.s.bytes("P").await;
    t.s.net.knows(&t.s.txid("P"), bytes);
    t.s.forget_who_was_asked();
    t.an_hour().await;
    t.reads("an hour later", &["P"]).await;
    t.s.the_day().await;
    t.reads("a day later", &["P"]).await;
    t.is("
        abort C: aborted: true
        == an hour later
        K: held by P
        P unproven/unmined, outputs free
        C failed/invalid, outputs closed
        balance 2984
        asked: header x15, path C x1, post P x1, root K x1, status C x1, status P x1
        record of P: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        == a day later
        K: held by P
        P unproven/unmined, outputs free
        C failed/invalid, outputs closed
        balance 2984
        asked: header x429, path C x20, status C x20, status P x4
        record of P: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
    ");
}

// ---- (c) the child is aborted before any post of it

/// A child aborted before any post of it leaves P as it was: not offered, aborted at once.
#[tokio::test]
async fn a_payment_whose_child_never_left_is_aborted_at_once() {
    let mut t = Story::of_p(Mode::Classic).await;
    t.child("C", 0, Made::NoSend).await;
    t.an_hour().await;
    t.reads("C is kept too, an hour later", &["P", "C"]).await;
    t.aborts("C").await;
    t.aborts("P").await;
    t.reads("both are aborted", &[]).await;

    let mut u = Story::of_p(Mode::Classic).await;
    u.child("C", 0, Made::Queued).await;
    u.aborts("C").await;
    u.reads("the queued C is aborted", &["P"]).await;
    u.aborts("P").await;
    t.told.push_str(&u.told);
    t.is("
        == C is kept too, an hour later
        K: held by P
        P nosend/nosend, outputs held by C and free
        C nosend/nosend, outputs free
        balance 4971
        asked: header x15, root K x1
        record of P: never left
        record of C: never left
        abort C: aborted: true
        abort P: aborted: true
        == both are aborted
        K: free
        P failed/invalid, outputs free, not listed
        C failed/invalid, outputs closed
        balance 0
        asked: nobody
        abort C: aborted: true
        == the queued C is aborted
        K: held by P
        P nosend/nosend, outputs free
        C failed/invalid, outputs closed
        balance 2984
        asked: root K x1
        record of P: never left
        abort P: aborted: true
    ");
}

// ---- (d) the payment is named in a `sendWith`

/// A refused post of P alone lets it be aborted, also after a refused child carried it.
#[tokio::test]
async fn a_payment_sent_alone_and_refused_is_aborted() {
    let mut told = String::new();
    for mode in [Mode::Classic, Mode::Arcade] {
        let mut t = Story::of_p(mode).await;
        t.says(&format!("==== {mode:?}"));
        t.sends(&["P"]).await;
        t.reads("P is sent and refused", &["P"]).await;
        t.aborts("P").await;
        told.push_str(&t.told);
    }
    let mut t = Story::of_p(Mode::Classic).await;
    t.says("==== Classic, after the refused post of C carried it");
    t.child("C", 0, Made::Posted).await;
    t.aborts("C").await;
    t.aborts("P").await;
    t.sends(&["P"]).await;
    t.aborts("P").await;
    t.reads("both are aborted", &[]).await;
    told.push_str(&t.told);
    t.told = told;
    t.is("
        ==== Classic
        sendWith P: Sending
        == P is sent and refused
        K: held by P
        P sending/unsent, outputs free
        balance 2984
        asked: post P x1, root K x1, status P x1
        record of P: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        abort P: aborted: true
        ==== Arcade
        sendWith P: Sending
        == P is sent and refused
        K: held by P
        P sending/unsent, outputs free
        balance 2984
        asked: post P x1, root K x1
        record of P: left, a post of it alone has reported; ArcadeV2 serviceError, keeps nothing; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        abort P: aborted: true
        ==== Classic, after the refused post of C carried it
        abort C: aborted: true
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        sendWith P: Sending
        abort P: aborted: true
        == both are aborted
        K: free
        P failed/invalid, outputs closed
        C failed/invalid, outputs closed
        balance 0
        asked: post C x1, post P x1, root K x2, status C x1, status P x1
    ");
}

/// With Arcade a P sent alone and refused is offered, and held through its child.
#[tokio::test]
async fn a_payment_sent_alone_is_held_through_the_child_of_a_refused_batch() {
    let mut t = Story::of_p(Mode::Arcade).await;
    t.child("C", 0, Made::Posted).await;
    t.sends(&["P"]).await;
    t.reads("P is sent and refused", &["P", "C"]).await;
    t.aborts("P").await;
    t.aborts("C").await;
    t.an_hour().await;
    t.s.the_day().await;
    t.reads("a day later", &["P", "C"]).await;
    t.aborts("C").await;
    t.aborts("P").await;
    t.is("
        sendWith P: Sending
        == P is sent and refused
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: post C x1, post P x1, root K x2
        record of P: left, a post of it alone has reported; ArcadeV2 serviceError, keeps nothing; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        record of C: left, a post of it alone has reported; ArcadeV2 serviceError, may hold it; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        abort P: Invalid transaction status: cannot abort action: transaction P is held: transaction C, built on it, was handed to ArcadeV2, which answered 'serviceError'; only a transaction every broadcaster keeps nothing of can be aborted
        abort C: Invalid transaction status: cannot abort action: transaction C was handed to ArcadeV2, which answered 'serviceError'; only a transaction every broadcaster keeps nothing of can be aborted
        == a day later
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: header x444, path P x1, post C x5, post P x5, root K x10, status C x5, status P x5
        record of P: left, a post of it alone has reported; ArcadeV2 serviceError, keeps nothing; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        record of C: left, a post of it alone has reported; ArcadeV2 serviceError, may hold it; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        abort C: Invalid transaction status: cannot abort action: transaction C was handed to ArcadeV2, which answered 'serviceError'; only a transaction every broadcaster keeps nothing of can be aborted
        abort P: Invalid transaction status: cannot abort action: transaction P is held: transaction C, built on it, was handed to ArcadeV2, which answered 'serviceError'; only a transaction every broadcaster keeps nothing of can be aborted
    ");
}

/// P sent with its child is offered; it is aborted in the classic mode alone, a day later.
#[tokio::test]
async fn a_payment_sent_with_its_child_and_refused() {
    let mut told = String::new();
    for mode in [Mode::Classic, Mode::Arcade] {
        let mut t = Story::of_p(mode).await;
        t.says(&format!("==== {mode:?}"));
        t.child("C", 0, Made::NoSend).await;
        t.sends(&["P", "C"]).await;
        t.reads("both are sent and refused", &["P", "C"]).await;
        t.aborts("P").await;
        t.an_hour().await;
        t.reads("an hour later", &["P", "C"]).await;
        t.aborts("C").await;
        t.aborts("P").await;
        t.s.the_day().await;
        t.reads("a day later", &["P", "C"]).await;
        t.aborts("P").await;
        told.push_str(&t.told);
    }
    let t = Story {
        told,
        ..Story::of_p(Mode::Classic).await
    };
    t.is("
        ==== Classic
        sendWith P, C: Sending, Sending
        == both are sent and refused
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: post C x1, post P x1, root K x2, status C x1
        record of P: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool serviceError, may hold it; arcTaal serviceError, may hold it
        record of C: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to arcGorillaPool, which answered 'serviceError'; only a transaction every broadcaster keeps nothing of can be aborted
        == an hour later
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: header x15, path P x1, post C x1, post P x1, root K x2, status C x1, status P x1
        record of P: left, no post of it alone has reported; each of 4 silent
        record of C: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        abort C: aborted: true
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        == a day later
        K: held by P
        P sending/unsent, outputs free
        C failed/invalid, outputs closed
        balance 2984
        asked: header x429, path C x20, post P x4, root K x4, status C x20, status P x4
        record of P: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        record of C: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        abort P: aborted: true
        ==== Arcade
        sendWith P, C: Sending, Sending
        == both are sent and refused
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: post C x1, post P x1, root K x2
        record of P: left, a post of it alone has reported; ArcadeV2 silent, may hold it; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        record of C: left, a post of it alone has reported; ArcadeV2 serviceError, may hold it; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        == an hour later
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: header x15, path P x1, post C x1, post P x1, root K x2, status C x1, status P x1
        record of P: left, no post of it alone has reported; each of 3 silent
        record of C: left, a post of it alone has reported; ArcadeV2 serviceError, may hold it; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        abort C: Invalid transaction status: cannot abort action: transaction C was handed to ArcadeV2, which answered 'serviceError'; only a transaction every broadcaster keeps nothing of can be aborted
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        == a day later
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: header x429, post C x4, post P x4, root K x8, status C x4, status P x4
        record of P: left, no post of it alone has reported; each of 3 silent
        record of C: left, a post of it alone has reported; ArcadeV2 serviceError, may hold it; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
    ");
}

// ---- (e) two children carry the payment

/// P carried by a refused child and a taken one is offered alone; refused, it is held through the taken one.
#[tokio::test]
async fn a_payment_carried_by_a_refused_child_and_a_taken_one_is_offered_and_held() {
    // The answers are of the payment posted last, so in the first order those to
    // P's own post name C2.
    let mut told = String::new();
    for refused_first in [true, false] {
        let mut t = Story::of_p(Mode::Classic).await;
        t.says(&format!("==== the refused one first: {refused_first}"));
        t.child("C1", 0, Made::NoSend).await;
        for refused in [refused_first, !refused_first] {
            if refused {
                t.answered(Taker::Nobody, "C1");
                t.sends(&["C1"]).await;
            } else {
                t.child("C2", 1, Made::Queued).await;
                t.taken(Taker::First, "C2").await;
            }
        }
        t.reads("both are posted", &["P", "C1", "C2"]).await;
        t.aborts("C1").await;
        t.aborts("C2").await;
        t.aborts("P").await;
        t.an_hour().await;
        t.reads("an hour later", &["P"]).await;
        t.aborts("P").await;
        told.push_str(&t.told);
    }
    let t = Story {
        told,
        ..Story::of_p(Mode::Classic).await
    };
    t.is("
        ==== the refused one first: true
        sendWith C1: Sending
        == both are posted
        K: held by P
        P sending/unsent, outputs held by C1 and held by C2 and free
        C1 sending/unsent, outputs free
        C2 unproven/unmined, outputs free
        balance 5958
        asked: header x1, path P x1, post C1 x1, post C2 x1, post P x1, root K x5, status C1 x1, status P x1
        record of P: left, no post of it alone has reported; each of 4 silent
        record of C1: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        record of C2: left, a post of it alone has reported; Bitails serviceError, keeps nothing; WoC serviceError, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal success, may hold it
        abort C1: aborted: true
        abort C2: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        abort P: Invalid transaction status: cannot abort action: transaction P has a recorded acceptance (acceptance in the request's post history); only a transaction never accepted can be retired
        == an hour later
        K: held by P
        P sending/unsent, outputs free and held by C2
        C1 failed/invalid, outputs closed
        C2 unproven/unmined, outputs free
        balance 3971
        asked: header x17, path C1 x1, post P x1, root K x1, status C1 x1, status C2 x1, status P x1
        record of P: left, a post of it alone has reported; Bitails serviceError, keeps nothing; WoC serviceError, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal serviceError, may hold it
        abort P: Invalid transaction status: cannot abort action: transaction P has a recorded acceptance (acceptance in the request's post history); only a transaction never accepted can be retired
        ==== the refused one first: false
        sendWith C1: Sending
        == both are posted
        K: held by P
        P sending/unsent, outputs held by C1 and held by C2 and free
        C1 sending/unsent, outputs free
        C2 unproven/unmined, outputs free
        balance 5958
        asked: header x1, path P x1, post C1 x1, post C2 x1, root K x4, status C1 x1
        record of P: left, no post of it alone has reported; each of 4 silent
        record of C1: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        record of C2: left, a post of it alone has reported; Bitails serviceError, keeps nothing; WoC serviceError, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal success, may hold it
        abort C1: aborted: true
        abort C2: Invalid transaction status: cannot abort action: action with status 'unproven' records an acceptance and cannot be aborted
        abort P: Invalid transaction status: cannot abort action: transaction P was handed to a broadcaster, with no answer on record; only a transaction every broadcaster keeps nothing of can be aborted
        == an hour later
        K: held by P
        P sending/unsent, outputs free and held by C2
        C1 failed/invalid, outputs closed
        C2 unproven/unmined, outputs free
        balance 3971
        asked: header x17, path C1 x1, post P x1, root K x1, status C1 x1, status C2 x1, status P x1
        record of P: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
        abort P: Invalid transaction status: cannot abort action: transaction P is held: transaction C2, built on it, has a recorded acceptance (transaction status 'unproven' or a stored proof link); only a transaction every broadcaster keeps nothing of can be aborted
    ");
}

// ---- what a start writes, and what a host sees of it

/// A start writes P a sent payment and names the post; P by its txid, proven, or in a refused post stays.
#[tokio::test]
async fn a_start_writes_a_no_send_payment_it_carries_whole_as_sent() {
    let mut told = String::new();
    for cell in ["whole", "its own", "by txid", "refused", "proven"] {
        let mut t = Story::of_p(Mode::Classic).await;
        t.child("C", 0, Made::NoSend).await;
        let posted = if cell == "its own" { "P" } else { "C" };
        let txid = t.s.txid(posted);
        let mut bytes = real_ladder::stored_bundle(&t.s.store, &txid).await;
        match cell {
            "by txid" => {
                let mut beef = Beef::from_binary(&bytes).unwrap();
                beef.make_txid_only(t.s.txid("P").parse().unwrap());
                bytes = beef.to_binary().unwrap();
            }
            "refused" => t.aborts("C").await,
            "proven" => {
                // A store that holds a checked proof of a row still `nosend`.
                let raw = t.s.bytes("P").await;
                t.s.net.mines_bytes(&t.s.txid("P"), raw);
                t.s.proof_pushed("P").await;
                for back in [
                    "UPDATE transactions SET status = 'nosend' WHERE txid = ?",
                    "UPDATE proven_tx_reqs SET status = 'nosend' WHERE txid = ?",
                ] {
                    t.s.sql(back, &[&t.s.txid("P")]).await;
                }
            }
            _ => {}
        }
        t.says(&format!("==== {cell}"));
        t.host_starts(posted, &bytes).await;
        t.notes("as written", &["P", "C"]).await;
        t.reads("as read", &[]).await;
        told.push_str(&t.told);
    }
    let t = Story {
        told,
        ..Story::of_p(Mode::Classic).await
    };
    t.is(r#"
        ==== whole
        the host posts C: started
        == as written
        P sending/unsent: [noSendCarried by ["C"], submissionStarted]
        C sending/unsent: [submissionStarted]
        == as read
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: root K x1
        ==== its own
        the host posts P: started
        == as written
        P sending/unsent: [submissionStarted]
        C nosend/nosend: []
        == as read
        K: held by P
        P sending/unsent, outputs held by C and free
        C nosend/nosend, outputs free
        balance 4971
        asked: root K x1
        ==== by txid
        the host posts C: started
        == as written
        P nosend/nosend: []
        C sending/unsent: [submissionStarted]
        == as read
        K: held by P
        P nosend/nosend, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: root K x1
        abort C: aborted: true
        ==== refused
        the host posts C: Failed ancestor: C is failed in this wallet; nothing built on it is assembled or broadcast
        == as written
        P nosend/nosend: []
        C failed/invalid: []
        == as read
        K: held by P
        P nosend/nosend, outputs free
        C failed/invalid, outputs free, not listed
        balance 2984
        asked: root K x1
        ==== proven
        the host posts C: started
        == as written
        P nosend/nosend: [submissionStarted]
        C sending/unsent: [submissionStarted]
        == as read
        K: held by P
        P nosend/nosend, outputs held by C and free
        C sending/unsent, outputs free
        balance 4971
        asked: root K x1, root P x1
    "#);
}

/// `listActions` has P `sending` once a post carried it, and its change is that of any sending payment.
#[tokio::test]
async fn the_change_of_a_carried_payment_is_that_of_a_sending_one() {
    let mut t = Story::of_p(Mode::Classic).await;
    t.child("C", 0, Made::NoSend).await;
    t.seen_by_a_host("P is kept").await;
    t.sends(&["C"]).await;
    t.seen_by_a_host("a post of C carried P").await;
    let mut u = Story::of_p(Mode::Classic).await;
    u.child("C", 0, Made::NoSend).await;
    u.sends(&["P", "C"]).await;
    u.seen_by_a_host("both are sent themselves").await;
    t.told.push_str(&u.told);
    t.is(r#"
        == P is kept
        listActions: P NoSend
        offered: 0, without what is sending: 0
        an action over P's change: Err("Validation error: mustSpend[0]: output P.2 is not spendable: its transaction is nosend")
        an action that names no coin: Insufficient funds: need 505, have 0
        sendWith C: Sending
        == a post of C carried P
        listActions: P Sending
        offered: 2, without what is sending: 0
        an action over P's change: Err("Validation error: mustSpend[0]: output P.2 is not spendable: its transaction is sending")
        an action that names no coin: Insufficient funds: need 505, have 0
        sendWith P, C: Sending, Sending
        == both are sent themselves
        listActions: P Sending
        offered: 2, without what is sending: 0
        an action over P's change: Err("Validation error: mustSpend[0]: output P.2 is not spendable: its transaction is sending")
        an action that names no coin: Insufficient funds: need 505, have 0
    "#);
}

/// Named beside a new action a carried P answers `sending`, and the next pass posts it.
#[tokio::test]
async fn a_carried_payment_named_beside_a_new_action_is_posted_by_the_next_pass() {
    let mut t = Story::of_p(Mode::Classic).await;
    t.child("C", 0, Made::Posted).await;
    t.s.coin("L").await;
    t.s.forget_who_was_asked();
    let answer = t.pays(&["P"]).await;
    t.says(&format!("an action beside sendWith P: {answer}"));
    t.reads("in the call", &["P"]).await;
    t.s.next_pass().await;
    t.reads("the next pass", &["P"]).await;
    t.is("
        an action beside sendWith P: P Sending, N Sending
        == in the call
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        L: held by another
        balance 14448
        asked: post N x1, root L x1, status N x1
        record of P: left, no post of it alone has reported; each of 4 silent
        == the next pass
        K: held by P
        P sending/unsent, outputs held by C and free
        C sending/unsent, outputs free
        L: held by another
        balance 14448
        asked: header x1, post P x1, root K x1, status P x1
        record of P: left, a post of it alone has reported; Bitails doubleSpend, keeps nothing; WoC doubleSpend, keeps nothing; arcGorillaPool 465, keeps nothing; arcTaal 465, keeps nothing
    ");
}
