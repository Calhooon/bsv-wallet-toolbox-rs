//! WHAT A BROADCASTER MAY HOLD ENDS ON EVIDENCE ALONE (#944). P spends a coin;
//! C spends P's change and a second coin, and a broadcaster took C through the
//! crate's own `Services` over recorded answers (`common/real_ladder.rs`). P is
//! then over in each way a store holds it so, and the review passes: C stands
//! and its coin stays its own, whatever the status sources answer, until a
//! checked proof settles it.
#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/received_spend.rs"]
mod common;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/real_ladder.rs"]
mod real_ladder;
#[path = "common/sendwith_seed.rs"]
mod seed;
#[path = "common/standing.rs"]
mod standing;
use standing::with_and_without;
use with_and_without::{scenes, the_same_each_time};

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use bsv_wallet_toolbox_rs::benchmark_support::{LoopbackAnswer as Answer, LoopbackTable};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::Services;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, WalletServices, WalletStorageProvider, WalletStorageWriter,
};
use real_ladder::{posts, services, stored_bundle, Mode, Says, ARCADE, BITAILS, LADDERS, WOC};
use serde_json::json;
use standing::{coin, HEIGHT, SUFFIXES};
use standing::{fund, listed, mined, open, path_of, pay, request, sql, unsigned, word, W};

const LADDER: (Mode, PostBeefMode) = LADDERS[0];

/// Who made the post of C, and what it wrote of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Post {
    /// The store's send-waiting pass: a broadcaster took it.
    Store,
    /// The same pass, and no broadcaster answered.
    StoreUnanswered,
    /// The host, by `host_post` and its report.
    Host,
    /// The host by the services alone, which tells the store nothing.
    Unrecorded,
}

/// How P is over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Over {
    /// A host wrote `failed`.
    HostWrote,
    /// Its request reads `invalid`, its row stands: the review's check 1.
    InvalidRequest,
    /// A retire that did not reach C: its coin stays locked.
    Retired,
    /// An abort that did not reach C: its coin is free.
    Aborted,
    /// A competitor's checked proof one block short of the depth asked.
    ShortOfTheDepth,
    /// The same proof at the depth asked: evidence.
    AtTheDepth,
}

const NO_EVIDENCE: [Over; 5] = [
    Over::HostWrote,
    Over::InvalidRequest,
    Over::Retired,
    Over::Aborted,
    Over::ShortOfTheDepth,
];

/// What every status source answers of a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sources {
    Unknown,
    OneKnows,
    OneSilent,
    OneErrs,
}

const SOURCES: [Sources; 4] = [
    Sources::Unknown,
    Sources::OneKnows,
    Sources::OneSilent,
    Sources::OneErrs,
];

struct Line {
    store: StorageSqlx,
    w: W,
    funds: [String; 2],
    p: String,
    c: String,
}

async fn set_words(store: &StorageSqlx, txid: &str, row: &str, asks: &str) {
    for (statement, word) in [
        ("UPDATE transactions SET status = ? WHERE txid = ?", row),
        ("UPDATE proven_tx_reqs SET status = ? WHERE txid = ?", asks),
    ] {
        let set = sqlx::query(statement).bind(word).bind(txid);
        set.execute(store.writer()).await.unwrap();
    }
}

/// P and C, queued and never posted.
async fn queued() -> Line {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let first = fund(&root, &w, SUFFIXES[0]).await;
    let p = pay(&w, 1000).await;
    set_words(&store, &p, "unproven", "unmined").await;
    let second = fund(&root, &w, SUFFIXES[1]).await;
    let c = pay(&w, 12_000).await;
    for txid in [&p, &c] {
        set_words(&store, txid, "sending", "unsent").await;
    }
    Line {
        store,
        w,
        funds: [first, second],
        p,
        c,
    }
}

/// C posted, as `post` says, over P that stands. P has no word of its own.
async fn posted(post: Post) -> Line {
    let line = queued().await;
    let store = &line.store;
    let says = match post {
        Post::StoreUnanswered => Says::Silent,
        _ => Says::Takes,
    };
    let (services, table) = services(LADDER, &|_| says, &line.c);
    match post {
        Post::Store | Post::StoreUnanswered => {
            // Only C waits to be sent.
            set_words(store, &line.p, "unproven", "unmined").await;
            store.set_services(Arc::new(services));
            standing::pass(store, 60).await;
            let sent = store.send_waiting_transactions(Duration::from_secs(1));
            sent.await.unwrap();
            set_words(store, &line.p, "sending", "unsent").await;
        }
        Post::Host => {
            let (beef, txids) = (stored_bundle(store, &line.c).await, [line.c.clone()]);
            let post = store.host_post(&beef, &txids).await.unwrap();
            let words = services.post_beef(&beef, &txids).await.unwrap();
            post.report(&words).await.unwrap();
        }
        Post::Unrecorded => {
            let (beef, txids) = (stored_bundle(store, &line.c).await, [line.c.clone()]);
            services.post_beef(&beef, &txids).await.unwrap();
        }
    }
    assert!(posts(&table) > 0, "{post:?}: it was posted");
    line
}

/// Another transaction that spends the coin `of`.
fn competitor(of: &str) -> Transaction {
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(of.parse().unwrap(), 0);
    input.unlocking_script = Some(common::anyone_unlock());
    tx.inputs_mut().push(input);
    tx.outputs_mut()
        .push(TransactionOutput::new(777, common::other_lock()));
    tx
}

/// The proof of `tx` this store checked, at [`HEIGHT`].
async fn proven(store: &StorageSqlx, tx: &Transaction) {
    let (txid, path) = (tx.id(), path_of(&tx.id()));
    let root = bsv_rs::transaction::MerklePath::from_binary(&path)
        .unwrap()
        .compute_root(Some(bsv_rs::Txid::from_hex(&txid).unwrap()))
        .unwrap()
        .to_string();
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?, ?, 0, '', ?, ?, ?)",
    )
    .bind(&txid)
    .bind(HEIGHT)
    .bind(&root)
    .bind(&path)
    .bind(tx.to_binary())
    .execute(store.writer())
    .await
    .unwrap();
    sqlx::query("INSERT INTO proof_root_checks (txid, height, merkle_root) VALUES (?, ?, ?)")
        .bind(&txid)
        .bind(HEIGHT)
        .bind(&root)
        .execute(store.writer())
        .await
        .unwrap();
    // The bytes of a proof row are in the index of inputs, as a door writes it.
    store.index_inputs_again().await.unwrap();
}

/// The status sources as `says`, asked of anything; the explorers list the
/// second coin unspent.
fn sources(line: &Line, says: Sources) -> (Services, Arc<LoopbackTable>) {
    let (services, table) = services(LADDER, &|_| Says::Silent, &line.c);
    let unknown = json!([
        { "txid": line.p, "error": "unknown" }, { "txid": line.c, "error": "unknown" }
    ]);
    let woc = match says {
        Sources::OneKnows => json!([{ "txid": line.p, "error": "unknown" }, { "txid": line.c }]),
        _ => unknown,
    };
    let bitails = match says {
        Sources::OneErrs => Answer::status(503, ""),
        Sources::OneSilent => Answer::SendFault,
        _ => Answer::status(404, ""),
    };
    table.on("GET", ARCADE, "/tx/*", Answer::status(404, ""));
    let status = "/v1/bsv/main/txs/status";
    table.on("POST", WOC, status, Answer::json(200, &woc));
    table.on("GET", BITAILS, "/tx/*", bitails);
    let unspent = json!({ "script": "", "error": "", "result": [{
        "height": 0, "tx_pos": 0, "tx_hash": line.funds[1], "value": 9500,
        "isSpentInMempoolTx": false, "status": "unconfirmed" }] });
    let script = "/v1/bsv/main/script/*";
    table.on("GET", WOC, script, Answer::json(200, &unspent));
    table.on("GET", WOC, "/v1/bsv/main/tx/*", Answer::status(404, ""));
    table.on("GET", BITAILS, "/scripthash/*", Answer::status(404, ""));
    (services, table)
}

impl Line {
    /// P is over, after C's post.
    async fn over(&self, over: Over) {
        let (store, p) = (&self.store, self.p.as_str());
        match over {
            Over::HostWrote | Over::Retired => set_words(store, p, "failed", "invalid").await,
            Over::InvalidRequest => set_words(store, p, "sending", "invalid").await,
            Over::Aborted => {
                set_words(store, p, "failed", "invalid").await;
                let free = "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE txid = ?";
                sql(store, free, &self.funds[0]).await;
            }
            Over::ShortOfTheDepth | Over::AtTheDepth => {
                set_words(store, p, "failed", "doubleSpend").await;
                proven(store, &competitor(&self.funds[0])).await;
                let gate = HEIGHT - u32::from(over == Over::ShortOfTheDepth);
                let set = MonitorStorage::set_max_acceptable_proof_height(store, gate);
                set.await.unwrap();
            }
        }
    }

    async fn review(&self) {
        MonitorStorage::review_status(&self.store).await.unwrap();
    }

    /// C's row and request, and whether the coin it spends is its own.
    async fn child(&self) -> (String, String, bool) {
        (
            word(&self.store, &self.c).await,
            request(&self.store, &self.c).await.unwrap(),
            coin(&self.store, &self.funds[1]).await == (false, Some(self.c.clone())),
        )
    }
}

/// (a) P over by each road with no evidence, a held child, then the pass: the
/// child stands, its coin is not offered, its change is withheld.
#[tokio::test]
async fn a_held_child_stands_whatever_road_ended_its_parent() {
    let mut wrong = Vec::new();
    for over in NO_EVIDENCE {
        for post in [Post::Store, Post::StoreUnanswered, Post::Host] {
            let line = posted(post).await;
            let before = line.child().await;
            line.over(over).await;
            line.store.set_services(Arc::new(standing::unspent()));
            for _ in 0..2 {
                line.review().await;
            }
            let after = line.child().await;
            let offered = listed(&line.w).await;
            if after != before || !after.2 || after.0 == "failed" {
                wrong.push(format!("{over:?} {post:?}: {before:?} -> {after:?}"));
            }
            if word(&line.store, &line.p).await == "failed" && offered.contains(&line.c) {
                wrong.push(format!("{over:?} {post:?}: the change of C is offered"));
            }
            if offered.contains(&line.funds[1]) {
                wrong.push(format!("{over:?} {post:?}: the coin of C is offered"));
            }
        }
    }
    real_ladder::all_as_told(&wrong);
}

/// (b) The table: each road, each post, each answer of the status sources and
/// none asked. A held child reads the same in every cell, and one no record
/// says was posted ends where its parent is over. No source is asked of it.
#[tokio::test]
async fn no_answer_of_a_status_source_moves_a_held_child() {
    let (mut wrong, mut table_of) = (Vec::new(), Vec::new());
    for over in NO_EVIDENCE {
        for post in [Post::Store, Post::Host, Post::Unrecorded] {
            let mut read = Vec::new();
            for says in SOURCES.into_iter().map(Some).chain([None]) {
                let line = posted(post).await;
                line.over(over).await;
                let table = says.map(|says| {
                    let (services, table) = sources(&line, says);
                    line.store.set_services(Arc::new(services));
                    table
                });
                if says.is_none() {
                    // A pass that can ask nobody.
                    let (services, _) = services(LADDER, &|_| Says::Silent, "");
                    line.store.set_services(Arc::new(services));
                }
                line.review().await;
                let after = line.child().await;
                let asked = table.map_or(0, |table| {
                    let requests = table.requests();
                    let of_c = |r: &&String| r.contains("status") || r.contains(&line.c);
                    requests.iter().filter(of_c).count()
                });
                table_of.push(format!("{over:?} | {post:?} | {says:?} | {after:?}"));
                if asked > 0 {
                    wrong.push(format!("{over:?} {post:?} {says:?}: a source was asked"));
                }
                read.push(after);
            }
            // The coin of one that ends is the explorers' to say; the words
            // are not.
            let words: Vec<_> = read.iter().map(|(row, asks, _)| (row, asks)).collect();
            if words.iter().any(|word| *word != words[0]) {
                wrong.push(format!("{over:?} {post:?}: the answers move it: {read:?}"));
            }
            let stands = read.iter().all(|(row, _, own)| row != "failed" && *own);
            if stands != (post != Post::Unrecorded) {
                wrong.push(format!("{over:?} {post:?}: {read:?}"));
            }
        }
    }
    println!("{}", table_of.join("\n"));
    real_ladder::all_as_told(&wrong);
}

/// On evidence everything built on the dead payment ends, held or not.
#[tokio::test]
async fn a_checked_proof_at_the_depth_ends_a_held_child() {
    for post in [Post::Store, Post::StoreUnanswered, Post::Host] {
        let line = posted(post).await;
        line.over(Over::AtTheDepth).await;
        line.review().await;
        let (row, asks, _) = line.child().await;
        assert_eq!(
            (row.as_str(), asks.as_str()),
            ("failed", "invalid"),
            "{post:?}"
        );
    }
}

/// The depth is reached later: the pass that finds it so ends the child.
#[tokio::test]
async fn a_proof_short_of_the_depth_is_evidence_once_it_is_deep_enough() {
    let line = posted(Post::Store).await;
    line.over(Over::ShortOfTheDepth).await;
    line.review().await;
    assert_eq!(line.child().await.0, "unproven");
    MonitorStorage::set_max_acceptable_proof_height(&line.store, HEIGHT)
        .await
        .unwrap();
    line.review().await;
    assert_eq!(line.child().await.0, "failed");
}

/// What nobody holds and is built on the ended payment beside a held one ends
/// as before; and the pass that meets the held one again writes nothing.
#[tokio::test]
async fn beside_a_held_child_what_nobody_holds_ends_and_the_next_pass_writes_nothing() {
    let line = posted(Post::Store).await;
    unsigned(&line.w, 3000).await;
    line.over(Over::HostWrote).await;
    line.review().await;
    assert_eq!(line.child().await.0, "unproven");
    let unsigned: i64 = count(&line.store, "status = 'unsigned'").await;
    assert_eq!(unsigned, 0, "the action built on C has ended");
    let before = rows(&line.store).await;
    line.review().await;
    assert_eq!(rows(&line.store).await, before);
}

async fn count(store: &StorageSqlx, of: &str) -> i64 {
    let sql = format!("SELECT COUNT(*) FROM transactions WHERE {of}");
    let count = sqlx::query_scalar(sqlx::AssertSqlSafe(sql));
    count.fetch_one(store.pool()).await.unwrap()
}

async fn rows(store: &StorageSqlx) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT 't' || transaction_id || status || updated_at FROM transactions \
         UNION ALL SELECT 'r' || txid || status || attempts || updated_at || history FROM proven_tx_reqs \
         UNION ALL SELECT 'o' || output_id || spendable || COALESCE(spent_by, '') || updated_at FROM outputs \
         UNION ALL SELECT 'e' || event_id || event FROM monitor_events",
    )
    .fetch_all(store.pool())
    .await
    .unwrap()
}

/// What settles it: C's proof shows P in the chain, and the pass asks for P's
/// own, which raises it; or P's proof comes first, and raises it at once.
#[tokio::test]
async fn a_proof_of_the_held_child_or_of_its_parent_raises_the_parent() {
    for over in [Over::HostWrote, Over::InvalidRequest, Over::Aborted] {
        for the_childs_first in [true, false] {
            let line = posted(Post::Store).await;
            line.over(over).await;
            line.review().await;
            let at = format!("{over:?}, the child's first: {the_childs_first}");
            if the_childs_first {
                mined(&line.store, &line.c).await;
                assert_eq!(word(&line.store, &line.c).await, "completed", "{at}");
                let asks = request(&line.store, &line.p).await;
                assert_eq!(asks.as_deref(), Some("unmined"), "{at}: P's proof is asked");
                mined(&line.store, &line.p).await;
            } else {
                mined(&line.store, &line.p).await;
                line.review().await;
                assert_eq!(word(&line.store, &line.c).await, "unproven", "{at}");
                assert!(
                    listed(&line.w).await.contains(&line.c),
                    "{at}: offered again"
                );
            }
            let words = (
                word(&line.store, &line.p).await,
                request(&line.store, &line.p).await.unwrap(),
                coin(&line.store, &line.funds[0]).await,
            );
            let its_own = (false, Some(line.p.clone()));
            let want = ("completed".to_string(), "completed".to_string(), its_own);
            assert_eq!(words, want, "{at}");
        }
    }
}

/// A payment that is held itself, or through one built on it, is refused by
/// `abortAction` and left by each road that would end it on a word.
#[tokio::test]
async fn a_payment_held_through_its_child_is_refused_by_the_abort_and_the_retire() {
    let mut wrong = Vec::new();
    for post in [Post::Store, Post::StoreUnanswered, Post::Host] {
        for road in ["abort", "retire", "refused", "internalize"] {
            let line = posted(post).await;
            let store = &line.store;
            let before = (word(store, &line.p).await, line.child().await);
            let said = match road {
                "abort" => standing::try_abort(&line.w, &line.p).await,
                "retire" => {
                    let (services, _) = sources(&line, Sources::Unknown);
                    let done = store.retire_undeliverable_txid(&services, &line.p, "invalid");
                    done.await.map(|_| ()).map_err(|e| e.to_string())
                }
                "refused" => {
                    let done = MonitorStorage::mark_transaction_rejected(store, &line.p, false);
                    match done.await.unwrap() {
                        true => Ok(()),
                        false => Err("left".into()),
                    }
                }
                _ => {
                    let done = WalletStorageWriter::mark_internalized_tx_failed(store, &line.p);
                    done.await.unwrap();
                    Err("left".into())
                }
            };
            let after = (word(store, &line.p).await, line.child().await);
            if said.is_ok() || after != before {
                wrong.push(format!("{post:?} {road}: {said:?} {before:?} -> {after:?}"));
            }
        }
    }
    real_ladder::all_as_told(&wrong);
}

/// THE RECORD OF WHAT EACH SERVICE SAID IS NO GROUND OF THE ABORT (#1094):
/// every scene here, with it, without it and with one that says all.
#[test]
fn the_abort_answers_the_same_with_and_without_the_record() {
    the_same_each_time(
        include_str!("held_descendant_tests.rs"),
        scenes![
            a_held_child_stands_whatever_road_ended_its_parent,
            no_answer_of_a_status_source_moves_a_held_child,
            a_checked_proof_at_the_depth_ends_a_held_child,
            a_proof_short_of_the_depth_is_evidence_once_it_is_deep_enough,
            beside_a_held_child_what_nobody_holds_ends_and_the_next_pass_writes_nothing,
            a_proof_of_the_held_child_or_of_its_parent_raises_the_parent,
            a_payment_held_through_its_child_is_refused_by_the_abort_and_the_retire
        ],
    );
}
