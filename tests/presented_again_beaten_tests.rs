//! A RECEIVED PAYMENT P PRESENTED AT THE RECEIVE DOOR, AGAINST THE CHECKED
//! PROOF OF Q, another transaction that spends its coin (#1008): first
//! presented, presented again, and presented again after it ended, by each way
//! it ends. While the proof stands the answer is the typed one, failed by a
//! double spend that names Q, with no row written and nothing posted. An ended
//! payment that no standing proof beats is refused by its status. Each cell by
//! the storage trait and by the wallet, over this crate's store and over a
//! `StorageClient` of a server on it, with a label and with none.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/one_wallet.rs"]
mod one_wallet;
#[path = "common/received_rival.rs"]
mod rival;
#[path = "common/roads.rs"]
mod roads;

use std::collections::BTreeSet;
use std::sync::Arc;

use bsv_rs::transaction::{Beef, MockChainTracker};
use bsv_rs::wallet::{InternalizeActionArgs, ProtoWallet, WalletInterface};
use bsv_wallet_toolbox_rs::monitor::{reprove_anchor, ReproveOutcome};
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::storage::client::StorageClient;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, ReceivedTake, StorageSqlx, Wallet, WalletStorageProvider, WalletStorageWriter,
};
use common::{services, Post, World, ORIGIN};
use rival::{headers_of, other_of, Q_HEIGHT};

const BYTES: Post = Post::Takes(TakenBy::Broadcaster);
const NODE: Post = Post::Takes(TakenBy::Node);

/// How P stands when it is presented.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scene {
    /// Never presented before; the proof of Q is here.
    First,
    /// Presented once against that proof.
    AfterTheFirst,
    /// Held on a broadcaster's receipt, then ended on the proof of Q.
    HeldThenBeaten,
    /// Counted on a node's word, then ended on the proof of Q.
    CountedThenBeaten,
    /// Ended so, and a broadcaster then pushed that a node has it.
    BeatenThenPushed,
    /// Ended by the count of its offers; the proof of Q came later.
    CountedOutThenBeaten,
    /// Ended on the proof of Q, whose block then left the chain.
    ProofTakenBack,
    /// Ended on the proof of Q, which is stored still and whose root the
    /// headers no longer carry.
    RootGone,
    /// Ended by the count of its offers.
    CountedOut,
    /// Ended by its post failing, as a host tells the store.
    PostFailed,
    /// The wallet's own action, failed, beside the proof of Q.
    OwnBesideTheProof,
}

use Scene::*;

/// The scenes in which the checked proof of Q stands against a payment that
/// was received.
const BEATEN: [Scene; 6] = [
    First,
    AfterTheFirst,
    HeldThenBeaten,
    CountedThenBeaten,
    BeatenThenPushed,
    CountedOutThenBeaten,
];

const NOT_BEATEN: [Scene; 5] = [
    ProofTakenBack,
    RootGone,
    CountedOut,
    PostFailed,
    OwnBesideTheProof,
];

const FAILED_BY_Q: &str = "merge false, 0 satoshis, \
     Failed { status: DoubleSpend, competitors: [\"Q\"] }; \
     the wallet: sends [P Failed], reviews [P DoubleSpend beside Q]; written 0, posted 0";
const REFUSED: &str = "refused by its status; the wallet: refused by its status; \
     written 0, posted 0";

/// The proof of Q, which pays this wallet too, comes with Q.
async fn q_is_proven(w: &World) -> String {
    let q = other_of(w);
    headers_of(w, &q).await;
    let gate = w.store().set_max_acceptable_proof_height(Q_HEIGHT);
    gate.await.unwrap();
    let answer = w.wallet.internalize_action(q.mined, Some(ORIGIN)).await;
    assert_eq!(common::answer_word(answer, "Q"), "accepted");
    q.tx.id()
}

/// Headers that carry the blocks of P's bundles, and not Q's.
async fn without_q(w: &World) {
    let mut headers = MockChainTracker::new(Q_HEIGHT + 10);
    for call in [&w.paid.mined, &w.paid.unmined] {
        for path in Beef::from_binary(&call.tx).unwrap().bumps() {
            let root = path.compute_root(None).unwrap().to_string();
            headers.add_root(path.block_height, root);
        }
    }
    w.store().set_chain_tracker(Arc::new(headers)).await;
}

async fn sql(w: &World, statement: &'static str) {
    let told = sqlx::query(statement).bind(&w.paid.txid);
    told.execute(w.store().writer()).await.unwrap();
}

/// Eight offers of P are refused, and every source says it is absent.
async fn counted_out(w: &World) {
    assert_eq!(w.presented().await, "held");
    for _ in 0..8 {
        w.after(10_000).await;
        w.pass().await;
    }
}

async fn ended_on_the_proof(w: &World, first: &str) -> String {
    assert_eq!(w.presented().await, first);
    let q = q_is_proven(w).await;
    w.store().synchronize_transaction_statuses().await.unwrap();
    q
}

/// The store up to the presentation, and the txid of Q.
async fn ahead_of(scene: Scene) -> (World, String) {
    let post = match scene {
        HeldThenBeaten => BYTES,
        CountedOutThenBeaten | CountedOut | PostFailed => Post::Refuses,
        _ => NODE,
    };
    let w = World::asking(&[post], &["unknown"], ReceivedTake::Node).await;
    let txid = w.paid.txid.clone();
    let mut q = String::new();
    match scene {
        First => q = q_is_proven(&w).await,
        AfterTheFirst => {
            q = q_is_proven(&w).await;
            let args = w.paid.unmined.clone();
            let first = w.wallet.internalize_action(args, Some(ORIGIN)).await;
            assert!(first.is_err(), "{first:?}");
        }
        HeldThenBeaten => q = ended_on_the_proof(&w, "held").await,
        CountedThenBeaten | RootGone => {
            q = ended_on_the_proof(&w, "accepted").await;
            if scene == RootGone {
                without_q(&w).await;
            }
        }
        BeatenThenPushed => {
            q = ended_on_the_proof(&w, "accepted").await;
            let word = w.store().mark_transaction_seen_on_network_by(&txid, "arc");
            word.await.unwrap();
        }
        CountedOutThenBeaten => {
            counted_out(&w).await;
            q = q_is_proven(&w).await;
        }
        ProofTakenBack => {
            q = ended_on_the_proof(&w, "accepted").await;
            without_q(&w).await;
            let read = w.store().find_proven_txs_in_heights(Q_HEIGHT, Q_HEIGHT);
            let anchors = read.await.unwrap();
            let done = reprove_anchor(w.store(), w.wallet.services(), &anchors[0]).await;
            assert!(matches!(done, ReproveOutcome::Demoted { .. }), "{done:?}");
        }
        CountedOut => counted_out(&w).await,
        PostFailed => {
            assert_eq!(w.presented().await, "held");
            w.store().mark_internalized_tx_failed(&txid).await.unwrap();
        }
        OwnBesideTheProof => {
            q = ended_on_the_proof(&w, "accepted").await;
            sql(&w, "UPDATE transactions SET is_outgoing = 1 WHERE txid = ?").await;
        }
    }
    let row: Option<String> = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(&txid)
        .fetch_optional(w.store().pool())
        .await
        .unwrap();
    let ended = (!matches!(scene, First | AfterTheFirst)).then_some("failed");
    assert_eq!(row.as_deref(), ended, "{scene:?}");
    (w, q)
}

/// Every row of every table.
async fn rows(store: &StorageSqlx) -> BTreeSet<String> {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    assert!(tables.iter().any(|table| table == "transactions"));
    let mut all = BTreeSet::new();
    for table in tables {
        let columns: Vec<String> =
            sqlx::query_scalar("SELECT 'quote(\"' || name || '\")' FROM pragma_table_info(?)")
                .bind(&table)
                .fetch_all(store.pool())
                .await
                .unwrap();
        let columns = columns.join(" || ',' || ");
        let read = format!("SELECT '{table} ' || {columns} FROM \"{table}\"");
        let read: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(read))
            .fetch_all(store.pool())
            .await
            .unwrap();
        all.extend(read);
    }
    all
}

/// `said`, the two txids by their letters.
fn named(said: &str, p: &str, q: &str) -> String {
    let said = said.replace(p, "P");
    if q.is_empty() {
        said
    } else {
        said.replace(q, "Q")
    }
}

fn is_the_status_refusal(said: &str) -> bool {
    said.contains("Target transaction of internalizeAction has invalid status: Failed")
}

/// What `storage` answers of the payment, then what a wallet over it does.
async fn told<S: WalletStorageProvider + 'static>(
    w: &World,
    wallet: &Wallet<S, impl bsv_wallet_toolbox_rs::WalletServices + 'static>,
    args: &InternalizeActionArgs,
) -> String {
    let auth = w.auth().await;
    let storage = wallet.storage();
    let by_the_trait = match storage.internalize_action(&auth, args.clone()).await {
        Ok(result) => {
            assert!(result.base.accepted);
            assert_eq!(result.txid, w.paid.txid);
            let (merge, worth) = (result.is_merge, result.satoshis);
            format!("merge {merge}, {worth} satoshis, {:?}", result.answer())
        }
        Err(e) if is_the_status_refusal(&e.to_string()) => "refused by its status".into(),
        Err(e) => format!("{e:?}"),
    };
    let by_the_wallet = match wallet.internalize_action(args.clone(), Some(ORIGIN)).await {
        Ok(answer) => format!("{answer:?}"),
        Err(bsv_rs::Error::WalletReviewActions(r)) => {
            assert!(!r.message.contains("valid and held"), "{}", r.message);
            let sends = r.send_with_results.iter();
            let sends: Vec<_> = sends
                .map(|s| format!("{} {:?}", s.txid, s.status))
                .collect();
            let reviews = r.review_action_results.iter().map(|r| {
                let beside = r.competing_txs.iter().flatten();
                let beside: Vec<_> = beside.map(ToString::to_string).collect();
                let of = r.txid.as_ref().map(ToString::to_string).unwrap_or_default();
                format!("{of} {:?} beside {}", r.status, beside.join(" "))
            });
            let (sends, reviews) = (sends.join(", "), reviews.collect::<Vec<_>>().join(", "));
            format!("sends [{sends}], reviews [{reviews}]")
        }
        Err(e) if is_the_status_refusal(&e.to_string()) => "refused by its status".into(),
        Err(e) => format!("{e:?}"),
    };
    format!("{by_the_trait}; the wallet: {by_the_wallet}")
}

/// One scene, by each road, with a label and with none: the answers, the rows
/// that are not as they were and the posts.
async fn cells(scene: Scene) -> Vec<(String, String)> {
    let (w, q) = ahead_of(scene).await;
    let (store, auth) = (w.store().clone(), w.auth().await);
    let server = tokio::task::spawn_blocking(move || roads::serve(store, auth));
    let server = server.await.unwrap();
    let keys = ProtoWallet::new(Some(w.root.clone()));
    let client = StorageClient::new_unauthenticated(keys, server.url());
    let its_own = services(&w.paid, &[NODE], &["unknown"]);
    let remote = Wallet::new(Some(w.root.clone()), client, its_own)
        .await
        .unwrap();

    let mut cells = Vec::new();
    for over in ["its own store", "a remote store"] {
        for label in [None, Some("a sale".to_string())] {
            let cell = format!("{scene:?}, {over}, label {label:?}");
            let mut args = w.paid.unmined.clone();
            args.labels = label.map(|label| vec![label]);
            let before = rows(w.store()).await;
            let posts = || w.posts() + remote.services().call_count("post_beef");
            let posted = posts();
            let said = match over {
                "its own store" => told(&w, &w.wallet, &args).await,
                _ => told(&w, &remote, &args).await,
            };
            let after = rows(w.store()).await;
            let written = before.symmetric_difference(&after).count();
            let posted = posts() - posted;
            let said = named(&said, &w.paid.txid, &q);
            let said = format!("{said}; written {written}, posted {posted}");
            println!("{cell}: {said}");
            cells.push((cell, said));
        }
    }
    cells
}

async fn each_answers(scenes: &[Scene], wanted: &str) {
    let mut wrong = Vec::new();
    for &scene in scenes {
        let cells = cells(scene).await;
        wrong.extend(cells.into_iter().filter(|(_, said)| said != wanted));
    }
    assert!(wrong.is_empty(), "wanted {wanted}\n{wrong:#?}");
}

/// Every presentation against the standing proof is given the transaction that
/// beat the payment, as the first one is.
#[tokio::test]
async fn a_payment_a_standing_proof_beats_is_answered_with_the_one_that_beat_it() {
    each_answers(&BEATEN, FAILED_BY_Q).await;
}

/// An ended payment no proof stands against, and the wallet's own action.
#[tokio::test]
async fn an_ended_payment_no_standing_proof_beats_is_refused_by_its_status() {
    each_answers(&NOT_BEATEN, REFUSED).await;
}
