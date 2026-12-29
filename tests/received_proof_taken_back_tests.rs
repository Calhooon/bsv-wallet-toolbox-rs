//! A received payment whose stored proof is taken back. The block that held
//! it, its root checked, counts as a node's word of it: the payment stays
//! counted, or is held where the host waits for a proof. A proof nobody
//! checked leaves no word, and the payment stands on what else is known.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, ProtocolEra};
use bsv_rs::transaction::{
    ChainTracker, ChainTrackerError, MerkleHash, MerklePath, MerklePathLeaf,
};
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::monitor::{reprove_anchor, ReproveOutcome};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{TakenBy, TxStatusDetail};
use bsv_wallet_toolbox_rs::{
    BroadcastOutcome, GetStatusForTxidsResult, MonitorStorage, ReceivedTake, ReceivedWord,
    WalletStorageProvider, WalletStorageWriter,
};
use common::{held, paying_out, taken, Post, World, ORIGIN, RULE, WORTH};
use ReceivedWord::{Broadcaster, CheckedProof, NoBroadcaster, Node};

const BYTES: Post = Post::Takes(TakenBy::Broadcaster);
const NODE: Post = Post::Takes(TakenBy::Node);
/// What an action spends beside the fee.
const OUT: u64 = 1_000;
/// The block of the payment's proof.
const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 102;

/// A header service that has every root, or none, and from `after` questions
/// on the other.
struct Headers {
    has: bool,
    after: usize,
    asked: AtomicUsize,
}

impl Headers {
    fn all() -> Arc<Self> {
        Self::turning(true, usize::MAX)
    }

    fn none() -> Arc<Self> {
        Self::turning(false, usize::MAX)
    }

    fn turning(has: bool, after: usize) -> Arc<Self> {
        let asked = AtomicUsize::new(0);
        Arc::new(Self { has, after, asked })
    }
}

#[async_trait]
impl ChainTracker for Headers {
    async fn is_valid_root_for_height(&self, _: &str, _: u32) -> Result<bool, ChainTrackerError> {
        let turned = self.asked.fetch_add(1, Ordering::SeqCst) >= self.after;
        Ok(self.has != turned)
    }

    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(HEIGHT + 100)
    }
}

impl World {
    /// The words on record of the payment, by who said each.
    async fn record(&self) -> Vec<(String, String)> {
        let sql = "SELECT provider, status FROM broadcast_seen WHERE txid = ? ORDER BY provider";
        sqlx::query_as(sql)
            .bind(&self.paid.txid)
            .fetch_all(self.store().pool())
            .await
            .unwrap()
    }

    async fn run(&self, sql: &'static str) {
        sqlx::query(sql)
            .execute(self.store().writer())
            .await
            .unwrap();
    }

    /// The reorganisation's task meets the payment's proof, whose block our
    /// headers no longer carry.
    async fn reorganised(&self) {
        let anchors = self
            .store()
            .find_proven_txs_in_heights(HEIGHT, HEIGHT)
            .await
            .unwrap();
        assert_eq!(anchors.len(), 1);
        let done = reprove_anchor(self.store(), self.wallet.services(), &anchors[0]).await;
        assert!(matches!(done, ReproveOutcome::Demoted { .. }), "{done:?}");
    }

    /// The coins an action that names `labels` spends, by their transactions,
    /// or why it is refused. `posted`: it is sent, and taken.
    async fn spend(&self, labels: &[&str], posted: bool) -> Result<Vec<String>, String> {
        let mut args = paying_out(OUT, labels);
        args.options.as_mut().unwrap().no_send = Some(!posted);
        let made = self.wallet.create_action(args, Some(ORIGIN)).await;
        let txid = made.map_err(|e| e.to_string())?.txid.unwrap().to_string();
        if posted {
            let taken = BroadcastOutcome::Success;
            self.store()
                .update_transaction_status_after_broadcast(&txid, &taken)
                .await
                .unwrap();
        }
        Ok(sqlx::query_scalar(
            "SELECT o.txid FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by \
             WHERE t.txid = ?",
        )
        .bind(txid)
        .fetch_all(self.store().pool())
        .await
        .unwrap())
    }

    async fn asserts_no_pick_reaches(&self, labels: &[&str]) {
        let refused = self.spend(labels, false).await.unwrap_err();
        assert!(refused.starts_with("Insufficient funds"), "{refused}");
    }

    /// The payment's coin named by an action under the received rule.
    async fn named_under_the_rule(&self) -> Result<(), String> {
        let coin: i64 = sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ?")
            .bind(&self.paid.txid)
            .fetch_one(self.store().pool())
            .await
            .unwrap();
        let coin = [coin];
        let args = paying_out(OUT, &[RULE]);
        let made = self
            .wallet
            .create_action_offering(args, Some(ORIGIN), &coin, &coin);
        made.await.map(|_| ()).map_err(|e| e.to_string())
    }
}

/// The word a store keeps of a block that held a payment and left the chain:
/// a node's, under a name no broadcaster has.
fn a_block_held_it() -> (String, String) {
    ("replaced-block".to_string(), "seen".to_string())
}

/// The paths of `txids`, two of them, into one block at `height`.
fn paths_into_one_block(txids: [&str; 2], height: u32) -> [String; 2] {
    let leaf = |at: usize, own: bool| {
        if own {
            MerklePathLeaf::new_txid(at as u64, bsv_rs::Txid::from_hex(txids[at]).unwrap())
        } else {
            MerklePathLeaf::new(at as u64, MerkleHash::from_hex(txids[at]).unwrap())
        }
    };
    [0, 1].map(|own| {
        MerklePath {
            block_height: height,
            path: vec![vec![leaf(0, own == 0), leaf(1, own == 1)]],
        }
        .to_hex()
        .unwrap()
    })
}

/// The proof pass proves the payment on a root it re-uses for a second
/// transaction, and at its end the root no longer stands. In a store that
/// takes a payment on its proof alone the payment is held again, by that same
/// write; the next block's pass, the root standing, proves it.
#[tokio::test]
async fn a_host_that_waits_for_a_proof_holds_a_payment_whose_proof_the_pass_takes_back() {
    let w = World::asking(&[BYTES], &["unknown"], ReceivedTake::CheckedProof).await;
    assert_eq!(w.presented().await, "held");
    // A second payment in the same block.
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&w.root, &sender, "cHJlZml4", "b3RoZXI=");
    let lock = LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap();
    let (beef, other) = common::spend_beef_apart(5, lock);
    let args = common::args(beef, common::payment(&sender, "cHJlZml4", "b3RoZXI="));
    let answer = w.wallet.internalize_action(args, Some(ORIGIN)).await;
    assert_eq!(common::answer_word(answer, "the other"), "held");

    let txids = [w.paid.txid.as_str(), other.as_str()];
    let paths = paths_into_one_block(txids, HEIGHT);
    let mined = [0, 1].map(|i| TxStatusDetail {
        txid: txids[i].to_string(),
        status: "mined".to_string(),
        depth: Some(1),
        block_height: Some(HEIGHT),
        merkle_path: Some(paths[i].clone()),
        ..Default::default()
    });
    let source = MockWalletServices::builder()
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "a source".to_string(),
            status: "success".to_string(),
            error: None,
            results: mined.to_vec(),
        }))
        .build();
    let store = w.store();
    store.set_services(Arc::new(source));
    store.set_chain_tracker(Headers::turning(true, 1)).await;
    let block = |height| store.set_max_acceptable_proof_height(height);
    block(HEIGHT + 10).await.unwrap();

    let proven = store.synchronize_transaction_statuses().await.unwrap();

    assert!(proven.is_empty(), "both taken back: {proven:?}");
    assert_eq!(w.words().await, ("sending".into(), "unmined".into()));
    assert_eq!(w.seen().await, held(Node));
    assert_eq!(w.wallet.balance().await.unwrap().total, 0, "neither counts");
    assert_eq!(w.standing().await.taken_on, ReceivedTake::CheckedProof);
    assert!(w.record().await.contains(&a_block_held_it()));
    w.asserts_no_pick_reaches(&[]).await;
    w.asserts_no_pick_reaches(&[RULE]).await;

    store.set_chain_tracker(Headers::all()).await;
    block(HEIGHT + 11).await.unwrap();
    store.synchronize_transaction_statuses().await.unwrap();
    assert_eq!(w.words().await, ("completed".into(), "completed".into()));
    assert_eq!(w.standing().await.word, CheckedProof);
    assert_eq!(w.wallet.balance().await.unwrap().total, 2 * WORTH);
}

/// The payment came with its proof, and no node's word of it was on record.
/// The reorganisation's task takes the proof back: it stays counted, on the
/// word of the block that held it, and a plain action spends it as any
/// payment a node holds.
#[tokio::test]
async fn a_payment_that_came_with_its_proof_stays_counted_after_a_reorganisation() {
    let w = World::new(&[NODE], &["unknown"]).await;
    assert_eq!(w.presented_mined().await, "accepted");
    assert_eq!(
        w.record().await,
        [("chain".to_string(), "mined".to_string())]
    );

    w.reorganised().await;

    assert_eq!(w.words().await, ("unproven".into(), "unmined".into()));
    assert_eq!(w.seen().await, taken(Node));
    assert_eq!(w.record().await, [a_block_held_it()]);
    // It is no reason to leave the payment out of a send.
    for provider in ["ArcadeV2", "TaalArcBeef", "Bitails", "WhatsOnChain"] {
        let txids = std::slice::from_ref(&w.paid.txid);
        let seen = w.store().broadcast_seen_for(provider, txids).await;
        assert!(seen.unwrap().is_empty(), "{provider}");
    }
    assert_eq!(w.spend(&[], true).await, Ok(vec![w.paid.txid.clone()]));

    assert_eq!(w.presented_mined().await, "accepted");
    assert_eq!(w.words().await.0, "completed");
    assert_eq!(w.standing().await.word, CheckedProof);
}

/// In a store that waits for proofs the same payment is held.
#[tokio::test]
async fn a_host_that_waits_for_a_proof_holds_it_after_a_reorganisation() {
    let w = World::asking(&[NODE], &["unknown"], ReceivedTake::CheckedProof).await;
    assert_eq!(w.presented_mined().await, "accepted");
    w.reorganised().await;
    assert_eq!(w.words().await, ("sending".into(), "unmined".into()));
    assert_eq!(w.seen().await, held(Node));
    w.asserts_no_pick_reaches(&[]).await;
    w.asserts_no_pick_reaches(&[RULE]).await;
    assert_eq!(w.presented_mined().await, "accepted");
    assert_eq!(w.seen().await, taken(CheckedProof));
}

/// A node's word was on record before the proof: it stays, and so does the
/// payment.
#[tokio::test]
async fn a_payment_a_node_held_stays_counted_after_a_reorganisation() {
    let w = World::new(&[NODE], &["unknown"]).await;
    assert_eq!(w.presented().await, "accepted");
    let before = w.record().await;
    assert_eq!(before.len(), 1);
    assert_eq!(w.presented_mined().await, "accepted");
    w.reorganised().await;
    assert_eq!(w.words().await, ("unproven".into(), "unmined".into()));
    assert_eq!(w.seen().await, taken(Node));
    assert!(w.record().await.contains(&before[0]));
}

/// The status review's own demotion, of a proof nobody checked that a row
/// links beside no request: no word is kept from it.
#[tokio::test]
async fn a_linked_proof_nobody_checked_leaves_the_payment_to_its_other_words() {
    for (word, stands) in [
        (None, held(NoBroadcaster)),
        (Some("accepted"), held(Broadcaster)),
        (Some("seen"), taken(Node)),
    ] {
        let w = World::new(&[NODE], &["unknown"]).await;
        assert_eq!(w.presented_mined().await, "accepted");
        for sql in [
            "DELETE FROM proof_root_checks",
            "DELETE FROM broadcast_seen",
            "UPDATE proven_tx_reqs SET proven_tx_id = NULL",
            "DELETE FROM proven_tx_reqs",
            "UPDATE transactions SET status = 'unproven'",
        ] {
            w.run(sql).await;
        }
        if let Some(word) = word {
            let said = w.store().record_broadcast_seen(&w.paid.txid, "arc", word);
            said.await.unwrap();
        }
        w.store().set_chain_tracker(Headers::none()).await;
        let log = MonitorStorage::review_status(w.store()).await.unwrap().log;
        assert!(log.contains("Demoted the unchecked proof"), "{log}");

        assert_eq!(w.seen().await, stands, "{word:?}");
        assert_eq!(w.words().await.1, "unmined");
        assert!(!w.record().await.contains(&a_block_held_it()));
        if stands == held(NoBroadcaster) {
            let refused = w.named_under_the_rule().await.unwrap_err();
            assert!(refused.starts_with("Payment held"), "{refused}");
        }
    }
}

/// The payment was proven, a plain action spent its coin, and the proof is
/// taken back. Nothing of the action is ended or released; its change is
/// counted: at the default it is the wallet's own, offered to any action; at
/// the other two settings under the received rule alone until the payment is
/// proven again.
#[tokio::test]
async fn the_change_of_an_action_over_a_payment_whose_proof_is_taken_back_waits_for_it() {
    for (least, row, plain) in [
        (ReceivedTake::Node, "unproven", true),
        (ReceivedTake::NodeCounted, "unproven", false),
        (ReceivedTake::CheckedProof, "sending", false),
    ] {
        let w = World::asking(&[NODE], &["unknown"], least).await;
        assert_eq!(w.presented_mined().await, "accepted");
        assert_eq!(w.spend(&[], true).await, Ok(vec![w.paid.txid.clone()]));
        let line = "SELECT t.txid, t.status, o.spendable, s.txid FROM outputs o \
                    JOIN transactions t ON t.transaction_id = o.transaction_id \
                    LEFT JOIN transactions s ON s.transaction_id = o.spent_by \
                    WHERE o.change = 1 ORDER BY o.output_id";
        type Line = Vec<(String, String, bool, Option<String>)>;
        let read = || async {
            let read = sqlx::query_as(line).fetch_all(w.store().pool()).await;
            read.unwrap() as Line
        };
        let before = read().await;
        let action = before[1].0.clone();
        assert_eq!(before[0].1, "completed");
        assert_eq!(before[0].3.as_ref(), Some(&action));
        assert_eq!((before[1].1.as_str(), before[1].2), ("unproven", true));
        let kept = w.wallet.balance().await.unwrap().total;
        assert!(kept > OUT && kept < WORTH, "{kept}");

        w.reorganised().await;

        let mut after = before.clone();
        after[0].1 = row.to_string();
        assert_eq!(read().await, after, "the payment's word alone moved");
        assert_eq!(w.wallet.balance().await.unwrap().total, kept);
        let labels: &[&str] = if plain {
            &[]
        } else {
            w.asserts_no_pick_reaches(&[]).await;
            &[RULE]
        };
        let spends = w.spend(labels, false).await.unwrap();
        assert_eq!(spends, [action], "{least:?}: the change alone");
    }
}
