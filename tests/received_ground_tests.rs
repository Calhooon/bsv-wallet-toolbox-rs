//! WHAT IS BUILT ON A RECEIVED PAYMENT THAT IS LOST OR HELD. An action spent
//! the payment's coin; then another transaction's checked proof beats the
//! payment, or its own unchecked proof is taken away and no node's word of it
//! is known. The change of that action, and what is built on it, is offered to
//! no action from that moment, by any road, at every setting, with the label
//! or without. The balance and `listOutputs` count it as before. The payment's
//! own coin, not spent yet, is offered to none either, one that arrived over a
//! parent with no proof among them.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/received_roads.rs"]
mod roads;
#[path = "common/received_scenes.rs"]
mod scenes;

use std::sync::Arc;

use bsv_rs::transaction::{MerklePath, MockChainTracker};
use bsv_rs::wallet::{CreateActionOutput, ListOutputsArgs, WalletInterface};
use bsv_wallet_toolbox_rs::{
    BroadcastOutcome, MonitorStorage, ProofIngestOutcome, ReceivedTake, WalletStorageWriter,
};
use common::{other_lock, paying_out, World, ORIGIN, RULE};
use roads::{insertion, over_an_unproven_parent, Did, Road, KEPT};
use scenes::{NODE, RIVAL_HEIGHT};

const SETTINGS: [ReceivedTake; 3] = [
    ReceivedTake::Node,
    ReceivedTake::NodeCounted,
    ReceivedTake::CheckedProof,
];
/// The coin of `InputsDefault` is the payment's own; here each is an action's.
const ROADS: [Road; 4] = [Road::Pick, Road::MustSpend, Road::Inputs, Road::Allocator];

/// The block of a payment's own proof.
const OWN_HEIGHT: u32 = RIVAL_HEIGHT - 10;

impl World {
    async fn word_of(&self, txid: &str) -> String {
        sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(self.store().pool())
            .await
            .unwrap()
    }

    /// An action, sent and taken, that spends the managed coin of `txid`, and
    /// makes change and a coin kept in [`KEPT`]; its txid.
    async fn builds_on(&self, txid: &str) -> String {
        let coin = [self.coin_of(txid, Road::MustSpend).await.0];
        let mut args = paying_out(500, &[RULE]);
        args.outputs = Some(vec![CreateActionOutput {
            locking_script: other_lock().to_binary(),
            satoshis: 1_000,
            output_description: "kept by the wallet".to_string(),
            basket: Some(KEPT.to_string()),
            custom_instructions: None,
            tags: None,
        }]);
        args.options.as_mut().unwrap().no_send = Some(false);
        let made = self
            .wallet
            .create_action_offering(args, Some(ORIGIN), &coin, &coin);
        let made = made.await.unwrap().txid.unwrap().to_string();
        let taken = BroadcastOutcome::Success;
        self.store()
            .update_transaction_status_after_broadcast(&made, &taken)
            .await
            .unwrap();
        made
    }

    /// The balance, and how many coins `listOutputs` answers of the default
    /// basket.
    async fn shown(&self) -> (u64, usize) {
        let list = ListOutputsArgs {
            basket: "default".to_string(),
            tags: None,
            tag_query_mode: None,
            include: None,
            include_custom_instructions: None,
            include_tags: None,
            include_labels: None,
            limit: None,
            offset: None,
            seek_permission: None,
        };
        let listed = self.wallet.list_outputs(list, Some(ORIGIN)).await.unwrap();
        let balance = self.wallet.balance().await.unwrap().total;
        (balance, listed.outputs.len())
    }

    /// No road reaches the coin of [`World::paid`], built on a payment, the
    /// label named or not.
    async fn asserts_nothing_is_offered(&self, name: &str) {
        self.asserts_refused(&ROADS, Did::NoGround, name).await;
    }

    /// None of `roads` reaches the coin of [`World::paid`], the label named or
    /// not: a coin that is named is refused as `why`.
    async fn asserts_refused(&self, roads: &[Road], why: Did, name: &str) {
        // The label of every received payment of the store, one a payment.
        let named: Vec<String> = sqlx::query_scalar(
            "SELECT 'underReceivedRule:' || txid FROM transactions WHERE is_outgoing = 0",
        )
        .fetch_all(self.store().pool())
        .await
        .unwrap();
        let named: Vec<&str> = named.iter().map(String::as_str).collect();
        assert!(!named.is_empty());
        for &road in roads {
            for labels in [&[][..], &[RULE], &named] {
                let refused = if road.picks() {
                    Did::NotOffered
                } else {
                    why.clone()
                };
                let did = self.does(road, labels).await;
                println!("CELL {name} {road:?} {labels:?}: {did:?}");
                assert_eq!(did, refused, "{name} {road:?} {labels:?}");
            }
        }
    }
}

/// `least`, the payment's own action or one built on it.
fn scenes() -> impl Iterator<Item = (ReceivedTake, bool)> {
    let deep = |least| [(least, false), (least, true)];
    SETTINGS.into_iter().flat_map(deep)
}

/// From the write that records the other's proof on, though the proof is not
/// as deep as the host asks and the line has not ended.
#[tokio::test]
async fn what_is_built_on_a_beaten_payment_is_offered_to_no_action() {
    for (least, deep) in scenes() {
        let name = format!("{least:?} deep={deep}");
        let mut w = World::asking(&[NODE], &["unknown"], least).await;
        let rival = w.with_a_rival().await;
        w.presented().await;
        let paid = w.paid.txid.clone();
        let mut last = w.builds_on(&paid).await;
        if deep {
            last = w.builds_on(&last).await;
        }
        let before = w.shown().await;
        assert!(before.0 > 0 && before.1 == 1, "{name}: {before:?}");

        let said = w.proves(&rival).await;
        let above = matches!(
            said,
            ProofIngestOutcome::DeferredAboveProcessedHeight { .. }
        );
        assert!(above, "{name}: {said:?}");
        assert_eq!(w.word_of(&paid).await, "sending", "{name}");
        assert_eq!(w.word_of(&last).await, "unproven", "{name}: not ended yet");
        w.paid.txid = last.clone();
        w.asserts_nothing_is_offered(&name).await;
        // The other is the mined one of two payments the store holds: what is
        // built on the beaten one is held back with it.
        assert_eq!(w.shown().await, (0, 0), "{name}: held back");

        // The write that ends the line is where it was.
        let depth = w.store().set_max_acceptable_proof_height(RIVAL_HEIGHT);
        depth.await.unwrap();
        w.proves(&rival).await;
        let pass = w.store().synchronize_transaction_statuses().await;
        pass.unwrap();
        for txid in [&paid, &last] {
            assert_eq!(w.word_of(txid).await, "failed", "{name}");
        }
    }
}

/// A sync's proof, checked by nobody, was spent over and is taken away: with no
/// node's word the payment is held, and what is built on it with it. A node's
/// word opens both.
#[tokio::test]
async fn what_is_built_on_a_payment_held_again_is_offered_to_no_action() {
    for (least, deep) in scenes() {
        for road in ROADS {
            let name = format!("{least:?} deep={deep} {road:?}");
            let mut w = World::asking(&[NODE], &["unknown"], least).await;
            assert_eq!(w.presented_mined().await, "accepted");
            for sql in [
                "DELETE FROM proof_root_checks",
                "DELETE FROM broadcast_seen",
                "DELETE FROM action_records",
            ] {
                w.run(sql).await;
            }
            let paid = w.paid.txid.clone();
            let mut last = w.builds_on(&paid).await;
            if deep {
                last = w.builds_on(&last).await;
            }
            let before = w.shown().await;
            assert!(w.store().demote_stale_proof(&paid).await.unwrap());
            assert_eq!(w.word_of(&paid).await, "sending", "{name}");
            w.paid.txid = last;
            w.asserts_nothing_is_offered(&name).await;
            assert_eq!(w.shown().await, before, "{name}: counted as it was");

            let heard = w.store().mark_transaction_seen_on_network_by(&paid, "arc");
            heard.await.unwrap();
            let did = w.does(road, &[RULE]).await;
            let should = match (road, least) {
                // Its signature names no rule.
                (Road::Allocator, ReceivedTake::NodeCounted | ReceivedTake::CheckedProof) => {
                    Did::NotOffered
                }
                _ => Did::Spent { labelled: true },
            };
            assert_eq!(did, should, "{name}: a node holds the payment");
        }
    }
}

/// A payment over a parent with no proof that a proof has beaten, or that is
/// held again with no node's word, at `least`: its own coin, managed change or
/// `kept` in a basket, is offered to nobody, the label named or not; nor is the
/// change of an action that `spent` it under the label.
async fn over_an_unproven_parent_and_lost(
    least: ReceivedTake,
    beaten: bool,
    spent: bool,
    kept: bool,
) {
    let name = format!("{least:?} beaten={beaten} spent={spent} kept={kept}");
    let mut w = World::asking(&[NODE], &["unknown"], least).await;
    let (mut args, txid) = over_an_unproven_parent(&w.root);
    if kept {
        args.outputs = vec![insertion()];
    }
    w.paid.txid = txid.clone();
    w.paid.unmined = args;
    let rival = w.with_a_rival().await;
    w.presented().await;
    w.push().await;
    let arrived: Vec<bool> =
        sqlx::query_scalar("SELECT over_unproven FROM action_records WHERE over_unproven NOTNULL")
            .fetch_all(w.store().pool())
            .await
            .unwrap();
    assert_eq!(arrived, [true], "{name}");

    let built = if spent {
        Some(w.builds_on(&txid).await)
    } else {
        None
    };
    if beaten {
        w.proves(&rival).await;
    } else {
        // Its own proof, as a sync brings one that nobody checked, taken away.
        let id = bsv_rs::Txid::from_hex(&txid).unwrap();
        let path = MerklePath::from_coinbase_txid(id, OWN_HEIGHT);
        let root = path.compute_root(None).unwrap().to_string();
        let mut headers = MockChainTracker::new(RIVAL_HEIGHT);
        headers.add_root(OWN_HEIGHT, root.clone());
        w.store().set_chain_tracker(Arc::new(headers)).await;
        let (path, hash) = (path.to_binary().unwrap(), "cc".repeat(32));
        w.store()
            .ingest_merkle_proof(&txid, &path, OWN_HEIGHT, &hash, Some(&root))
            .await
            .unwrap();
        assert_eq!(w.word_of(&txid).await, "completed", "{name}");
        w.run("DELETE FROM proof_root_checks").await;
        w.run("DELETE FROM broadcast_seen").await;
        assert!(w.store().demote_stale_proof(&txid).await.unwrap());
    }
    assert_eq!(w.word_of(&txid).await, "sending", "{name}");

    match built {
        Some(built) => {
            w.paid.txid = built;
            w.asserts_nothing_is_offered(&name).await;
        }
        None if kept => {
            let roads = [Road::Inputs];
            w.asserts_refused(&roads, Did::PaymentHeld, &name).await;
        }
        None => {
            let roads = [Road::Pick, Road::MustSpend, Road::Allocator];
            w.asserts_refused(&roads, Did::PaymentHeld, &name).await;
        }
    }
}

#[tokio::test]
async fn a_beaten_payment_over_an_unproven_parent_is_offered_to_nobody() {
    for least in SETTINGS {
        for (spent, kept) in [(false, false), (false, true), (true, false)] {
            over_an_unproven_parent_and_lost(least, true, spent, kept).await;
        }
    }
}

#[tokio::test]
async fn a_payment_over_an_unproven_parent_held_again_is_offered_to_nobody() {
    for least in SETTINGS {
        for (spent, kept) in [(false, false), (false, true), (true, false)] {
            over_an_unproven_parent_and_lost(least, false, spent, kept).await;
        }
    }
}
