//! WHAT IS BUILT ON A RECEIVED PAYMENT THAT IS LOST OR HELD. An action spent
//! the payment's coin; then another transaction's checked proof beats the
//! payment, or its own unchecked proof is taken away and no node's word of it
//! is known. The change of that action, and what is built on it, is offered to
//! no action from that moment, by any road, at every setting, with the label
//! or without. The balance and `listOutputs` count it as before.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/received_roads.rs"]
mod roads;
#[path = "common/received_scenes.rs"]
mod scenes;

use bsv_rs::wallet::{CreateActionOutput, ListOutputsArgs, WalletInterface};
use bsv_wallet_toolbox_rs::{
    BroadcastOutcome, MonitorStorage, ProofIngestOutcome, ReceivedTake, WalletStorageWriter,
};
use common::{other_lock, paying_out, World, ORIGIN, RULE};
use roads::{Did, Road, KEPT};
use scenes::{NODE, RIVAL_HEIGHT};

const SETTINGS: [ReceivedTake; 3] = [
    ReceivedTake::Node,
    ReceivedTake::NodeCounted,
    ReceivedTake::CheckedProof,
];
/// The coin of `InputsDefault` is the payment's own; here each is an action's.
const ROADS: [Road; 4] = [Road::Pick, Road::MustSpend, Road::Inputs, Road::Allocator];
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

    /// No road reaches the coin of [`World::paid`], the label named or not.
    async fn asserts_nothing_is_offered(&self, name: &str) {
        for road in ROADS {
            for labels in [&[][..], &[RULE]] {
                let refused = if road.picks() {
                    Did::NotOffered
                } else {
                    Did::NoGround
                };
                let did = self.does(road, labels).await;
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
        assert_eq!(w.shown().await, before, "{name}: counted as it was");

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
