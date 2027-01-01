//! WHAT `received_payments` SAYS OF THE COINS, beside what `listOutputs`
//! counts of the payment over every basket and what each allocator gives: a
//! coin that was relinquished, a payment whose coins are held back, one
//! between a node's word and its row's move, and the wallet's own change built
//! on one. Real SQLite, a mock broadcaster; nothing is sent.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/received_roads.rs"]
mod roads;
#[path = "common/received_scenes.rs"]
mod scenes;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Beef, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{ListOutputsArgs, Outpoint, RelinquishOutputArgs, WalletInterface};
use bsv_wallet_toolbox_rs::{
    BroadcastOutcome, MonitorStorage, ReceivedPayment, ReceivedState, ReceivedTake, ReceivedWait,
    ReceivedWord, WalletStorageReader, WalletStorageWriter,
};
use common::{
    args, derived_key, other_lock, p2pkh_bytes, paying_out, payment, proven_beef_paying, World,
    ORIGIN, RULE,
};
use roads::{insertion, over_an_unproven_parent, Did, Road, KEPT, OUT};
use scenes::{BYTES, NODE};

const SETTINGS: [ReceivedTake; 3] = [
    ReceivedTake::Node,
    ReceivedTake::NodeCounted,
    ReceivedTake::CheckedProof,
];

/// The coin of [`two_coins`] that is managed change, and the one kept in
/// [`KEPT`].
const MANAGED: u64 = 4_000;
const IN_A_BASKET: u64 = 300;

/// A payment of two coins, managed change and one kept in a basket, over a
/// proven parent whose coin anyone may spend.
fn two_coins(w: &mut World) {
    let anyone = LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap();
    let (mined, coin) = proven_beef_paying(anyone);
    let sender = PrivateKey::random().public_key();
    let key = derived_key(&w.root, &sender, "cHJlZml4", "c3VmZml4");
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(&coin).unwrap(), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    tx.inputs_mut().push(input);
    let managed = LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap();
    for (satoshis, locking_script) in [(MANAGED, managed), (IN_A_BASKET, other_lock())] {
        tx.outputs_mut().push(TransactionOutput {
            satoshis: Some(satoshis),
            locking_script,
            change: false,
        });
    }
    w.paid.txid = tx.id();
    let mut beef = Beef::from_binary(&mined).unwrap();
    beef.merge_raw_tx(tx.to_binary(), None).unwrap();
    let id = bsv_rs::Txid::from_hex(&tx.id()).unwrap();
    let mut kept = insertion();
    kept.output_index = 1;
    w.paid.unmined = args(
        beef.to_binary_atomic(id).unwrap(),
        payment(&sender, "cHJlZml4", "c3VmZml4"),
    );
    w.paid.unmined.outputs.push(kept);
}

impl World {
    /// What `listOutputs` counts of `txid`, over every basket the wallet has.
    async fn listed(&self, txid: &str) -> u64 {
        let mut total = 0;
        for basket in ["default", KEPT] {
            let list = ListOutputsArgs {
                basket: basket.to_string(),
                tags: None,
                tag_query_mode: None,
                include: None,
                include_custom_instructions: None,
                include_tags: None,
                include_labels: None,
                limit: Some(100),
                offset: None,
                seek_permission: None,
            };
            let listed = self.wallet.list_outputs(list, Some(ORIGIN)).await.unwrap();
            let of_it = listed.outputs.iter();
            let of_it = of_it.filter(|o| o.outpoint.txid == txid);
            total += of_it.map(|o| o.satoshis).sum::<u64>();
        }
        total
    }

    /// What `received_payments` says of the payment.
    async fn read(&self) -> ReceivedPayment {
        self.read_of(&self.paid.txid).await
    }

    /// The same of the payment `txid`.
    async fn read_of(&self, txid: &str) -> ReceivedPayment {
        let auth = self.auth().await;
        let all = self.store().received_payments(&auth).await.unwrap();
        let mut of_it = all.into_iter().filter(|p| p.txid == txid);
        of_it.next().expect("the payment")
    }

    /// The coin `vout` of the payment is relinquished.
    async fn relinquishes(&self, vout: u32, basket: &str) {
        let args = RelinquishOutputArgs {
            basket: basket.to_string(),
            output: Outpoint::from_string(&format!("{}.{vout}", self.paid.txid)).unwrap(),
        };
        let done = self.wallet.relinquish_output(args, Some(ORIGIN)).await;
        assert!(done.unwrap().relinquished);
    }

    /// An action, sent and taken, that spends the managed coin of each of `of`
    /// under the label; its txid, and the amount of its change.
    async fn builds_on(&self, of: &[&str]) -> (String, u64) {
        let mut coins = Vec::new();
        for txid in of {
            coins.push(self.coin_of(txid, Road::MustSpend).await.0);
        }
        let mut args = paying_out(500, &[RULE]);
        args.options.as_mut().unwrap().no_send = Some(false);
        let made = self
            .wallet
            .create_action_offering(args, Some(ORIGIN), &coins, &coins);
        let made = made.await.unwrap().txid.unwrap().to_string();
        let taken = BroadcastOutcome::Success;
        let write = self
            .store()
            .update_transaction_status_after_broadcast(&made, &taken);
        write.await.unwrap();
        let change = self.listed(&made).await;
        assert!(change > 0);
        (made, change)
    }

    /// An action under `labels` that the wallet's own pick pays for, the one
    /// coin of the wallet being its own change.
    async fn picks_change(&self, labels: &[&str]) -> Did {
        let args = paying_out(OUT, labels);
        let made = self.wallet.create_action(args, Some(ORIGIN)).await;
        match made.map_err(|e| e.to_string()) {
            Ok(_) => {
                let (spends, labelled) = self.last_action().await;
                assert_eq!(spends.len(), 1);
                Did::Spent { labelled }
            }
            Err(e) if e.starts_with("Insufficient funds") => Did::NotOffered,
            Err(e) => panic!("{e}"),
        }
    }
}

/// The change beside `payment`: who made it, its amount and why it waits.
fn waiting(payment: &ReceivedPayment) -> Vec<(String, u64, ReceivedWait)> {
    let change = payment.change.iter();
    change
        .map(|c| (c.txid.clone(), c.satoshis, c.waits))
        .collect()
}

/// A relinquished coin is in no basket, so in no listing, in no pick and not
/// in the amount; nor is one whose basket was deleted.
#[tokio::test]
async fn a_relinquished_coin_is_not_in_the_amount() {
    let mut w = World::new(&[NODE], &["unknown"]).await;
    two_coins(&mut w);
    w.presented().await;
    w.push().await;
    let txid = w.paid.txid.clone();
    let amounts = || async { (w.read().await.satoshis, w.listed(&txid).await) };
    let both = MANAGED + IN_A_BASKET;
    assert_eq!(amounts().await, (both, both));

    w.run("UPDATE output_baskets SET is_deleted = 1 WHERE name = 'kept'")
        .await;
    assert_eq!(amounts().await, (MANAGED, MANAGED));
    w.run("UPDATE output_baskets SET is_deleted = 0").await;
    assert_eq!(amounts().await, (both, both));

    w.relinquishes(1, KEPT).await;
    assert_eq!(amounts().await, (MANAGED, MANAGED));
    w.relinquishes(0, "default").await;
    assert_eq!(amounts().await, (0, 0));
    for road in [Road::Pick, Road::Allocator] {
        assert_eq!(w.does(road, &[]).await, Did::NotOffered, "{road:?}");
    }
}

/// A payment the store holds back is worth nothing in the read, as in the
/// listing: its managed change and its coin in a basket both.
#[tokio::test]
async fn no_coin_of_a_payment_held_back_is_in_the_amount() {
    let mut w = World::new(&[NODE], &["unknown"]).await;
    two_coins(&mut w);
    let rival = w.with_a_rival().await;
    let first = w
        .store()
        .mark_transaction_seen_on_network_by(&rival.txid, "arc");
    first.await.unwrap();
    assert_eq!(w.presented().await, "held");
    w.push().await;

    let read = w.read().await;
    assert_eq!(read.standing.plain.waits, Some(ReceivedWait::Withheld));
    assert_eq!((read.satoshis, w.listed(&w.paid.txid).await), (0, 0));
    for road in [Road::Pick, Road::Allocator] {
        assert_eq!(w.does(road, &[]).await, Did::NotOffered, "{road:?}");
    }
}

/// Between a node's word and the write that counts the payment its row reads
/// `sending`: the wallet's own pick passes it over, and the store's public
/// allocator gives it, unless it is asked to leave those out. The read answers
/// for each, at every setting, and of a row that reads `nosend`, which neither
/// gives.
#[tokio::test]
async fn the_read_answers_as_each_allocator_does_before_the_payment_is_counted() {
    for least in SETTINGS {
        for status in ["sending", "nosend"] {
            let name = format!("{least:?} {status}");
            let w = World::asking(&[BYTES], &["unknown"], least).await;
            assert_eq!(w.presented().await, "held");
            let word = w.store().record_broadcast_seen(&w.paid.txid, "arc", "seen");
            word.await.unwrap();
            if status == "nosend" {
                w.run("UPDATE transactions SET status = 'nosend'").await;
            }
            assert_eq!(w.words().await.0, status);

            let standing = w.read().await.standing;
            let stands = (standing.state, standing.word);
            assert_eq!(stands, (ReceivedState::Held, ReceivedWord::Node), "{name}");
            let user = w.auth().await.user_id.unwrap();
            let basket = w.store().find_or_create_default_basket(user).await.unwrap();
            for exclude_sending in [false, true] {
                let why = match (least, status) {
                    (ReceivedTake::Node, "sending") if !exclude_sending => None,
                    (ReceivedTake::Node, _) => Some(ReceivedWait::NotCounted),
                    _ => Some(ReceivedWait::Setting),
                };
                let said = standing.allocator_waits(exclude_sending);
                assert_eq!(said, why, "{name} {exclude_sending}");
                let count = w
                    .store()
                    .count_change_inputs(user, basket.basket_id, exclude_sending);
                let given = count.await.unwrap();
                assert_eq!(given == 1, said.is_none(), "{name} {exclude_sending}");
            }
            assert!(standing.pick_waits(false).is_some(), "{name}");
            assert_eq!(w.does(Road::Pick, &[]).await, Did::NotOffered, "{name}");
            let did = match standing.allocator_waits(false) {
                None => Did::Spent { labelled: true },
                Some(_) => Did::NotOffered,
            };
            assert_eq!(w.does(Road::Allocator, &[]).await, did, "{name}");
        }
    }
}

/// Change built on a payment below its proof is listed, and beside that
/// payment in the read with why it waits: at the two stricter settings, where
/// no plain action is given it, until the payment's proof is checked. At the
/// default it is any coin, and the read has none.
#[tokio::test]
async fn the_wallets_own_change_is_beside_the_payment_it_waits_for() {
    for least in SETTINGS {
        let w = World::asking(&[NODE], &["unknown"], least).await;
        w.presented().await;
        let (change, worth) = w.builds_on(&[&w.paid.txid]).await;
        let deeper = w.builds_on(&[&change]).await;
        assert!(deeper.1 < worth && deeper.1 > OUT, "{least:?}");

        let read = w.read().await;
        assert_eq!(read.satoshis, 0, "{least:?}");
        let plain = if least == ReceivedTake::Node {
            assert_eq!(waiting(&read), [], "{least:?}");
            Did::Spent { labelled: false }
        } else {
            let (txid, satoshis) = deeper;
            let why = ReceivedWait::Setting;
            assert_eq!(waiting(&read), [(txid, satoshis, why)], "{least:?}");
            Did::NotOffered
        };
        assert_eq!(w.picks_change(&[]).await, plain, "{least:?}");

        assert_eq!(w.presented_mined().await, "accepted");
        assert_eq!(waiting(&w.read().await), [], "{least:?}: proven");
        if least != ReceivedTake::Node {
            let did = w.picks_change(&[]).await;
            assert_eq!(did, Did::Spent { labelled: false }, "{least:?}");
        }
    }
}

/// Change built on two payments is beside each, and waits for the one that is
/// left once the other's proof is checked. An action that names the rule is
/// given it, and what is spent is beside none.
#[tokio::test]
async fn change_built_on_two_payments_is_beside_each_it_waits_for() {
    for least in [ReceivedTake::NodeCounted, ReceivedTake::CheckedProof] {
        let w = World::asking(&[NODE], &["unknown"], least).await;
        w.presented().await;
        let (args, other) = over_an_unproven_parent(&w.root);
        let _ = w.wallet.internalize_action(args, Some(ORIGIN)).await;
        let word = w.store().mark_transaction_seen_on_network_by(&other, "arc");
        word.await.unwrap();
        let (change, worth) = w.builds_on(&[&w.paid.txid, &other]).await;
        let waits = [(change, worth, ReceivedWait::Setting)];
        assert_eq!(waiting(&w.read().await), waits, "{least:?}");
        assert_eq!(waiting(&w.read_of(&other).await), waits, "{least:?}");

        assert_eq!(w.presented_mined().await, "accepted");
        assert_eq!(waiting(&w.read().await), [], "{least:?}");
        assert_eq!(waiting(&w.read_of(&other).await), waits, "{least:?}");
        assert_eq!(w.picks_change(&[]).await, Did::NotOffered, "{least:?}");

        let did = w.picks_change(&[RULE]).await;
        assert_eq!(did, Did::Spent { labelled: true }, "{least:?}");
        assert_eq!(waiting(&w.read_of(&other).await), [], "{least:?}: spent");
    }
}

/// Change built on a payment that is held again, no node's word of it known,
/// waits at every setting, for an action that names the rule too.
#[tokio::test]
async fn change_built_on_a_payment_no_node_holds_says_so_at_every_setting() {
    for least in SETTINGS {
        let w = World::asking(&[NODE], &["unknown"], least).await;
        assert_eq!(w.presented_mined().await, "accepted");
        for sql in [
            "DELETE FROM proof_root_checks",
            "DELETE FROM broadcast_seen",
        ] {
            w.run(sql).await;
        }
        let (change, worth) = w.builds_on(&[&w.paid.txid]).await;
        assert_eq!(waiting(&w.read().await), [], "{least:?}: mined");
        let taken = w.store().demote_stale_proof(&w.paid.txid).await;
        assert!(taken.unwrap());

        let waits = [(change, worth, ReceivedWait::BuiltOnLost)];
        assert_eq!(waiting(&w.read().await), waits, "{least:?}");
        for labels in [&[][..], &[RULE]] {
            let did = w.picks_change(labels).await;
            assert_eq!(did, Did::NotOffered, "{least:?} {labels:?}");
        }
    }
}
