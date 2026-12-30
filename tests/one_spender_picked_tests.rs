//! AN ACTION NEVER HOLDS TWO TRANSACTIONS THAT SPEND ONE COIN, and the pick
//! sees to it: of two received payments of one coin it takes one and passes
//! the other over, and goes on to the wallet's other coins. A payment that
//! only the two together would cover is short of funds. A coin the call names
//! is never picked around. Through `Wallet::create_action`, on real SQLite and
//! a mock broadcaster; nothing is sent.
#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/received_roads.rs"]
mod roads;

use std::collections::{HashMap, HashSet};

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Beef, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    AbortActionArgs, CreateActionArgs, InternalizeActionArgs, InternalizeOutput, WalletInterface,
};
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{BroadcastOutcome, MonitorStorage, WalletStorageWriter};
use common::{
    args, beef_paying_parts, derived_key, p2pkh_bytes, paying_out, payment, spend_beef_apart, Post,
    World, ORIGIN, WORTH,
};
use roads::{insertion, naming};

const NODE: Post = Post::Takes(TakenBy::Node);
/// The check's own words where the call itself names both.
const ONE_COIN: &str = "the parent has no unspent output at vout 0";

/// A payment to `root` of one output for each of `worth`, over the coins that
/// `World::paid` spends: the two spend one coin.
fn rival(root: &PrivateKey, worth: &[u64], kept: bool) -> (InternalizeActionArgs, String) {
    rival_over(
        root,
        worth,
        kept,
        &beef_paying_parts(common::other_lock()).beef,
    )
}

/// [`rival`], over the coins the payment in `of` spends.
fn rival_over(
    root: &PrivateKey,
    worth: &[u64],
    kept: bool,
    of: &[u8],
) -> (InternalizeActionArgs, String) {
    let sender = PrivateKey::random().public_key();
    let suffixes = ["c3VmZml4", "c3VmZml5"];
    let locks = suffixes.map(|suffix| {
        let key = derived_key(root, &sender, "cHJlZml4", suffix);
        LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap()
    });
    let whole = Beef::from_binary(of).unwrap();
    let parent = whole.txs().iter().find(|tx| tx.bump_index().is_some());
    let parent = parent.unwrap().txid();
    let mut tx = Transaction::new();
    tx.set_version(1);
    // Every coin of the parent, as the other payment takes them.
    for vout in 0..5 {
        let mut input = TransactionInput::new(parent, vout);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        tx.inputs_mut().push(input);
    }
    for (satoshis, lock) in worth.iter().zip(&locks) {
        let out = TransactionOutput::new(*satoshis, lock.clone());
        tx.outputs_mut().push(out);
    }
    let mut beef = Beef::new();
    let at = beef.merge_bump(whole.bumps()[0].clone());
    let raw = whole.find_txid(parent).unwrap().raw_tx().unwrap();
    beef.merge_raw_tx(raw.to_vec(), Some(at)).unwrap();
    beef.merge_raw_tx(tx.to_binary(), None).unwrap();
    let outputs = (0..worth.len()).map(|at| InternalizeOutput {
        output_index: u32::try_from(at).unwrap(),
        ..payment(&sender, "cHJlZml4", suffixes[at])
    });
    let mut call = args(
        beef.to_binary_atomic(tx.txid()).unwrap(),
        payment(&sender, "cHJlZml4", suffixes[0]),
    );
    call.outputs = if kept {
        vec![insertion()]
    } else {
        outputs.collect()
    };
    (call, tx.id())
}

/// A payment of `coins` thousand less 500 to `root`, of coins no other spends.
fn good(root: &PrivateKey, coins: u32) -> (InternalizeActionArgs, String) {
    let sender = PrivateKey::random().public_key();
    let key = derived_key(root, &sender, "cHJlZml4", "c3VmZml4");
    let lock = LockingScript::from_binary(&p2pkh_bytes(&key)).unwrap();
    let (beef, txid) = spend_beef_apart(coins, lock);
    (args(beef, payment(&sender, "cHJlZml4", "c3VmZml4")), txid)
}

impl World {
    async fn receives(&self, (args, txid): (InternalizeActionArgs, String)) -> String {
        let _ = self.wallet.internalize_action(args, Some(ORIGIN)).await;
        self.seen_by_a_node(&txid).await;
        txid
    }

    async fn seen_by_a_node(&self, txid: &str) {
        let seen = self
            .store()
            .mark_transaction_seen_on_network_by(txid, "arc");
        seen.await.unwrap();
    }

    /// A wallet that holds `paid`, worth 4,500, and a rival of it with an
    /// output for each of `worth`, each on a node's word; `kept`, their coins
    /// are in a basket of their own.
    async fn with_a_pair(worth: &[u64], kept: bool) -> (Self, String) {
        let mut w = Self::new(&[NODE], &["unknown"]).await;
        if kept {
            w.paid.unmined.outputs = vec![insertion()];
        }
        w.presented().await;
        w.push().await;
        let other = w.receives(rival(&w.root, worth, kept)).await;
        (w, other)
    }

    async fn rows(&self) -> (i64, i64) {
        let all = "SELECT (SELECT COUNT(*) FROM transactions) + (SELECT COUNT(*) FROM outputs) \
                   + (SELECT COUNT(*) FROM proven_tx_reqs)";
        let taken = "SELECT COUNT(*) FROM outputs WHERE spendable = 0 OR spent_by IS NOT NULL";
        let read = |sql: &'static str| sqlx::query_scalar(sql).fetch_one(self.store().pool());
        (read(all).await.unwrap(), read(taken).await.unwrap())
    }

    /// `args` made, posted and taken: the coins it spends by their
    /// transactions, once no two transactions of what it stands on spend one
    /// coin.
    async fn makes(&self, mut args: CreateActionArgs) -> Result<Vec<String>, String> {
        args.options.as_mut().unwrap().no_send = Some(false);
        let (before, posts) = (self.rows().await, self.posts());
        let made = self.wallet.create_action(args, Some(ORIGIN)).await;
        self.settled(made, before, posts).await
    }

    async fn settled(
        &self,
        made: bsv_rs::Result<bsv_rs::wallet::CreateActionResult>,
        before: (i64, i64),
        posts: usize,
    ) -> Result<Vec<String>, String> {
        let made = match made {
            Ok(made) => made,
            Err(e) => {
                assert_eq!(self.rows().await, before, "nothing written: {e}");
                assert_eq!(self.posts(), posts, "nothing posted: {e}");
                return Err(e.to_string());
            }
        };
        let txid = made.txid.unwrap().to_string();
        assert_eq!(self.posts(), posts + 1, "posted once");
        let taken = BroadcastOutcome::Success;
        self.store()
            .update_transaction_status_after_broadcast(&txid, &taken)
            .await
            .unwrap();
        self.holds_one_spender_of_each_coin(&txid).await;
        Ok(self.last_action().await.0)
    }

    /// What the action `txid` was built on, as the store keeps it.
    async fn holds_one_spender_of_each_coin(&self, txid: &str) {
        let read = "SELECT input_beef FROM proven_tx_reqs WHERE txid = ?";
        let kept: Vec<u8> = sqlx::query_scalar(read)
            .bind(txid)
            .fetch_one(self.store().pool())
            .await
            .unwrap();
        let mut spenders = HashMap::new();
        for entry in Beef::from_binary(&kept).unwrap().txs() {
            let tx = Transaction::from_binary(entry.raw_tx().unwrap()).unwrap();
            for input in tx.inputs() {
                let coin = (input.get_source_txid().unwrap(), input.source_output_index);
                let other = spenders.insert(coin, tx.id());
                assert!(
                    other.is_none(),
                    "{txid} stands on {other:?} and {}",
                    tx.id()
                );
            }
        }
    }

    async fn output_of(&self, txid: &str) -> i64 {
        sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ? ORDER BY vout LIMIT 1")
            .bind(txid)
            .fetch_one(self.store().pool())
            .await
            .unwrap()
    }

    /// A payment that must spend the coins `named`.
    async fn makes_with(&self, named: &[i64], satoshis: u64) -> Result<Vec<String>, String> {
        let mut args = paying_out(satoshis, &[]);
        args.options.as_mut().unwrap().no_send = Some(false);
        let offer: Vec<i64> = sqlx::query_scalar("SELECT output_id FROM outputs")
            .fetch_all(self.store().pool())
            .await
            .unwrap();
        let (before, posts) = (self.rows().await, self.posts());
        let made = self
            .wallet
            .create_action_offering(args, Some(ORIGIN), &offer, named)
            .await;
        self.settled(made, before, posts).await
    }
}

fn of_the_pair(spends: &[String], pair: [&str; 2]) -> usize {
    spends.iter().filter(|s| pair.contains(&s.as_str())).count()
}

/// The run's scene: 18,000 counted, 9,000 of it two payments of one coin. A
/// plain payment is made at once, and so are the next ones, change of an
/// action over one of the pair among their coins.
#[tokio::test]
async fn a_wallet_that_holds_two_payments_of_one_coin_pays_on_and_on() {
    for round in 0..3 {
        let (w, other) = World::with_a_pair(&[WORTH], false).await;
        w.receives(good(&w.root, 5)).await;
        w.receives(good(&w.root, 5)).await;
        assert_eq!(w.wallet.balance().await.unwrap().total, 18_000);
        let pair = [w.paid.txid.as_str(), other.as_str()];
        for satoshis in [6_000, 3_000, 2_000] {
            let spends = w.makes(paying_out(satoshis, &[])).await;
            println!("PAID round {round}, {satoshis}: {spends:?}, the pair {pair:?}");
            assert!(of_the_pair(&spends.unwrap(), pair) <= 1);
        }
    }
}

/// What a store of ours holds: 15 received payments over one coin and 9 over
/// another, beside one good coin. All a payment can spend together is one of
/// each group and the good coin.
#[tokio::test]
async fn two_groups_of_payments_each_over_one_coin_are_worth_one_payment_each() {
    let w = World::new(&[NODE], &["unknown"]).await;
    let mut groups = [HashSet::new(), HashSet::new()];
    let apart = spend_beef_apart(5, common::other_lock()).0;
    let first = beef_paying_parts(common::other_lock()).beef;
    for (group, (of, count)) in groups.iter_mut().zip([(first, 15), (apart, 9)]) {
        for _ in 0..count {
            let payment = rival_over(&w.root, &[WORTH], false, &of);
            group.insert(w.receives(payment).await);
        }
        assert_eq!(group.len(), count);
    }
    w.receives(good(&w.root, 5)).await;
    assert_eq!(w.wallet.balance().await.unwrap().total, 25 * WORTH);
    let short = w.makes(paying_out(13_490, &[])).await.unwrap_err();
    assert!(short.contains("have 13500"), "{short}");
    let spends = w.makes(paying_out(13_000, &[])).await.unwrap();
    assert_eq!(spends.len(), 3);
    for group in &groups {
        assert_eq!(spends.iter().filter(|s| group.contains(*s)).count(), 1);
    }
}

/// Equal in worth, the one that stood first is kept.
#[tokio::test]
async fn of_two_payments_of_equal_worth_the_one_that_stood_first_is_taken() {
    let (w, other) = World::with_a_pair(&[WORTH], false).await;
    let third = w.receives(good(&w.root, 5)).await;
    let spends = w.makes(paying_out(6_000, &[])).await.unwrap();
    let spends: HashSet<String> = spends.into_iter().collect();
    assert_eq!(spends, HashSet::from([w.paid.txid.clone(), third]));
    assert!(!spends.contains(&other));
}

/// The amount needs both of the pair: short of funds, with what can be spent
/// together as its figure, and nothing written.
#[tokio::test]
async fn a_payment_that_only_the_two_together_would_cover_is_short_of_funds() {
    let (w, _) = World::with_a_pair(&[WORTH], false).await;
    for _ in 0..2 {
        let refused = w.makes(paying_out(6_000, &[])).await.unwrap_err();
        println!("SHORT {refused}");
        assert!(refused.contains("Insufficient funds"), "{refused}");
        assert!(refused.contains("4500"), "{refused}");
    }
    // What one of them covers is paid.
    assert_eq!(w.makes(paying_out(1_000, &[])).await.unwrap().len(), 1);
}

/// The one that stood first is kept, though the two coins of the other would
/// cover and it does not; where the other stood first it is spent.
#[tokio::test]
async fn the_payment_that_stood_first_is_kept_whatever_the_other_would_cover() {
    let (w, _) = World::with_a_pair(&[2_450, 2_450], false).await;
    let short = w.makes(paying_out(4_600, &[])).await.unwrap_err();
    assert!(short.contains("Insufficient funds"), "{short}");
    assert!(short.contains("have 4500"), "{short}");

    let w = World::new(&[NODE], &["unknown"]).await;
    let other = w.receives(rival(&w.root, &[2_450, 2_450], false)).await;
    w.presented().await;
    w.push().await;
    let spends = w.makes(paying_out(4_600, &[])).await;
    assert_eq!(spends, Ok(vec![other.clone(), other]));
}

/// The wallet's own change is built on the one that stood first: the other's
/// coin waits, and what the change does not cover is paid from other coins.
#[tokio::test]
async fn beside_change_built_on_one_of_the_pair_the_other_waits() {
    let (w, other) = World::with_a_pair(&[WORTH], false).await;
    let first = w.makes(paying_out(3_500, &[])).await.unwrap();
    assert_eq!(first, std::slice::from_ref(&w.paid.txid));
    let short = w.makes(paying_out(3_000, &[])).await.unwrap_err();
    assert!(short.contains("Insufficient funds"), "{short}");
    let third = w.receives(good(&w.root, 5)).await;
    let second = w.makes(paying_out(3_000, &[])).await.unwrap();
    assert!(second.contains(&third), "{second:?}");
    assert!(!second.contains(&other), "{second:?}");
}

/// A named coin is never picked around. One of the pair named, in `inputs` or
/// by the must-spend list, is spent, and the other is passed over for the
/// wallet's other coins; both named, the call is refused by the input that
/// spends the coin second.
#[tokio::test]
async fn a_named_coin_is_spent_and_the_other_of_its_pair_passed_over() {
    for swap in [false, true] {
        // By the must-spend list.
        let (w, other) = World::with_a_pair(&[WORTH], false).await;
        let mut pair = [w.paid.txid.clone(), other];
        pair.rotate_left(usize::from(swap));
        let ids = [w.output_of(&pair[0]).await, w.output_of(&pair[1]).await];
        let both = w.makes_with(&ids, 1_000).await.unwrap_err();
        assert!(both.contains(ONE_COIN), "{both}");
        let short = w.makes_with(&ids[..1], 6_000).await.unwrap_err();
        assert!(short.contains("Insufficient funds"), "{short}");
        let third = w.receives(good(&w.root, 5)).await;
        let spends = w.makes_with(&ids[..1], 6_000).await.unwrap();
        let named: HashSet<String> = spends.into_iter().collect();
        assert_eq!(named, HashSet::from([pair[0].clone(), third]));

        // In `inputs`, the coins kept in a basket; a payment of the pair the
        // pick could take is the rival of both.
        let (w, other) = World::with_a_pair(&[WORTH], true).await;
        let mut pair = [w.paid.txid.clone(), other];
        pair.rotate_left(usize::from(swap));
        let mut both = naming(&pair[0], 0, 1_000, &[]);
        let second = naming(&pair[1], 0, 1_000, &[]).inputs.unwrap();
        both.inputs.as_mut().unwrap().extend(second);
        for input in both.inputs.as_mut().unwrap() {
            input.unlocking_script = None;
        }
        let refused = w.makes(both).await.unwrap_err();
        assert!(refused.contains(ONE_COIN), "{refused}");
    }
}

/// One of the pair kept in a basket and named in `inputs`, the other in the
/// default basket, where the pick reaches it first.
#[tokio::test]
async fn a_coin_named_in_inputs_has_its_rival_passed_over() {
    let mut w = World::new(&[NODE], &["unknown"]).await;
    w.paid.unmined.outputs = vec![insertion()];
    w.presented().await;
    w.push().await;
    let other = w.receives(rival(&w.root, &[WORTH], false)).await;
    let mut call = naming(&w.paid.txid, 0, 6_000, &[]);
    call.options.as_mut().unwrap().sign_and_process = Some(false);
    let before = w.rows().await;
    let short = w.wallet.create_action(call.clone(), Some(ORIGIN)).await;
    let short = short.unwrap_err().to_string();
    assert!(short.contains("Insufficient funds"), "{short}");
    assert_eq!(w.rows().await, before);
    let third = w.receives(good(&w.root, 5)).await;
    let made = w.wallet.create_action(call, Some(ORIGIN)).await.unwrap();
    assert!(made.signable_transaction.is_some());
    let spends: HashSet<String> = w.last_action().await.0.into_iter().collect();
    assert_eq!(spends, HashSet::from([w.paid.txid.clone(), third]));
    assert!(!spends.contains(&other));
}

/// The caller's bundle brings one of the pair and the pick meets the other:
/// the action is the caller's over its own, and the wallet's rival is passed
/// over; a bundle that holds both is refused.
#[tokio::test]
async fn the_rival_of_what_the_callers_bundle_brings_is_passed_over() {
    let w = World::new(&[NODE], &["unknown"]).await;
    let other = w.receives(rival(&w.root, &[WORTH], false)).await;
    let bring = |bytes: Vec<u8>| {
        let mut call = naming(&w.paid.txid, 0, 6_000, &[]);
        call.input_beef = Some(bytes);
        call.options.as_mut().unwrap().sign_and_process = Some(false);
        call
    };
    let one = Beef::from_binary(&w.paid.unmined.tx).unwrap().to_binary();
    let one = one.unwrap();
    let mut both = Beef::from_binary(&one).unwrap();
    let theirs = rival(&w.root, &[WORTH - 1], false).0.tx;
    both.merge_beef(&Beef::from_binary(&theirs).unwrap())
        .unwrap();
    let third = w.receives(good(&w.root, 5)).await;
    let before = w.rows().await;
    let refused = bring(both.to_binary().unwrap());
    let refused = w.wallet.create_action(refused, Some(ORIGIN)).await;
    let refused = refused.unwrap_err().to_string();
    assert!(refused.contains(ONE_COIN), "{refused}");
    assert_eq!(w.rows().await, before);
    w.wallet
        .create_action(bring(one), Some(ORIGIN))
        .await
        .unwrap();
    let spends = w.last_action().await.0;
    assert_eq!(spends, [third], "not {other}");
}

/// One of the pair is proven, before the other came or after: the proven one
/// has the coin and the other is never picked.
#[tokio::test]
async fn beside_a_proven_payment_the_other_is_never_picked() {
    for proven_first in [true, false] {
        let w = World::new(&[NODE], &["unknown"]).await;
        if proven_first {
            assert_eq!(w.presented_mined().await, "accepted");
        }
        let other = w.receives(rival(&w.root, &[WORTH], false)).await;
        if !proven_first {
            w.presented_mined().await;
        }
        let short = w.makes(paying_out(6_000, &[])).await.unwrap_err();
        assert!(short.contains("Insufficient funds"), "{short}");
        let spends = w.makes(paying_out(1_000, &[])).await;
        assert_eq!(spends, Ok(vec![w.paid.txid.clone()]), "not {other}");
    }
}

/// A received payment and an action of the wallet's own over one coin of the
/// wallet, and two actions of the wallet's own: the store withholds the
/// change of one side, so the pick never meets the two.
#[tokio::test]
async fn an_own_action_and_its_rival_are_kept_apart_by_the_withheld_change() {
    // The wallet's coin is output 0 of the parent the payment spends whole.
    let w = World::new(&[NODE], &["unknown"]).await;
    let of = beef_paying_parts(common::other_lock());
    let parent = bsv_rs::Txid::from_hex(&of.parent_txid).unwrap();
    let whole = Beef::from_binary(&of.beef).unwrap();
    let mut mined = Beef::new();
    let at = mined.merge_bump(whole.bumps()[0].clone());
    let raw = whole.find_txid(parent).unwrap().raw_tx().unwrap();
    mined.merge_raw_tx(raw.to_vec(), Some(at)).unwrap();
    let coin = args(mined.to_binary_atomic(parent).unwrap(), insertion());
    w.wallet
        .internalize_action(coin, Some(ORIGIN))
        .await
        .unwrap();
    w.receives(good(&w.root, 5)).await;
    // More than the coin is worth: the wallet adds one of its own and has
    // change.
    let mut own = naming(&of.parent_txid, 0, 2_000, &[]);
    let input = &mut own.inputs.as_mut().unwrap()[0];
    input.unlocking_script = Some(vec![0]);
    input.unlocking_script_length = None;
    let made = w.makes(own).await;
    println!("OWN {made:?}");
    made.unwrap();
    w.presented().await;
    w.push().await;
    let third = w.receives(good(&w.root, 5)).await;
    let balance = w.wallet.balance().await.unwrap().total;
    println!("OWN AND RECEIVED: balance {balance}");
    let spends = w.makes(paying_out(6_000, &[])).await;
    println!("OWN AND RECEIVED: {spends:?}, {} and {third}", w.paid.txid);
    assert!(!spends.unwrap().contains(&w.paid.txid), "the withheld side");

    // Two of the wallet's own: one given up and taken by the network after
    // its coin went to the other.
    let w = World::new(&[NODE], &["unknown"]).await;
    w.receives(good(&w.root, 10)).await;
    let first = w.wallet.create_action(paying_out(1_000, &[]), Some(ORIGIN));
    let first = first.await.unwrap().txid.unwrap().to_string();
    let reference = first.clone();
    w.wallet
        .abort_action(AbortActionArgs { reference }, Some(ORIGIN))
        .await
        .unwrap();
    let second = w.wallet.create_action(paying_out(1_100, &[]), Some(ORIGIN));
    let second = second.await.unwrap().txid.unwrap().to_string();
    w.seen_by_a_node(&first).await;
    w.seen_by_a_node(&second).await;
    let short = w.makes(paying_out(9_000, &[])).await.unwrap_err();
    assert!(short.contains("Insufficient funds"), "{short}");
    let spends = w.makes(paying_out(1_000, &[])).await.unwrap();
    assert_eq!(spends, [second], "not {first}");
}
