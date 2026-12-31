//! OF THE PAYMENTS OF A STORE THAT SPEND ONE COIN, ONE IS COUNTED AND OFFERED
//! (#1090): the one that is mined; else the wallet's own action; else the
//! received one whose node's word stood first, and between those with none the
//! lower row. The others are kept and held: in no balance, offered to no
//! action, and what is built on them with them, until a checked proof decides.
//!
//! Every payment comes in by the receive door and every word by a status
//! frame. The coins the payments share are a stranger's: the wallet holds no
//! row of them.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/spenders.rs"]
mod spenders;
#[path = "common/standing.rs"]
mod standing;

use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::{MonitorStorage, ReceivedWait};
use common::payment;
use spenders::*;
use standing::*;

/// Every order of `n`.
fn orders(n: usize) -> Vec<Vec<usize>> {
    if n == 0 {
        return vec![Vec::new()];
    }
    let shorter = orders(n - 1);
    let put = |at: usize| {
        shorter.iter().map(move |order| {
            let mut order = order.clone();
            order.insert(at, n - 1);
            order
        })
    };
    (0..n).flat_map(put).collect()
}

/// (i) Two received payments of one coin, each on a node's word, in either
/// order of the words and of the rows.
#[tokio::test]
async fn of_two_received_payments_of_one_coin_the_one_whose_word_stood_first_is_offered() {
    for order in orders(2) {
        let mut scene = Scene::new().await;
        for _ in 0..2 {
            scene.received(&[1], &[]).await;
        }
        for (minute, at) in order.iter().enumerate() {
            scene.node_word(*at, minute).await;
        }
        scene
            .offers(&order[..1], &format!("two, words {order:?}"))
            .await;
    }
}

/// (i) The same where the node whose word stood first says after it that it
/// refuses the payment, that it keeps a rival too, or that it does not know it:
/// its first word is kept with its time, and the order with it. The kept row
/// alone says so, without the time the store keeps beside it.
#[tokio::test]
async fn the_payment_whose_word_stood_first_stays_first_when_its_node_takes_the_word_back() {
    for order in orders(2) {
        for later in ["rejected", "doubleSpend", "unknown"] {
            for time_kept in [true, false] {
                let mut scene = Scene::new().await;
                for _ in 0..2 {
                    scene.received(&[1], &[]).await;
                }
                for (minute, at) in order.iter().enumerate() {
                    scene.node_word(*at, minute).await;
                }
                let first = scene.txid(order[0]);
                let told = scene.store.record_broadcast_status(&first, "a node", later);
                told.await.unwrap();
                if !time_kept {
                    let time = "DELETE FROM monitor_state WHERE key = 'first_node_word:' || ?";
                    let gone = sqlx::query(time).bind(&first);
                    let gone = gone.execute(scene.store.writer()).await.unwrap();
                    assert_eq!(gone.rows_affected(), 1);
                }
                let told = format!("{later} after it, words {order:?}, time {time_kept}");
                scene.offers(&order[..1], &told).await;
            }
        }
    }
}

/// (ii), (iii) Payments linked by the coins they share, in every order of
/// their words: they are walked in that order and each is offered that shares
/// no coin with one offered before it.
#[tokio::test]
async fn of_linked_payments_each_is_offered_that_shares_no_coin_with_an_earlier_one_offered() {
    let groups: [(&str, &[&[u32]]); 4] = [
        ("three linked", &[&[1], &[1, 2], &[2]]),
        ("a ring of three", &[&[1, 2], &[2, 3], &[3, 1]]),
        ("a chain of four", &[&[1], &[1, 2], &[2, 3], &[3]]),
        ("a ring of four", &[&[1, 2], &[2, 3], &[3, 4], &[4, 1]]),
    ];
    for (name, group) in groups {
        let mut scene = Scene::new().await;
        for coins in group {
            scene.received(coins, &[]).await;
        }
        for at in 0..group.len() {
            scene.node_word(at, 0).await;
        }
        for order in orders(group.len()) {
            let mut offered: Vec<usize> = Vec::new();
            for (minute, at) in order.iter().enumerate() {
                let at_minute = format!("2026-01-01 00:{minute:02}:00");
                let sql = "UPDATE broadcast_seen SET seen_at = ? WHERE txid = ?";
                sqlx::query(sql)
                    .bind(at_minute)
                    .bind(scene.txid(*at))
                    .execute(scene.store.writer())
                    .await
                    .unwrap();
                let apart = |other: &usize| group[*other].iter().all(|c| !group[*at].contains(c));
                if offered.iter().all(apart) {
                    offered.push(*at);
                }
            }
            scene
                .offers(&offered, &format!("{name}, words {order:?}"))
                .await;
        }
    }
}

/// (iv) The proof of one decides, whatever the words: it is offered and the
/// other is not, from the write in which it is checked, though the store keeps
/// one that is not as deep as it asks for later.
#[tokio::test]
async fn the_mined_one_of_two_is_offered_whichever_word_stood_first() {
    for (mined, deep) in [(0, true), (1, true), (0, false), (1, false)] {
        let mut scene = Scene::new().await;
        for minute in 0..2 {
            let at = scene.received(&[1], &[]).await;
            scene.node_word(at, minute).await;
        }
        let txid = scene.txid(mined);
        if deep {
            mined_at(&scene.store, &txid, HEIGHT + 70).await;
        } else {
            let gate = MonitorStorage::set_max_acceptable_proof_height(&scene.store, HEIGHT);
            gate.await.unwrap();
            let (height, block) = (HEIGHT + 70, "cc".repeat(32));
            let path = MerklePath::from_coinbase_txid(scene.paid[mined].txid(), height);
            let path = path.to_binary().unwrap();
            let kept = scene
                .store
                .ingest_merkle_proof(&txid, &path, height, &block, None);
            let kept = kept.await.unwrap();
            let kept = format!("{kept:?}");
            assert!(kept.starts_with("DeferredAbove"), "{kept}");
        }
        let answers = scene.answers().await;
        println!("mined {mined}, deep {deep}: {answers:?}");
        assert_eq!(answers, Answers::all(&[mined]));
        assert_eq!(scene.waits(mined).await, (None, None));
        assert_eq!(
            scene.waits(1 - mined).await.0,
            Some(ReceivedWait::Beaten),
            "its reason is the proof"
        );
    }
}

/// (v) A parent that one payment's bundle proves and another's carries
/// unproven, over a transaction that lost its coin; two beside them share
/// nothing. The store holds every one.
#[tokio::test]
async fn what_is_built_on_a_withheld_payment_is_withheld_with_it() {
    let mut scene = Scene::new().await;
    let lost_to = scene.received(&[1], &[]).await;
    scene.node_word(lost_to, 0).await;
    let below = scene.received(&[1], &[]).await;
    let between = scene.received(&[5], &[below]).await;
    let first = scene.received(&[2], &[]).await;
    let apart = scene.received(&[3], &[]).await;
    for (minute, at) in [(1, below), (2, between), (3, first), (4, apart)] {
        scene.node_word(at, minute).await;
    }
    scene.offers(&[lost_to, first, apart], "built below").await;
    // With the other gone, both are offered: the parent to every action.
    sqlx::query("DELETE FROM broadcast_seen WHERE txid = ?")
        .bind(scene.txid(lost_to))
        .execute(scene.store.writer())
        .await
        .unwrap();
    let answers = scene.answers().await;
    assert_eq!(answers.named, which(&[below, between, first, apart]));
    assert_eq!(answers.plain, which(&[below, first, apart]));
}

/// (vi) The wallet's own action beside a received payment that spends a
/// stranger's coin it spends: the action keeps its change, whichever came
/// first.
#[tokio::test]
async fn the_wallets_own_action_is_offered_ahead_of_a_received_payment() {
    for own_first in [true, false] {
        let mut scene = Scene::new().await;
        let paid = scene.made(&[1], &[]);
        let beside = scene.received(&[2], &[]).await;
        scene.node_word(beside, 5).await;
        if !own_first {
            scene.arrives(paid).await;
            scene.node_word(paid, 1).await;
        }
        let own = scene.starts_own(1, 9_000).await.unwrap();
        let own = scene.signs_own(&own, false).await;
        seen(&scene.store, &own).await;
        if own_first {
            scene.arrives(paid).await;
            scene.node_word(paid, 1).await;
        }
        let now = listed(&scene.w).await;
        println!(
            "own first {own_first}: own {} received {}",
            now.contains(&own),
            now.contains(&scene.txid(paid))
        );
        assert!(now.contains(&own), "the action's change is offered");
        assert!(!now.contains(&scene.txid(paid)), "own first {own_first}");
        let withheld = Some(ReceivedWait::Withheld);
        assert_eq!(scene.waits(paid).await, (withheld, withheld));
    }
}

/// (vii) The first has no node's word and the second has one.
#[tokio::test]
async fn a_nodes_word_stands_ahead_of_none() {
    let mut scene = Scene::new().await;
    let first = scene.received(&[1], &[]).await;
    let second = scene.received(&[1], &[]).await;
    scene.node_word(second, 9).await;
    let _ = first;
    scene.offers(&[second], "a word beside none").await;
}

/// The word that stood first is the first one heard: the same node saying it
/// again, or saying that it is mined, moves nothing.
#[tokio::test]
async fn a_word_heard_again_changes_nothing() {
    let mut scene = Scene::new().await;
    for minute in 0..2 {
        let at = scene.received(&[1], &[]).await;
        scene.node_word(at, minute).await;
    }
    scene.offers(&[0], "heard once").await;
    let frame = MonitorFrame(&scene.store);
    frame.seen(&scene.txid(0), "a node").await;
    scene.offers(&[0], "heard again").await;
    let sql = "UPDATE broadcast_seen SET seen_at = '2026-01-01 05:00:00' WHERE txid = ?";
    sqlx::query(sql)
        .bind(scene.txid(0))
        .execute(scene.store.writer())
        .await
        .unwrap();
    scene.offers(&[0], "heard again, hours later").await;
}

/// A payment kept in a basket of its own is held as one in the balance is, and
/// an action that names its coin is refused by name.
#[tokio::test]
async fn a_withheld_payment_in_a_basket_is_not_listed_and_not_spent_by_name() {
    let mut scene = Scene::new().await;
    for minute in 0..2 {
        let at = scene.made(&[1], &[]);
        scene.arrives_as(at, Some("kept")).await;
        scene.node_word(at, minute).await;
    }
    let args: ListOutputsArgs = serde_json::from_str(r#"{"basket":"kept"}"#).unwrap();
    let kept = scene.w.list_outputs(args, APP).await.unwrap();
    let kept: Vec<String> = (kept.outputs.iter())
        .map(|o| o.outpoint.txid.to_string())
        .collect();
    assert_eq!(kept, [scene.txid(0)]);
    let why = "is not spendable: its transaction, or one it is built on, spends an input";
    let said = scene.naming(&[1], 1_000).await.unwrap_err();
    println!("named: {said}");
    let coin = format!("output {}.0 {why}", scene.txid(1));
    assert!(said.contains(&coin), "{said}");
    assert_eq!(scene.naming(&[0], 1_000).await, Ok(which(&[0])));
}

/// A coinbase spends no coin: each names the same output of no transaction,
/// and two of them stand beside each other.
#[tokio::test]
async fn two_coinbases_spend_no_coin_in_common() {
    // Before the depth the store asks of a proof, and past it.
    for deep in [false, true] {
        let mut scene = Scene::new().await;
        if !deep {
            MonitorStorage::set_max_acceptable_proof_height(&scene.store, HEIGHT)
                .await
                .unwrap();
        }
        for at in 0..2usize {
            scene.made(&[], &[]);
            let mut first =
                TransactionInput::new(bsv_rs::Txid::from_hex(&"00".repeat(32)).unwrap(), u32::MAX);
            let script = bsv_rs::script::UnlockingScript::from_hex(&format!("0{}aabb", 2));
            first.unlocking_script = Some(script.unwrap());
            let outputs = scene.paid[at].outputs().to_vec();
            let tx = Transaction::with_params(1, vec![first], outputs, 0);
            let txid = tx.txid();
            scene.paid[at] = tx;
            let mut beef = Beef::new();
            let height = HEIGHT + 1 + u32::try_from(at).unwrap();
            let bump = beef.merge_bump(MerklePath::from_coinbase_txid(txid, height));
            beef.merge_raw_tx(scene.paid[at].to_binary(), Some(bump))
                .unwrap();
            let sender = scene.root.public_key().to_hex();
            let args = InternalizeActionArgs {
                tx: beef.to_binary_atomic(txid).unwrap(),
                outputs: vec![payment(0, PREFIX, &suffix(at), &sender)],
                description: "a coinbase".into(),
                labels: None,
                seek_permission: None,
            };
            let answer = scene.w.internalize_action(args, APP).await;
            assert!(answer.is_ok(), "{answer:?}");
        }
        let counted = scene.answers().await.balance;
        println!(
            "coinbases deep {deep}: {counted:?} {:?} {:?}",
            scene.waits(0).await,
            scene.waits(1).await
        );
        assert_eq!(counted, which(&[0, 1]), "deep {deep}");
    }
}

/// A call that names the coin of the offered one of two: the other is held
/// back, so the wallet adds coins of others alone, and where those do not
/// cover the call is short, not refused for the pair.
#[tokio::test]
async fn beside_a_named_coin_its_rival_is_never_added() {
    for order in orders(2) {
        let mut scene = Scene::new().await;
        for at in 0..2 {
            scene.made(&[1], &[]);
            let basket = (at == order[0]).then_some("kept");
            scene.arrives_as(at, basket).await;
        }
        for (minute, at) in order.iter().enumerate() {
            scene.node_word(*at, minute).await;
        }
        let short = scene.naming(&order[..1], 8_000).await;
        println!("alone: {short:?}");
        let said = short.unwrap_err();
        assert!(said.to_lowercase().contains("insufficient"), "{said}");
        let apart = scene.received(&[2], &[]).await;
        scene.node_word(apart, 9).await;
        let over = scene.naming(&order[..1], 8_000).await;
        println!("beside one that shares nothing: {over:?}");
        assert_eq!(over, Ok(which(&[order[0], apart])));
    }
}

/// `inputs` that name the coins of two payments, each built on one of two
/// unproven payments of one coin, all of them in the store: refused, naming the
/// coin of the one that waits, in either order; the other's is given.
#[tokio::test]
async fn of_two_named_children_of_two_spenders_the_later_ones_is_refused_by_name() {
    let mut scene = Scene::new().await;
    for minute in 0..2 {
        let parent = scene.received(&[1], &[]).await;
        scene.node_word(parent, minute).await;
    }
    for (parent, child) in [(0, 2), (1, 3)] {
        assert_eq!(scene.made(&[5 + child], &[parent]), child as usize);
        scene.arrives_as(child as usize, Some("kept")).await;
        scene.node_word(child as usize, 5).await;
    }
    let why = "is not spendable: its transaction, or one it is built on, spends an input";
    for named in [&[2, 3][..], &[3, 2], &[3]] {
        let said = scene.naming(named, 1_000).await.unwrap_err();
        println!("{named:?}: {said}");
        let coin = format!("output {}.0 {why}", scene.txid(3));
        assert!(said.contains(&coin), "{said}");
    }
    assert_eq!(scene.naming(&[2], 1_000).await, Ok(which(&[2])));
}

/// A call that names one coin while two others the wallet holds spend one: it
/// is answered over the named one and the offered one of the two.
#[tokio::test]
async fn a_named_coin_beside_two_that_share_another_is_spent_with_the_offered_one() {
    let mut scene = Scene::new().await;
    for minute in [1, 0] {
        let at = scene.received(&[1], &[]).await;
        scene.node_word(at, minute).await;
    }
    let named = scene.made(&[2], &[]);
    scene.arrives_as(named, Some("kept")).await;
    scene.node_word(named, 2).await;
    assert_eq!(scene.naming(&[named], 1_000).await, Ok(which(&[named])));
    assert_eq!(scene.naming(&[named], 8_000).await, Ok(which(&[1, named])));
    let said = scene.naming(&[named], 12_000).await.unwrap_err();
    assert!(said.to_lowercase().contains("insufficient"), "{said}");
}
