//! A COIN AN ACTION NAMES IS ASKED ABOUT BY ITS MAKER (#1128), whether the
//! store holds a row of the coin, of the maker, or of neither: a coin of a
//! payment that waits beside another spender of its coin, or that ended, or of
//! one built on such a payment, is refused by name and nothing is written.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/spenders.rs"]
mod spenders;
#[path = "common/standing.rs"]
mod standing;

use bsv_rs::transaction::{Beef, MerklePath};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::WalletStorageWriter;
use common::{anyone_lock, anyone_unlock};
use spenders::*;
use standing::*;

/// The calls that name a coin: never sent, made and not signed, sent.
const CALLS: [(&str, bool, bool); 3] = [
    ("noSend", true, true),
    ("not signed", false, false),
    ("by default", false, true),
];

/// Every row of the store that a call writes.
async fn written(scene: &Scene) -> (i64, i64, i64, i64) {
    sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM transactions), (SELECT COUNT(*) FROM outputs), \
           (SELECT COUNT(*) FROM outputs WHERE spent_by IS NOT NULL), \
           (SELECT COUNT(*) FROM monitor_events)",
    )
    .fetch_one(scene.store.pool())
    .await
    .unwrap()
}

/// What `createAction` answers of the coin `vout` of `txid`, whose maker
/// `beef` brings, in each of [`CALLS`].
async fn naming(scene: &Scene, txid: &str, vout: u32, beef: Option<&Beef>) -> Vec<String> {
    let mut said = Vec::new();
    for (call, no_send, sign) in CALLS {
        let mut args = payment_of(300, no_send, sign);
        args.input_beef = beef.map(|beef| beef.clone().to_binary().unwrap());
        let options = args.options.as_mut().unwrap();
        options.trust_self = Some(TrustSelf::Known);
        args.inputs = Some(vec![CreateActionInput {
            outpoint: Outpoint::new(txid.parse().unwrap(), vout),
            input_description: "a coin named".into(),
            unlocking_script: Some(anyone_unlock().to_binary()),
            unlocking_script_length: None,
            sequence_number: None,
        }]);
        let before = written(scene).await;
        let made = scene.w.create_action(args, APP).await;
        let answer = match made {
            Ok(made) => {
                let reference = match (made.signable_transaction, made.txid) {
                    (Some(action), _) => bsv_rs::primitives::to_base64(&action.reference),
                    (None, txid) => txid.unwrap().to_string(),
                };
                // Or the next call would find the coin spent.
                try_abort(&scene.w, &reference).await.unwrap();
                "given".to_string()
            }
            Err(why) => {
                assert_eq!(written(scene).await, before, "{call}: {why}");
                why.to_string()
            }
        };
        println!("  {call}: {answer}");
        said.push(answer);
    }
    said
}

fn all_say(said: &[String], word: &str) {
    assert!(
        said.iter().all(|said| said.contains(word)),
        "{word}: {said:#?}"
    );
}

const WAITS: &str = "spends an input that another transaction of the wallet spends";
const ENDED: &str = "is failed in this wallet";

/// Two received payments of the coin 1, the payment 0 offered.
async fn a_pair() -> Scene {
    let mut scene = Scene::new().await;
    for minute in 0..2 {
        let at = scene.received(&[1], &[]).await;
        scene.node_word(at, minute).await;
    }
    scene
}

/// `scene`'s payment `on` by its txid alone, and one the store does not hold
/// that is built on it: its bundle and its txid.
fn known_by_its_txid(scene: &mut Scene, on: usize) -> (Beef, String) {
    let child = scene.made(&[], &[on]);
    let mut beef = scene.coins_proven();
    beef.merge_txid_only(scene.paid[on].txid());
    let child = &scene.paid[child];
    beef.merge_raw_tx(child.to_binary(), None).unwrap();
    (beef, child.id())
}

/// An output of the payment that waits which was never the wallet's, and the
/// coin of one built on it that the store knows nothing of.
#[tokio::test]
async fn a_coin_of_a_payment_that_waits_is_refused_with_no_row_of_it() {
    let mut scene = a_pair().await;
    for (at, waits) in [(1, true), (0, false)] {
        println!("an output with no row of the payment {at}");
        let beef = scene.bundle(at);
        let said = naming(&scene, &scene.txid(at), 1, Some(&beef)).await;
        println!("a coin of one built on it, which the call brings");
        let (beef, child) = known_by_its_txid(&mut scene, at);
        let below = naming(&scene, &child, 1, Some(&beef)).await;
        if waits {
            all_say(&said, WAITS);
            all_say(&below, WAITS);
        } else {
            assert!(!said.concat().contains(WAITS), "{said:?}");
            assert!(!below.concat().contains(WAITS), "{below:?}");
        }
    }
}

/// An output with no row of a payment that ended, and the coin of one built on
/// it that the store knows nothing of.
#[tokio::test]
async fn a_coin_of_a_payment_that_ended_is_refused_with_no_row_of_it() {
    let mut scene = Scene::new().await;
    let ended = scene.received(&[1], &[]).await;
    scene.ends(ended).await;
    println!("(i) an output with no row of a payment that ended");
    let beef = scene.bundle(ended);
    let said = naming(&scene, &scene.txid(ended), 1, Some(&beef)).await;
    println!("a coin of one built on it, which the call brings");
    let (beef, child) = known_by_its_txid(&mut scene, ended);
    let below = naming(&scene, &child, 1, Some(&beef)).await;
    println!("the same output, the payment proven in the call's bundle");
    let payment = &scene.paid[ended];
    let mut beef = Beef::new();
    let path = MerklePath::from_coinbase_txid(payment.txid(), HEIGHT + 90);
    let bump = beef.merge_bump(path);
    beef.merge_raw_tx(payment.to_binary(), Some(bump)).unwrap();
    // The store offers what else spends its coin until it checks a proof.
    let proven = naming(&scene, &scene.txid(ended), 1, Some(&beef)).await;
    all_say(&said, ENDED);
    all_say(&below, ENDED);
    all_say(&proven, ENDED);
}

/// An action of the wallet's, a node having it, over a payment that ended: its
/// output that was never the wallet's, and the one it keeps in a basket.
#[tokio::test]
async fn a_coin_of_what_stands_on_an_ended_payment_is_refused_with_a_row_or_without() {
    let mut scene = Scene::new().await;
    let parent = scene.received(&[1], &[]).await;
    scene.node_word(parent, 0).await;
    let mut args = payment_of(1_000, false, true);
    let outputs = args.outputs.as_mut().unwrap();
    outputs[0].locking_script = anyone_lock().to_binary();
    outputs.push(outputs[0].clone());
    outputs[1].basket = Some("kept".into());
    args.options.as_mut().unwrap().randomize_outputs = Some(false);
    let action = scene.w.create_action(args, APP).await.unwrap();
    let raw = action.tx.unwrap();
    let action = action.txid.unwrap().to_string();
    seen(&scene.store, &action).await;
    let mut beef = scene.bundle(parent);
    beef.merge_raw_tx(raw, None).unwrap();
    // As an earlier version ended it; the opening records what stands on it.
    for ended in [
        "UPDATE transactions SET status = 'failed' WHERE txid = ?",
        "UPDATE proven_tx_reqs SET status = 'invalid' WHERE txid = ?",
    ] {
        scene.sql(ended, &scene.txid(parent)).await;
    }
    scene.store.make_available().await.unwrap();
    assert_eq!(scene.records().await, 1);
    println!("(ii) an output with no row of an action on a payment that ended");
    let outside = naming(&scene, &action, 0, Some(&beef)).await;
    let row = "SELECT COUNT(*) FROM outputs o JOIN transactions t USING (transaction_id) \
               WHERE t.txid = ? AND o.vout = 0";
    let row: i64 = sqlx::query_scalar(row)
        .bind(&action)
        .fetch_one(scene.store.pool())
        .await
        .unwrap();
    println!("rows of it: {row}");
    println!("(ii) an output with no row of a payment received on it");
    let mut scene_b = Scene::new().await;
    let parent = scene_b.received(&[1], &[]).await;
    scene_b.ends(parent).await;
    let child = scene_b.received(&[], &[parent]).await;
    scene_b.node_word(child, 0).await;
    let beef = scene_b.bundle(child);
    let on_it = naming(&scene_b, &scene_b.txid(child), 1, Some(&beef)).await;
    println!("(iii) its output in a basket");
    let basket = naming(&scene, &action, 1, None).await;
    all_say(&outside, WAITS);
    all_say(&on_it, WAITS);
    all_say(&basket, WAITS);
}
