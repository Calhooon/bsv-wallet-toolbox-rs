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
use bsv_wallet_toolbox_rs::{MonitorStorage, WalletStorageWriter};
use common::{anyone_lock, anyone_unlock};
use spenders::*;
use standing::*;

/// The calls that name a coin: never sent, made and not signed, sent later,
/// and sent at once, as a call that says nothing of it is. Each by `noSend`,
/// `signAndProcess` and `acceptDelayedBroadcast`.
const CALLS: [(&str, bool, bool, Option<bool>); 4] = [
    ("noSend", true, true, None),
    ("not signed", false, false, None),
    ("delayed", false, true, Some(true)),
    ("by default", false, true, None),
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
    naming_to_pay(scene, txid, vout, beef, 300).await
}

/// [`naming`] by an action that pays `satoshis`: above what the coin holds,
/// the wallet's change pays the rest.
async fn naming_to_pay(
    scene: &Scene,
    txid: &str,
    vout: u32,
    beef: Option<&Beef>,
    satoshis: u64,
) -> Vec<String> {
    let mut said = Vec::new();
    for (more, (call, no_send, sign, delayed)) in (0..).zip(CALLS) {
        // No two of them are one transaction.
        let mut args = payment_of(satoshis + more, no_send, sign);
        args.input_beef = beef.map(|beef| beef.clone().to_binary().unwrap());
        let options = args.options.as_mut().unwrap();
        options.accept_delayed_broadcast = delayed;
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
                if call == "by default" {
                    scene.nobody_has(&reference).await;
                }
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

fn all_given(said: &[String]) {
    assert!(said.iter().all(|said| said == "given"), "{said:#?}");
}

/// Given to each call that posts nothing itself. One that posts at once is
/// refused at the start of its post, by the rule of every post: its bundle
/// carries whole a payment that reads `failed` here.
fn all_given_but_the_post(said: &[String]) {
    let (post, given) = said.split_last().unwrap();
    all_given(given);
    assert!(post.contains(ENDED), "{post}");
}

/// The proof of the payment `at` is checked, and not as deep as the store asks:
/// kept for later.
async fn proof_kept_for_later(scene: &Scene, at: usize) {
    let gate = MonitorStorage::set_max_acceptable_proof_height(&scene.store, HEIGHT);
    gate.await.unwrap();
    let (height, block) = (HEIGHT + 70, "cc".repeat(32));
    let path = MerklePath::from_coinbase_txid(scene.paid[at].txid(), height);
    let path = path.to_binary().unwrap();
    let txid = scene.txid(at);
    let kept = scene
        .store
        .ingest_merkle_proof(&txid, &path, height, &block, None);
    let kept = format!("{:?}", kept.await.unwrap());
    assert!(kept.starts_with("DeferredAbove"), "{kept}");
}

/// The store holds a checked proof of the payment `at`, and no row of it.
async fn proven_with_no_row(scene: &Scene, at: usize) {
    let height = HEIGHT + 80;
    let path = MerklePath::from_coinbase_txid(scene.paid[at].txid(), height);
    let txid = scene.txid(at);
    // A block of one transaction: its root is the transaction's own hash.
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?1, ?2, 0, ?3, ?1, ?4, ?5)",
    )
    .bind(&txid)
    .bind(height)
    .bind("cc".repeat(32))
    .bind(path.to_binary().unwrap())
    .bind(scene.paid[at].to_binary())
    .execute(scene.store.writer())
    .await
    .unwrap();
    sqlx::query("INSERT INTO proof_root_checks (txid, height, merkle_root) VALUES (?1, ?2, ?1)")
        .bind(&txid)
        .bind(height)
        .execute(scene.store.writer())
        .await
        .unwrap();
    assert!(!scene.holds(at).await);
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

/// A payment that waits beside another of its coin and is built on one that
/// ended: left out of every pick, and named, one refusal, that of a coin that
/// waits. It stays while either reason stands.
#[tokio::test]
async fn a_coin_that_waits_and_stands_on_an_ended_payment_has_one_refusal() {
    let mut scene = Scene::new().await;
    let ended = scene.received(&[2], &[]).await;
    scene.ends(ended).await;
    let ahead = scene.received(&[1], &[]).await;
    scene.node_word(ahead, 0).await;
    let both = scene.received(&[1], &[ended]).await;
    scene.node_word(both, 1).await;
    for only_on_the_ended in [false, true] {
        if only_on_the_ended {
            scene.ends(ahead).await;
        }
        let offered: &[usize] = if only_on_the_ended { &[] } else { &[ahead] };
        assert_eq!(scene.taken(true).await, which(offered));
        let (txid, beef) = (scene.txid(both), scene.bundle(both));
        let said = naming(&scene, &txid, 1, Some(&beef)).await;
        all_say(&said, WAITS);
        assert!(!said.concat().contains(ENDED), "{said:#?}");
        // Its own coin, which an action must spend.
        let coin = "SELECT output_id FROM outputs o JOIN transactions t USING (transaction_id) \
                    WHERE t.txid = ? AND o.vout = 0";
        let coin = sqlx::query_scalar(coin).bind(&txid);
        let coin: i64 = coin.fetch_one(scene.store.pool()).await.unwrap();
        for (_, no_send, sign, _) in CALLS {
            let args = payment_of(300, no_send, sign);
            let made = scene
                .w
                .create_action_offering(args, APP, &[coin], &[coin])
                .await;
            let refused = made.unwrap_err().to_string();
            println!("  must spend: {refused}");
            assert!(
                refused.contains(WAITS) && !refused.contains(ENDED),
                "{refused}"
            );
        }
    }
}

/// A payment that ended beside another of its coin, and whose proof the store
/// checked since, one it keeps until it is as deep as it asks: its output is
/// given from the check on, with no wait for the depth.
#[tokio::test]
async fn a_coin_of_an_ended_payment_is_given_once_a_proof_of_it_is_checked() {
    let mut scene = Scene::new().await;
    let ended = scene.received(&[1], &[]).await;
    scene.received(&[1], &[]).await;
    scene.ends(ended).await;
    let (txid, beef) = (scene.txid(ended), scene.bundle(ended));
    println!("ended, no proof of it checked");
    let before = naming(&scene, &txid, 1, Some(&beef)).await;
    proof_kept_for_later(&scene, ended).await;
    assert_eq!(word(&scene.store, &txid).await, "failed");
    println!("ended, its proof checked and kept for later");
    let checked = naming(&scene, &txid, 1, Some(&beef)).await;
    println!("a coin of one built on it, which the call brings");
    let child = scene.made(&[], &[ended]);
    let (child, beef) = (scene.txid(child), scene.bundle(child));
    let below = naming(&scene, &child, 1, Some(&beef)).await;
    all_say(&before, ENDED);
    all_given_but_the_post(&checked);
    all_given_but_the_post(&below);
}

/// A transaction the store holds a checked proof of and no row, brought by a
/// bundle that knows nothing of the proof and carries what it was built on: it
/// needs nothing of that one, which ended here, or waits.
#[tokio::test]
async fn a_coin_whose_maker_is_proven_here_is_given_whatever_it_was_built_on() {
    for ended in [true, false] {
        let mut scene = a_pair().await;
        if ended {
            scene.ends(1).await;
        }
        let maker = scene.made(&[], &[1]);
        let (txid, beef) = (scene.txid(maker), scene.bundle(maker));
        println!("no proof of it, what it is built on ended: {ended}");
        let before = naming(&scene, &txid, 1, Some(&beef)).await;
        proven_with_no_row(&scene, maker).await;
        println!("a checked proof of it");
        let proven = naming(&scene, &txid, 1, Some(&beef)).await;
        all_say(&before, if ended { ENDED } else { WAITS });
        // The bundle is cut at the proof, so its post carries nothing that ended.
        all_given(&proven);
    }
}

/// The answer of a coin of a transaction whose own input, or that of one it is
/// built on, a mined one spends.
const MINED: &str = "which is mined";

/// A transaction the store holds nothing of, by the coins it spends and what it
/// is built on, brought by the call alone; then the coin of one built on it, so
/// that two of the bundle are unknown here.
async fn naming_a_newcomer(scene: &mut Scene, coins: &[u32]) -> [Vec<String>; 2] {
    let new = scene.made(coins, &[]);
    let on_it = scene.made(&[], &[new]);
    let mut said = Vec::new();
    for (at, holds) in [(new, 9_000), (on_it, 3_000)] {
        println!(" a coin of {}", if at == new { "it" } else { "one on it" });
        let (txid, beef) = (scene.txid(at), scene.bundle(at));
        // More than the coin holds: the wallet's change pays the rest.
        said.push(naming_to_pay(scene, &txid, 1, Some(&beef), holds + 1_000).await);
        assert!(!scene.holds(at).await);
    }
    [said.remove(0), said.remove(0)]
}

/// A payment that spends `coins`, with a node's word, whose coin the wallet
/// keeps in a basket: no action is paid for with it, so no bundle shows what it
/// spends.
async fn received_apart(scene: &mut Scene, coins: &[u32]) -> usize {
    let at = scene.made(coins, &[]);
    scene.arrives_as(at, Some("kept")).await;
    scene.node_word(at, 0).await;
    at
}

/// A transaction the call brings that spends a coin a mined one of the store
/// spends is never mined: no action is built over it, and the answer names the
/// coin and who spends it.
#[tokio::test]
async fn a_coin_of_one_that_a_mined_one_has_beaten_is_refused_by_name() {
    for (deep, with_row) in [(true, true), (false, true), (true, false)] {
        println!("the proof stored {deep}, a row of the mined one {with_row}");
        let mut scene = Scene::new().await;
        // What pays for the actions.
        let funds = scene.received(&[9], &[]).await;
        scene.node_word(funds, 0).await;
        let mined = if with_row {
            let mined = received_apart(&mut scene, &[1]).await;
            if deep {
                mined_at(&scene.store, &scene.txid(mined), HEIGHT + 70).await;
            } else {
                // The store checks one it keeps for later where that decides
                // something: beside a payment received of the same coin.
                received_apart(&mut scene, &[1]).await;
                proof_kept_for_later(&scene, mined).await;
            }
            mined
        } else {
            let mined = scene.made(&[1], &[]);
            proven_with_no_row(&scene, mined).await;
            // As every door that stores a transaction's bytes writes.
            sqlx::query("INSERT INTO tx_inputs VALUES (?, 1, ?, 0)")
                .bind(scene.maker.id())
                .bind(scene.txid(mined))
                .execute(scene.store.writer())
                .await
                .unwrap();
            mined
        };
        for said in naming_a_newcomer(&mut scene, &[1, 2]).await {
            all_say(&said, MINED);
            all_say(&said, &format!("{}.1", scene.maker.id()));
            all_say(&said, &scene.txid(mined));
        }
    }
}

/// One the call brings that spends a coin which a payment on offer spends, a
/// received one or an action of the wallet's own, signed or not, waits as a
/// payment received beside it would.
#[tokio::test]
async fn a_coin_of_one_beside_a_payment_on_offer_is_refused_as_one_that_waits() {
    for by in ["received", "own, not signed", "own, signed"] {
        println!("the coin is spent by one {by}");
        let mut scene = Scene::new().await;
        let funds = scene.received(&[9], &[]).await;
        scene.node_word(funds, 0).await;
        if by == "received" {
            received_apart(&mut scene, &[1]).await;
        } else {
            let own = scene.starts_own(1, 9_000).await.unwrap();
            if by == "own, signed" {
                let own = scene.signs_own(&own, false).await;
                seen(&scene.store, &own).await;
            }
        }
        for said in naming_a_newcomer(&mut scene, &[1, 2]).await {
            all_say(&said, WAITS);
        }
    }
}

/// One the call brings that shares no coin with anything the store holds is
/// given; so is one beside a payment that waits itself, which holds no coin
/// from another, and beside one that ended.
#[tokio::test]
async fn a_coin_of_one_that_nothing_offered_stands_beside_is_given() {
    let mut scene = Scene::new().await;
    let funds = scene.received(&[9], &[]).await;
    scene.node_word(funds, 0).await;
    println!("it shares no coin");
    for said in naming_a_newcomer(&mut scene, &[5]).await {
        all_given(&said);
    }
    let offered = scene.received(&[1], &[]).await;
    scene.node_word(offered, 0).await;
    let waits = scene.received(&[1, 2], &[]).await;
    scene.node_word(waits, 1).await;
    println!("the payment beside it waits");
    for said in naming_a_newcomer(&mut scene, &[2]).await {
        all_given(&said);
    }
    let ended = scene.received(&[3], &[]).await;
    scene.ends(ended).await;
    println!("the payment beside it ended");
    for said in naming_a_newcomer(&mut scene, &[3]).await {
        all_given(&said);
    }
}
