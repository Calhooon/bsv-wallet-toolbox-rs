//! THE PAYMENT OFFERED OF SEVERAL THAT SPEND ONE COIN STAYS THE ONE OFFERED
//! (#1090) once a standing action of the wallet is built on it: whatever is
//! started, brought back, heard, synced or taken back later, so that no action
//! is built over two spenders of one coin. And what the receive door answers of
//! the other: held, by the name of the one offered in its place, and taken once
//! that one ends or its own proof arrives.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/spenders.rs"]
mod spenders;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_rs::transaction::{Beef, MerklePath, MockChainTracker, Transaction, TransactionInput};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::storage::{ReviewActionResultStatus, StorageProcessActionArgs};
use bsv_wallet_toolbox_rs::{
    GetStatusForTxidsResult, MonitorStorage, ReceivedAnswer, ReceivedState, ReceivedWait,
    TxStatusDetail, WalletStorageProvider, WalletStorageReader, WalletStorageWriter,
};
use common::{anyone_unlock, payment};
use spenders::*;
use standing::*;

/// Two received payments of the coin 1, the first by a word of the minute 0
/// and offered; an action of the wallet's spends it.
async fn spent() -> (Scene, String) {
    let mut scene = Scene::new().await;
    for minute in 0..2 {
        let at = scene.received(&[1], &[]).await;
        scene.node_word(at, minute).await;
    }
    let action = scene.spends_what_is_offered(1_000).await;
    kept(&scene, &action, "spent").await;
    (scene, action)
}

/// The action built on the payment 0 has its change counted, and the payment
/// 1 waits: no action is built on it.
async fn kept(scene: &Scene, action: &str, when: &str) {
    let counted = scene.counted().await;
    let waits = scene.waits(1).await;
    println!(
        "{when}: the action's change {}, the other payment {}, which waits {waits:?}",
        counted.contains(action),
        counted.contains(&scene.txid(1)),
    );
    assert!(!counted.contains(&scene.txid(1)), "{when}");
    assert!(counted.contains(action), "{when}");
    let withheld = Some(ReceivedWait::Withheld);
    assert_eq!(waits, (withheld, withheld), "{when}");
    let taken = scene.taken(true).await;
    assert!(!taken.contains(&1), "{when}: {taken:?}");
}

/// The example of a reader: a payment keeps no coin from a later one once
/// what it is built on is withheld.
#[tokio::test]
async fn a_withheld_payment_gives_back_the_coins_it_took() {
    let mut scene = Scene::new().await;
    let r = scene.received(&[1], &[]).await;
    let p = scene.received(&[2], &[r]).await;
    let s = scene.received(&[1], &[]).await;
    let q = scene.received(&[2], &[]).await;
    for (at, minute) in [(p, 1), (s, 2), (r, 3), (q, 4)] {
        scene.node_word(at, minute).await;
    }
    scene.offers(&[s, q], "R, P on R, S, Q").await;
}

/// (a) An action of the wallet's own started on the coin that a received
/// payment, spent already, spends: it is built, and waits; one that needs a
/// coin of that payment's line beside it is refused.
#[tokio::test]
async fn an_own_action_started_later_waits_beside_a_payment_already_spent() {
    let (scene, action) = spent().await;
    let refused = scene.starts_own(1, 100_500).await;
    println!("an own action that needs the other line's coin: {refused:?}");
    let refused = refused.unwrap_err();
    let why = "the parent has no unspent output at vout 1";
    assert!(
        refused.contains(&scene.txid(0)) && refused.contains(why),
        "{refused}"
    );
    let own = scene.starts_own(1, 9_000).await;
    println!("an own action the coin pays for alone: {own:?}");
    let own = own.unwrap();
    kept(&scene, &action, "an own action started").await;
    let own = scene.signs_own(&own, false).await;
    seen(&scene.store, &own).await;
    kept(&scene, &action, "an own action signed and heard").await;
    assert!(!scene.counted().await.contains(&own), "it waits");
    // Once the one ahead of it ends, with what is built on it, it is offered.
    scene.nobody_has(&action).await;
    scene.ends(0).await;
    assert_eq!(word(&scene.store, &action).await, "failed");
    assert!(scene.counted().await.contains(&own), "it waits no more");
}

/// (b) An action of the wallet's own that ended and that a node is then heard
/// to have: it comes back behind the payment spent meanwhile.
#[tokio::test]
async fn an_own_action_that_comes_back_waits_beside_a_payment_spent_meanwhile() {
    let mut scene = Scene::new().await;
    let reference = scene.starts_own(1, 9_000).await.unwrap();
    let own = scene.signs_own(&reference, true).await;
    abort(&scene.w, &reference).await;
    // The payment 0 is offered in its place; the payment 1 waits.
    for minute in 0..2 {
        let at = scene.received(&[1], &[]).await;
        scene.node_word(at, minute).await;
    }
    let action = scene.spends_what_is_offered(1_000).await;
    seen(&scene.store, &own).await;
    assert_eq!(word(&scene.store, &own).await, "unproven", "it came back");
    kept(&scene, &action, "an own action came back").await;
    assert!(!scene.counted().await.contains(&own));
}

/// The payment `at`, which ended, is one a node has after all: the unfail task
/// brings it back.
async fn comes_back(scene: &mut Scene, at: usize) {
    let known = TxStatusDetail::new(scene.txid(at), "known", None);
    let known = GetStatusForTxidsResult {
        heard: Vec::new(),
        name: "status".into(),
        status: "success".into(),
        error: None,
        results: vec![known],
    };
    let services = MockWalletServices::builder()
        .get_status_for_txids_response(MockResponse::Success(known))
        .is_utxo_response(MockResponse::Success(false))
        .build();
    scene.store.set_services(Arc::new(services));
    scene
        .sql(
            "UPDATE proven_tx_reqs SET status = 'unfail' WHERE txid = ?",
            &scene.txid(at),
        )
        .await;
    MonitorStorage::un_fail(&scene.store).await.unwrap();
    assert_eq!(word(&scene.store, &scene.txid(at)).await, "unproven");
}

/// (b) The same of a received payment that had the first word: it ended, the
/// other is spent meanwhile, and the unfail task brings it back.
#[tokio::test]
async fn a_received_payment_that_comes_back_waits_beside_one_spent_meanwhile() {
    let mut scene = Scene::new().await;
    for minute in [5, 1] {
        let at = scene.received(&[1], &[]).await;
        scene.node_word(at, minute).await;
    }
    // Heard again: the time of its first word is kept beside the row.
    scene.word_by(1, "a node", 9).await;
    assert_eq!(scene.times_kept().await, [scene.txid(1)]);
    scene.ends(1).await;
    assert_eq!(scene.times_kept().await, [""; 0], "it ended");
    let action = scene.spends_what_is_offered(1_000).await;
    comes_back(&mut scene, 1).await;
    kept(&scene, &action, "the first came back").await;
}

/// (c) The one row that said a node has the payment offered is written over by
/// a word that is none.
#[tokio::test]
async fn a_word_written_over_the_first_one_moves_nothing() {
    for later in ["unknown", "rejected"] {
        let (scene, action) = spent().await;
        let txid = scene.txid(0);
        let over = scene.store.record_broadcast_seen(&txid, "a node", later);
        over.await.unwrap();
        kept(&scene, &action, later).await;
        assert_eq!(scene.times_kept().await, [txid]);
    }
}

/// (d) A sync brings the pair and what is built on one of them, with no word
/// of a node; the other one is heard of first in the new store.
#[tokio::test]
async fn in_a_store_a_sync_filled_a_word_of_the_other_moves_nothing() {
    let (mut scene, action) = spent().await;
    let from = scene.store.clone();
    let (store, w) = open(&scene.root, "2").await;
    sync(&from, &store, &scene.root.public_key().to_hex()).await;
    (scene.store, scene.w) = (store, w);
    kept(&scene, &action, "synced").await;
    scene.node_word(1, 3).await;
    kept(&scene, &action, "the other heard first").await;
}

/// (e) The one offered is mined and its proof taken back, by a reorganisation:
/// the word that a block held it is no newer than its first one.
#[tokio::test]
async fn a_proof_taken_back_moves_nothing() {
    // Spent, and with nothing built on it; the node that was heard first is the
    // one that says it is mined.
    let (scene, action) = spent().await;
    let txid = scene.txid(0);
    let heard = scene.store.record_broadcast_seen(&txid, "a node", "mined");
    heard.await.unwrap();
    mined_at(&scene.store, &txid, HEIGHT + 70).await;
    let demoted = MonitorStorage::demote_stale_proof(&scene.store, &txid).await;
    assert!(demoted.unwrap());
    kept(&scene, &action, "taken back").await;

    let mut scene = Scene::new().await;
    for _ in 0..2 {
        scene.received(&[1], &[]).await;
    }
    // The first word of it, and the only one, is that a block holds it.
    let txid = scene.txid(0);
    let heard = scene.store.record_broadcast_seen(&txid, "a node", "mined");
    heard.await.unwrap();
    let at = "UPDATE broadcast_seen SET seen_at = '2026-01-01 00:00:00' WHERE txid = ?";
    scene.sql(at, &txid).await;
    scene.node_word(1, 1).await;
    mined_at(&scene.store, &txid, HEIGHT + 70).await;
    let demoted = MonitorStorage::demote_stale_proof(&scene.store, &txid).await;
    assert!(demoted.unwrap());
    // A payment whose proof was taken back is offered under the rule.
    assert_eq!(scene.answers().await.balance, which(&[0]));
    let withheld = Some(ReceivedWait::Withheld);
    assert_eq!(scene.waits(1).await, (withheld, withheld));

    // The other one arrives only after the proof was taken back.
    let mut scene = Scene::new().await;
    scene.received(&[1], &[]).await;
    let txid = scene.txid(0);
    scene.node_word(0, 0).await;
    mined_at(&scene.store, &txid, HEIGHT + 70).await;
    let demoted = MonitorStorage::demote_stale_proof(&scene.store, &txid).await;
    assert!(demoted.unwrap());
    let word = scene
        .store
        .record_broadcast_seen(&txid, "a node", "unknown");
    word.await.unwrap();
    scene.received(&[1], &[]).await;
    scene.node_word(1, 1).await;
    assert_eq!(scene.answers().await.balance, which(&[0]));
}

/// A call that names a coin of the payment that waits is refused, and moves
/// nothing: the one offered, and spent, is offered still. The place it kept
/// goes with the end of the other.
#[tokio::test]
async fn a_coin_named_of_the_payment_that_waits_moves_nothing() {
    let mut scene = Scene::new().await;
    for minute in 0..2 {
        let at = scene.made(&[1], &[]);
        scene.arrives_as(at, (at == 1).then_some("kept")).await;
        scene.node_word(at, minute).await;
    }
    let action = scene.spends_what_is_offered(1_000).await;
    let said = scene.naming(&[1], 100).await.unwrap_err();
    assert!(said.contains(&scene.txid(1)), "{said}");
    assert!(said.contains("is not spendable"), "{said}");
    kept(&scene, &action, "a coin of the other named").await;
    let places = "SELECT COUNT(*) FROM monitor_state WHERE key LIKE 'kept_place:%'";
    let places = || sqlx::query_scalar::<_, i64>(places).fetch_one(scene.store.pool());
    assert_eq!(places().await.unwrap(), 1);
    scene.ends(1).await;
    assert_eq!(places().await.unwrap(), 0);
    assert!(scene.counted().await.contains(&action));
}

/// The time kept of a first word goes in the write in which its payment is
/// mined or ends, or the last other one that spends its coin ends; and a purge
/// takes one an older build left. The records of the pair go with it.
#[tokio::test]
async fn the_time_kept_of_a_first_word_goes_when_its_pair_is_decided() {
    for over in ["mined", "ended", "the other ended", "the other mined"] {
        let mut scene = Scene::new().await;
        for minute in 0..2 {
            let at = scene.received(&[1], &[]).await;
            scene.node_word(at, minute).await;
        }
        scene.word_by(0, "a node", 9).await;
        assert_eq!(scene.times_kept().await, [scene.txid(0)], "{over}");
        assert_eq!(scene.records().await, 2, "{over}");
        let kept = usize::from(over == "the other mined");
        match over {
            "mined" => mined_at(&scene.store, &scene.txid(0), HEIGHT + 70).await,
            "ended" => scene.ends(0).await,
            "the other ended" => scene.ends(1).await,
            _ => mined_at(&scene.store, &scene.txid(1), HEIGHT + 70).await,
        }
        println!(
            "{over}: {:?} kept, {} records",
            scene.times_kept().await,
            scene.records().await
        );
        // One that stands beside a mined one waits for its end.
        assert_eq!(scene.times_kept().await.len(), kept, "{over}");
        let decided = over.ends_with("ended");
        assert_eq!(scene.records().await, if decided { 0 } else { 2 }, "{over}");
    }
    let scene = Scene::new().await;
    for txid in ["ab".repeat(32), "0f".repeat(32)] {
        let stray = "INSERT INTO monitor_state (key, value) VALUES ('first_node_word:' || ?, 7)";
        scene.sql(stray, &txid).await;
    }
    let all = bsv_wallet_toolbox_rs::storage::PurgeParams {
        max_age_days: 0,
        purge_completed: true,
        purge_failed: true,
    };
    MonitorStorage::purge_data(&scene.store, all).await.unwrap();
    assert_eq!(scene.times_kept().await, [""; 0]);
}

/// The later one of two that a node holds is HELD at the store's own door and
/// at the wallet's, by the name of the one offered in its place, and the read
/// says so; nothing of it ends. It is taken once the other ends, or once its
/// own proof is checked.
#[tokio::test]
async fn the_later_payment_is_held_by_name_and_taken_when_the_pair_is_decided() {
    for by_its_proof in [false, true] {
        let mut scene = Scene::new().await;
        for minute in 0..2 {
            let at = scene.received(&[1], &[]).await;
            scene.node_word(at, minute).await;
        }
        let held = ReceivedAnswer::Held {
            status: ReviewActionResultStatus::DoubleSpend,
            competitors: vec![scene.txid(0)],
        };
        assert_eq!(scene.answer(0).await, ReceivedAnswer::Taken);
        assert_eq!(scene.answer(1).await, held);
        let refused = scene.w.internalize_action(scene.presentation(1, None), APP);
        let refused = refused.await.unwrap_err();
        let told = refused.to_string();
        assert!(told.contains("is counted in its place"), "{told}");
        println!("the wallet's door: {refused:?}");
        let bsv_rs::Error::WalletReviewActions(refusal) = refused else {
            panic!("{refused:?}");
        };
        let said = format!("{refusal:?}");
        assert!(said.contains(&scene.txid(0)), "{said}");
        let auth = scene.auth().await;
        let read = || async {
            let read = scene.store.received_standing(&auth, &scene.txid(1)).await;
            read.unwrap().unwrap()
        };
        let standing = read().await;
        assert_eq!(standing.state, ReceivedState::Held);
        assert_eq!(standing.plain.waits, Some(ReceivedWait::Withheld));
        assert_eq!(word(&scene.store, &scene.txid(1)).await, "unproven");

        if by_its_proof {
            mined_at(&scene.store, &scene.txid(1), HEIGHT + 70).await;
        } else {
            scene.ends(0).await;
        }
        let standing = read().await;
        println!("its own proof {by_its_proof}: {standing:?}");
        assert_eq!(standing.state, ReceivedState::Taken);
        assert_eq!(standing.plain.waits, None);
        assert_eq!(scene.answer(1).await, ReceivedAnswer::Taken);
        assert_eq!(scene.counted().await, only(&[&scene.txid(1)]));
    }
}

/// Beside an action of the wallet's own that is not signed yet the payment is
/// held on the double spend too, a node having it or not, with no txid, since
/// there is none; and by its txid once it is signed. At neither does the wallet
/// say that a node's word will take it.
#[tokio::test]
async fn a_payment_beside_an_own_action_is_held_by_its_txid_or_by_none_before_it_is_signed() {
    for a_node_has_it in [false, true] {
        let mut scene = Scene::new().await;
        let own = scene.starts_own(1, 1_000).await.unwrap();
        let at = scene.received(&[1], &[]).await;
        if a_node_has_it {
            scene.node_word(at, 1).await;
        }
        let beside = |competitors| ReceivedAnswer::Held {
            status: ReviewActionResultStatus::DoubleSpend,
            competitors,
        };
        assert_eq!(scene.answer(at).await, beside(vec![]), "{a_node_has_it}");
        says_what_it_waits_for(&scene, at, None).await;
        let signed = scene.signs_own(&own, true).await;
        assert_eq!(scene.answer(at).await, beside(vec![signed.clone()]));
        says_what_it_waits_for(&scene, at, Some(&signed)).await;
    }
}

/// What the wallet's door says of the payment `at`, held beside `by`.
async fn says_what_it_waits_for(scene: &Scene, at: usize, by: Option<&str>) {
    let refused = scene
        .w
        .internalize_action(scene.presentation(at, None), APP);
    let refused = refused.await.unwrap_err();
    let told = refused.to_string();
    println!("{told}");
    assert!(told.contains("is counted in its place"), "{told}");
    assert!(!told.contains("once a node holds it"), "{told}");
    let bsv_rs::Error::WalletReviewActions(refusal) = refused else {
        panic!("{refused:?}");
    };
    let said = &refusal.review_action_results[0];
    let double_spend = bsv_rs::wallet::ReviewActionResultStatus::DoubleSpend;
    assert_eq!(said.status, double_spend);
    let named = said.competing_txs.as_ref().map(|by| by[0].to_string());
    assert_eq!(named.as_deref(), by);
}

/// The same of a payment new to the door, which a node is heard to have in
/// that call.
#[tokio::test]
async fn a_payment_a_node_takes_at_the_door_is_held_beside_one_offered() {
    let mut scene = Scene::new().await;
    let first = scene.received(&[1], &[]).await;
    scene.node_word(first, 0).await;
    let second = scene.made(&[1], &[]);
    let known = GetStatusForTxidsResult {
        heard: Vec::new(),
        name: "status".into(),
        status: "success".into(),
        error: None,
        results: vec![TxStatusDetail::new(scene.txid(second), "known", None)],
    };
    let services = MockWalletServices::builder()
        .get_status_for_txids_response(MockResponse::Success(known))
        .build();
    scene.store.set_services(Arc::new(services));
    let answer = scene.answer(second).await;
    println!("new, and a node has it: {answer:?}");
    let held = ReceivedAnswer::Held {
        status: ReviewActionResultStatus::DoubleSpend,
        competitors: vec![scene.txid(first)],
    };
    assert_eq!(answer, held);
    assert_eq!(word(&scene.store, &scene.txid(second)).await, "unproven");
}

/// The status review checks a proof the store held unchecked and completes the
/// payment on it: the other payment of the coin is held in that write, not
/// counted again until the proof task's next pass, whichever was offered.
#[tokio::test]
async fn a_proof_the_status_review_checks_holds_the_other_payment_in_that_write() {
    for mined in [0, 1] {
        let mut scene = Scene::new().await;
        for minute in 0..2 {
            let at = scene.received(&[1], &[]).await;
            scene.node_word(at, minute).await;
        }
        let (won, lost) = (scene.txid(mined), scene.txid(1 - mined));
        holds_an_unchecked_proof(&scene, mined).await;
        MonitorStorage::review_status(&scene.store).await.unwrap();
        assert_eq!(word(&scene.store, &won).await, "completed");
        let counted = scene.counted().await;
        println!(
            "the payment {mined} mined: {counted:?}, records {}",
            scene.records().await
        );
        assert!(!counted.contains(&lost), "mined {mined}");
        assert_eq!(word(&scene.store, &lost).await, "sending", "mined {mined}");
        let taken = scene.taken(true).await;
        assert!(!taken.contains(&(1 - mined)), "mined {mined}: {taken:?}");
    }
}

/// A proof of the payment `at` stored and linked with its root not checked, as
/// a sync brings one, and headers that have it.
async fn holds_an_unchecked_proof(scene: &Scene, at: usize) {
    let height = HEIGHT + 70;
    let tx = &scene.paid[at];
    let path = MerklePath::from_coinbase_txid(tx.txid(), height);
    let root = path.compute_root(None).unwrap().to_string();
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, \
         raw_tx, created_at, updated_at) \
         VALUES (?1, ?2, 0, ?3, ?4, ?5, ?6, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
    )
    .bind(tx.id())
    .bind(height)
    .bind("cc".repeat(32))
    .bind(&root)
    .bind(path.to_binary().unwrap())
    .bind(tx.to_binary())
    .execute(scene.store.writer())
    .await
    .unwrap();
    for linked in [
        "UPDATE proven_tx_reqs SET status = 'completed', proven_tx_id = \
         (SELECT proven_tx_id FROM proven_txs p WHERE p.txid = ?1) WHERE txid = ?1",
        "UPDATE transactions SET proven_tx_id = \
         (SELECT proven_tx_id FROM proven_txs p WHERE p.txid = ?1) WHERE txid = ?1",
    ] {
        scene.sql(linked, &tx.id()).await;
    }
    let mut headers = MockChainTracker::new(height + 100);
    headers.add_root(height, root);
    scene.store.set_chain_tracker(Arc::new(headers)).await;
}

/// A coin of a withheld action of the wallet's own, kept in a basket, is no
/// more listed than its change.
#[tokio::test]
async fn a_coin_in_a_basket_of_an_own_action_that_waits_is_not_listed() {
    let (scene, action) = spent().await;
    let mut args = payment_of(9_000, false, true);
    args.input_beef = Some(scene.coins_proven().to_binary().unwrap());
    args.inputs = Some(vec![CreateActionInput {
        outpoint: Outpoint::new(scene.maker.txid(), 1),
        input_description: "a stranger's coin".into(),
        unlocking_script: Some(anyone_unlock().to_binary()),
        unlocking_script_length: None,
        sequence_number: None,
    }]);
    args.outputs.as_mut().unwrap()[0].basket = Some("kept".into());
    let own = scene.w.create_action(args, APP).await.unwrap();
    seen(&scene.store, &own.txid.unwrap().to_string()).await;
    kept(&scene, &action, "an own action with a basket's coin").await;
    let args: ListOutputsArgs = serde_json::from_str(r#"{"basket":"kept"}"#).unwrap();
    let listed = scene.w.list_outputs(args, APP).await.unwrap();
    assert_eq!(listed.outputs.len(), 0, "{listed:?}");
}

/// A signed action whose bytes spend, beside the coin it named, one its own
/// bundle brings and a received payment spends too: the pair is on record from
/// the write that stores it, and one of the two is counted.
#[tokio::test]
async fn an_action_signed_over_a_coin_it_did_not_name_is_recorded_beside_its_rival() {
    let mut scene = Scene::new().await;
    let paid = scene.received(&[1], &[]).await;
    scene.node_word(paid, 0).await;
    let reference = scene.starts_own(2, 9_000).await.unwrap();
    assert_eq!(scene.records().await, 0);
    let auth = scene.auth().await;
    let outputs: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT o.satoshis, o.locking_script FROM outputs o JOIN transactions t \
         USING (transaction_id) WHERE t.reference = ? ORDER BY o.vout",
    )
    .bind(&reference)
    .fetch_all(scene.store.pool())
    .await
    .unwrap();
    let outputs = outputs.into_iter().map(|(worth, lock)| {
        let lock = bsv_rs::script::LockingScript::from_binary(&lock).unwrap();
        output(u64::try_from(worth).unwrap(), lock)
    });
    let maker = scene.maker.txid();
    let inputs = vec![spending(maker, 2), spending(maker, 1)];
    let signed = Transaction::with_params(1, inputs, outputs.collect(), 0);
    let args = StorageProcessActionArgs {
        is_new_tx: true,
        is_send_with: false,
        is_no_send: false,
        is_delayed: true,
        reference: Some(reference),
        txid: Some(signed.id()),
        raw_tx: Some(signed.to_binary()),
        send_with: Vec::new(),
    };
    let done = scene.store.process_action(&auth, args).await;
    println!("signed over a coin not named: {done:?}");
    done.unwrap();
    println!("{} records", scene.records().await);
    assert_eq!(scene.records().await, 2);
    seen(&scene.store, &signed.id()).await;
    let counted = scene.counted().await;
    assert_eq!(counted, only(&[&signed.id()]), "the action's own is ahead");
}

/// A payment that ended and whose proof is checked, though not as deep as the
/// store asks, since it beats a received payment: an action of the wallet's own
/// that spends another coin of it is built on by no other from that write on,
/// and one started later neither.
#[tokio::test]
async fn beside_an_ended_payment_whose_proof_is_checked_the_other_waits() {
    let mut scene = Scene::new().await;
    let paid = scene.received(&[1, 2, 3], &[]).await;
    scene.ends(paid).await;
    let own = scene.starts_own(1, 9_000).await.unwrap();
    let own = scene.signs_own(&own, false).await;
    seen(&scene.store, &own).await;
    let beaten = scene.received(&[2], &[]).await;
    scene.node_word(beaten, 0).await;
    let both = only(&[&own, &scene.txid(beaten)]);
    assert_eq!(scene.counted().await, both);
    let gate = MonitorStorage::set_max_acceptable_proof_height(&scene.store, HEIGHT);
    gate.await.unwrap();
    let (height, block) = (HEIGHT + 70, "cc".repeat(32));
    let path = MerklePath::from_coinbase_txid(scene.paid[paid].txid(), height);
    let path = path.to_binary().unwrap();
    let txid = scene.txid(paid);
    let kept = scene
        .store
        .ingest_merkle_proof(&txid, &path, height, &block, None);
    let kept = format!("{:?}", kept.await.unwrap());
    assert!(kept.starts_with("DeferredAbove"), "{kept}");
    let counted = scene.counted().await;
    println!(
        "the ended one's proof is checked: it reads {}, the own action's change counted {}",
        word(&scene.store, &txid).await,
        counted.contains(&own)
    );
    assert_eq!(counted, only(&[]));
    let later = scene.starts_own(3, 9_000).await.unwrap_err();
    assert!(
        later.contains("which is mined"),
        "one started later: {later}"
    );
}

/// A coinbase received beside a proven one that an older build indexed by the
/// output of no transaction it names: no coin is spent twice.
#[tokio::test]
async fn a_coinbase_beside_a_proven_one_an_older_build_indexed_is_not_beaten() {
    let mut scene = Scene::new().await;
    for at in 0..2usize {
        scene.made(&[], &[]);
        let none = bsv_rs::Txid::from_hex(&"00".repeat(32)).unwrap();
        let mut first = TransactionInput::new(none, u32::MAX);
        let script = bsv_rs::script::UnlockingScript::from_hex("02aabb").unwrap();
        first.unlocking_script = Some(script);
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
        if at == 1 {
            // Not as deep as the store asks.
            let gate = MonitorStorage::set_max_acceptable_proof_height(&scene.store, HEIGHT + 1);
            gate.await.unwrap();
        }
        let answer = scene.w.internalize_action(args, APP).await;
        println!("the coinbase {at}: {answer:?}");
        answer.unwrap();
        // As an older build indexed it.
        scene
            .sql(
                "INSERT INTO tx_inputs VALUES ('0000000000000000000000000000000000000000000000000000000000000000', 4294967295, ?, 0)",
                &scene.txid(at),
            )
            .await;
    }
    let beaten = "SELECT COUNT(*) FROM action_relations WHERE kind = 'beatenBy'";
    let beaten: i64 = sqlx::query_scalar(beaten)
        .fetch_one(scene.store.pool())
        .await
        .unwrap();
    assert_eq!(beaten, 0);
    assert_eq!(
        scene.counted().await,
        only(&[&scene.txid(0), &scene.txid(1)])
    );
}

/// An own action that names a coin a mined payment of the wallet spends is
/// refused by name: the change it would be paid for with is that payment's, and
/// the bundle, which ends at the proof, does not show the coin spent.
#[tokio::test]
async fn an_own_action_over_a_coin_a_mined_payment_spends_is_refused() {
    let mut scene = Scene::new().await;
    scene.received(&[1], &[]).await;
    scene.node_word(0, 0).await;
    mined_at(&scene.store, &scene.txid(0), HEIGHT + 70).await;
    for satoshis in [9_000, 100_500] {
        let refused = scene.starts_own(1, satoshis).await.unwrap_err();
        println!("{satoshis}: {refused}");
        // Paid for with that payment's own change, the bundle says it.
        let why = match satoshis {
            9_000 => format!("is spent by {}, which is mined", scene.txid(0)),
            _ => "the parent has no unspent output at vout 1".into(),
        };
        assert!(refused.contains(&why), "{refused}");
    }
    assert_eq!(scene.records().await, 0, "nothing is written");
}

/// An action not signed yet names an output of the offered payment that was
/// never the wallet's. It is built on that payment as one that spends its change
/// is: the payment keeps its place beside an own action started later on the
/// coin, and is offered still once each of them is signed.
#[tokio::test]
async fn an_action_over_an_output_with_no_row_keeps_its_payments_place() {
    for pair_first in [true, false] {
        let mut scene = Scene::new().await;
        for minute in 0..2 {
            let at = scene.received(&[1], &[]).await;
            scene.node_word(at, minute).await;
            if at == 0 && !pair_first {
                break;
            }
        }
        let over = scene.starts_over(0, 1, 5_000).await.unwrap();
        if !pair_first {
            // Offered by the order alone it would not be: it has no word.
            let word = "UPDATE broadcast_seen SET status = 'unknown' WHERE txid = ?";
            scene.sql(word, &scene.txid(0)).await;
            scene.received(&[1], &[]).await;
            scene.node_word(1, 1).await;
        }
        let own = scene.starts_own(1, 9_000).await.unwrap();
        let own = scene.signs_own(&own, false).await;
        seen(&scene.store, &own).await;
        let counted = scene.counted().await;
        println!(
            "pair first {pair_first}: the payment built on counted {}, the own action {}, the other {}",
            counted.contains(&scene.txid(0)),
            counted.contains(&own),
            counted.contains(&scene.txid(1)),
        );
        assert!(!counted.contains(&own), "it waits");
        assert!(!counted.contains(&scene.txid(1)), "it waits");
        let over = scene.signs_own(&over, false).await;
        seen(&scene.store, &over).await;
        let counted = scene.counted().await;
        assert!(!counted.contains(&own), "it waits still");
        assert!(counted.contains(&over), "over the one offered");
    }
}

/// The same of two payments no node was heard to have: the action's payment
/// keeps its place from the write that names its output, and the other's first
/// word moves nothing.
#[tokio::test]
async fn an_action_over_an_output_with_no_row_keeps_the_place_of_a_payment_with_no_word() {
    let mut scene = Scene::new().await;
    for _ in 0..2 {
        scene.received(&[1], &[]).await;
    }
    let withheld = Some(ReceivedWait::Withheld);
    assert_eq!(scene.waits(1).await.0, withheld);
    scene.starts_over(0, 1, 5_000).await.unwrap();
    scene.node_word(1, 0).await;
    println!("{:?} {:?}", scene.waits(0).await, scene.waits(1).await);
    assert_eq!(scene.waits(1).await.0, withheld);
    assert_ne!(scene.waits(0).await.0, withheld);
}

/// What is built on an output of a payment that was never the wallet's waits
/// where that payment ended: a payment received on it, which a node holds, and
/// an action that named the output, signed for its caller while the payment
/// stood and sent by that one after. It is offered again once the payment comes
/// back. One not signed when the payment ended is not signed after it.
#[tokio::test]
async fn what_is_built_on_an_output_with_no_row_waits_where_its_payment_ended() {
    for own in [false, true] {
        let mut scene = Scene::new().await;
        let parent = scene.received(&[1], &[]).await;
        let child = if own {
            let unsigned = scene.starts_over(parent, 2, 5_000).await.unwrap();
            let kept = scene.starts_over(parent, 1, 5_000).await.unwrap();
            let kept = scene.signs_own(&kept, true).await;
            scene.ends(parent).await;
            let refused = scene.tries_to_sign(&unsigned, false).await.unwrap_err();
            assert!(refused.contains("is failed in this wallet"), "{refused}");
            abort(&scene.w, &unsigned).await;
            kept
        } else {
            scene.ends(parent).await;
            let child = scene.received(&[], &[parent]).await;
            scene.txid(child)
        };
        seen(&scene.store, &child).await;
        assert_eq!(word(&scene.store, &child).await, "unproven");
        let counted = scene.counted().await;
        println!("own {own}: counted {}", counted.contains(&child));
        assert!(!counted.contains(&child), "own {own}");
        assert_eq!(
            scene.naming(&[], 1_000).await.map(|over| over.len()).ok(),
            None
        );
        comes_back(&mut scene, parent).await;
        assert!(scene.counted().await.contains(&child), "own {own}");
        assert_eq!(scene.records().await, 0);
    }
}

/// An own action started on a coin that what pays for it is built on a spender
/// of is refused, by name, though the bundle does not show it: the payment
/// between them was mined when it was spent, and its proof was taken back since.
#[tokio::test]
async fn an_action_is_not_started_on_a_coin_what_pays_for_it_spends_below_a_proof_taken_back() {
    let mut scene = Scene::new().await;
    let first = scene.received(&[1], &[]).await;
    let second = scene.received(&[], &[first]).await;
    let txid = scene.txid(second);
    mined_at(&scene.store, &txid, HEIGHT + 70).await;
    // Paid with what the second one paid, so built on the first one too.
    let over = scene.spends_what_is_offered(3_000).await;
    let demoted = MonitorStorage::demote_stale_proof(&scene.store, &txid).await;
    assert!(demoted.unwrap());
    let made = scene.starts_own(1, 101_000).await;
    println!("over {over}: {made:?}");
    let why = made.unwrap_err();
    let by = format!("is spent by {}, which it is built on", scene.txid(first));
    assert!(why.contains(&by), "{why}");
}

/// A mined child shows its parent through an output that was never the
/// wallet's: one that ended, and one that waits. What else spends the parent's
/// coin waits from the write in which the child completes.
#[tokio::test]
async fn a_mined_child_shows_its_parent_through_an_output_with_no_row() {
    for ended in [true, false] {
        let mut scene = Scene::new().await;
        let parent = scene.received(&[1], &[]).await;
        if ended {
            scene.ends(parent).await;
        }
        let other = scene.received(&[1], &[]).await;
        scene.node_word(other, 0).await;
        if !ended {
            scene.node_word(parent, 1).await;
        }
        let child = scene.received(&[2], &[parent]).await;
        scene.node_word(child, 2).await;
        let counted = scene.counted().await;
        assert!(counted.contains(&scene.txid(other)), "offered until then");
        mined_at(&scene.store, &scene.txid(child), HEIGHT + 70).await;
        let counted = scene.counted().await;
        println!(
            "parent ended {ended}: the other counted {}, the child {}",
            counted.contains(&scene.txid(other)),
            counted.contains(&scene.txid(child))
        );
        assert!(!counted.contains(&scene.txid(other)), "ended {ended}");
        assert!(counted.contains(&scene.txid(child)), "ended {ended}");
        let asked = "SELECT status FROM proven_tx_reqs WHERE txid = ?";
        let asked = sqlx::query_scalar::<_, String>(asked).bind(scene.txid(parent));
        let asked = asked.fetch_one(scene.store.pool()).await.unwrap();
        assert_eq!(asked, "unmined", "its own proof is asked for");
    }
}

/// The time kept of a first word goes with the proof of its payment also where
/// the only other that spends its coin is an action not signed yet.
#[tokio::test]
async fn the_time_kept_goes_with_the_proof_beside_an_unsigned_action() {
    let mut scene = Scene::new().await;
    scene.starts_own(1, 9_000).await.unwrap();
    let paid = scene.received(&[1], &[]).await;
    scene.node_word(paid, 0).await;
    scene.word_by(paid, "a node", 9).await;
    assert_eq!(scene.times_kept().await, [scene.txid(paid)]);
    mined_at(&scene.store, &scene.txid(paid), HEIGHT + 70).await;
    assert_eq!(scene.times_kept().await, [""; 0]);
}
