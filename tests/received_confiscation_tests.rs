//! A payment received in a confiscation transaction (a first output script
//! the library reads as one), taken with its proof. It is a proven payment as
//! any other, before and after the 1,000th block on it: counted, listed, and
//! offered to a plain action, whose broadcast the node answers. With its proof
//! taken back it stays counted on the word of the block that held it, and is
//! offered to no action until it is proven again: nothing gives it a depth.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;
#[path = "common/received_roads.rs"]
mod roads;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, ProtocolEra};
use bsv_rs::transaction::{Beef, MerklePath, TransactionOutput};
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::monitor::{reprove_anchor, ReproveOutcome};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, ReceivedTake, ReceivedWait, ReceivedWord, StorageSqlx, Wallet, WalletOptions,
    WalletStorageWriter,
};
use common::{held, paying_out, taken, Payment, Post, World, ORIGIN, RULE, WORTH};
use roads::{insertion, Did, Road, NAMED, ROADS};
use ReceivedWord::{CheckedProof, NoBroadcaster, Node};

/// The block of the payment's proof.
const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 102;

/// `Payment::to`, its transaction behind a first output of the form.
fn payment_of_the_form(root: &PrivateKey) -> Payment {
    let mut paid = Payment::to(root);
    let from = Beef::from_binary(&paid.unmined.tx).unwrap();
    let was = from.atomic_txid.unwrap();
    let mut tx = from.find_txid(was).unwrap().tx().unwrap().clone();
    let form = LockingScript::from_hex("006a04636674780101").unwrap();
    let first = TransactionOutput::new(0, form);
    tx.outputs_mut().insert(0, first);

    let mut unmined = Beef::new();
    let bump = unmined.merge_bump(from.bumps()[0].clone());
    let parent = from.txs().iter().find(|tx| tx.txid() != was).unwrap();
    let parent = parent.tx().unwrap().to_binary();
    unmined.merge_raw_tx(parent, Some(bump)).unwrap();
    unmined.merge_raw_tx(tx.to_binary(), None).unwrap();
    let mut mined = Beef::new();
    let bump = mined.merge_bump(MerklePath::from_coinbase_txid(tx.txid(), HEIGHT));
    mined.merge_raw_tx(tx.to_binary(), Some(bump)).unwrap();

    for (args, beef) in [(&mut paid.unmined, unmined), (&mut paid.mined, mined)] {
        args.tx = { beef }.to_binary_atomic(tx.txid()).unwrap();
        args.outputs[0].output_index = 1;
    }
    paid.txid = tx.id();
    paid
}

/// A wallet at the mining tip `tip`, and a payment of the form to it.
async fn at(tip: u32) -> World {
    asking(tip, ReceivedTake::Node).await
}

/// The same, the host naming the least word it takes a payment on.
async fn asking(tip: u32, least: ReceivedTake) -> World {
    let root = PrivateKey::random();
    let paid = payment_of_the_form(&root);
    let store = StorageSqlx::in_memory().await.unwrap();
    let identity = root.public_key().to_hex();
    store.migrate("received", &identity).await.unwrap();
    store.make_available().await.unwrap();
    store
        .set_max_acceptable_proof_height(u32::MAX)
        .await
        .unwrap();
    let services = MockWalletServices::builder().height(tip).build();
    let options = WalletOptions {
        received_take: Some(least),
        ..Default::default()
    };
    let wallet = Wallet::with_options(Some(root.clone()), store, services, options)
        .await
        .unwrap();
    World { root, wallet, paid }
}

/// The transactions whose coins an action that names `labels` spends, or why
/// it is refused.
async fn spend(w: &World, labels: &[&str]) -> Result<Vec<String>, String> {
    let made = w
        .wallet
        .create_action(paying_out(roads::OUT, labels), Some(ORIGIN));
    let txid = made.await.map_err(|e| e.to_string())?.txid.unwrap();
    let sql = "SELECT o.txid FROM outputs o JOIN transactions t \
               ON t.transaction_id = o.spent_by WHERE t.txid = ?";
    let read = sqlx::query_scalar(sql).bind(txid.to_string());
    Ok(read.fetch_all(w.store().pool()).await.unwrap())
}

/// The payment's coin named by an action under the received rule.
async fn named(w: &World) -> Result<(), String> {
    let coin: i64 = sqlx::query_scalar("SELECT output_id FROM outputs WHERE txid = ?")
        .bind(&w.paid.txid)
        .fetch_one(w.store().pool())
        .await
        .unwrap();
    let (args, coin) = (paying_out(roads::OUT, &[RULE]), [coin]);
    let made = w
        .wallet
        .create_action_offering(args, Some(ORIGIN), &coin, &coin);
    made.await.map(|_| ()).map_err(|e| e.to_string())
}

/// The reorganisation's task meets the payment's proof, whose block our
/// headers no longer carry.
async fn reorganised(w: &World) {
    let anchors = w.store().find_proven_txs_in_heights(HEIGHT, HEIGHT);
    let anchors = anchors.await.unwrap();
    assert_eq!(anchors.len(), 1);
    let done = reprove_anchor(w.store(), w.wallet.services(), &anchors[0]).await;
    assert!(matches!(done, ReproveOutcome::Demoted { .. }), "{done:?}");
}

/// Counted and listed, and no action reaches it, by a pick or by name.
async fn assert_counted_and_not_offered(w: &World) {
    assert_eq!(w.seen().await, taken(Node));
    for labels in [&[][..], &[RULE]] {
        let refused = spend(w, labels).await.unwrap_err();
        assert!(refused.starts_with("Insufficient funds"), "{refused}");
    }
    let refused = named(w).await.unwrap_err();
    assert!(refused.starts_with("Payment held"), "{refused}");
    assert!(refused.contains("its proof is checked"), "{refused}");
}

/// What a balance shows during the 1,000 blocks: the payment, as after them.
/// A plain action spends it too: the node's answer to the broadcast is the
/// word on its depth.
#[tokio::test]
async fn a_proven_payment_of_the_form_is_as_any_other_before_and_after_a_thousand_blocks() {
    for blocks in [1, 998, 999, 1_000] {
        let w = at(HEIGHT + blocks - 1).await;
        assert_eq!(w.presented_mined().await, "accepted", "{blocks}");
        assert_eq!(w.seen().await, taken(CheckedProof), "{blocks}");
        assert_eq!(WORTH, w.wallet.balance().await.unwrap().total);
        let spent = spend(&w, &[]).await;
        assert_eq!(spent, Ok(vec![w.paid.txid.clone()]), "{blocks}");
    }
}

/// The crossing with the rule that a block which stopped standing is a node's
/// word still: counted on it, and not offered, whatever the depth was. Proven
/// again, it is offered again.
#[tokio::test]
async fn a_payment_of_the_form_whose_proof_is_taken_back_is_counted_and_not_offered() {
    for blocks in [6, 2_000] {
        let w = at(HEIGHT + blocks).await;
        assert_eq!(w.presented_mined().await, "accepted");
        reorganised(&w).await;
        assert_eq!(w.words().await, ("unproven".into(), "unmined".into()));
        assert_counted_and_not_offered(&w).await;

        assert_eq!(w.presented_mined().await, "accepted");
        assert_eq!(w.seen().await, taken(CheckedProof));
        assert_eq!(spend(&w, &[]).await, Ok(vec![w.paid.txid.clone()]));
    }
}

/// A store an earlier version wrote holds the payment with no note of its
/// form: the write that takes the proof back makes one.
#[tokio::test]
async fn a_payment_an_earlier_version_stored_is_not_offered_either() {
    let w = at(HEIGHT + 6).await;
    assert_eq!(w.presented_mined().await, "accepted");
    let gone = sqlx::query("DELETE FROM monitor_state WHERE key LIKE 'confiscation:%'");
    let gone = gone.execute(w.store().writer()).await.unwrap();
    assert_eq!(gone.rows_affected(), 1);
    reorganised(&w).await;
    assert_counted_and_not_offered(&w).await;
}

/// The same payment brought by a sync, its proof gone: held with no word, and
/// on a node's word counted and not offered.
#[tokio::test]
async fn a_payment_of_the_form_a_sync_brings_is_not_offered_on_a_nodes_word() {
    let from = at(HEIGHT + 6).await;
    assert_eq!(from.presented_mined().await, "accepted");
    reorganised(&from).await;
    let w = World::synced(&from, &[Post::Silent], &["known"]).await;
    let word = w.store().record_broadcast_seen(&w.paid.txid, "arc", "seen");
    word.await.unwrap();
    assert_counted_and_not_offered(&w).await;
}

/// Without its proof the payment is not judged: nothing of it is stored.
#[tokio::test]
async fn an_unproven_payment_of_the_form_is_refused_and_taken_with_its_proof() {
    let w = at(HEIGHT + 6).await;
    let unproven = w.paid.unmined.clone();
    let answer = w.wallet.internalize_action(unproven, Some(ORIGIN)).await;
    let text = answer.unwrap_err().to_string();
    assert!(
        text.ends_with(
            "input 0 not judged: this is a confiscation transaction, \
             valid only on the node's confiscation whitelist."
        ),
        "{text}"
    );
    let rows = "SELECT (SELECT COUNT(*) FROM transactions) + (SELECT COUNT(*) FROM proven_tx_reqs)";
    let rows: i64 = sqlx::query_scalar(rows)
        .fetch_one(w.store().pool())
        .await
        .unwrap();
    assert_eq!(rows, 0);
    assert_eq!(w.presented_mined().await, "accepted");
    assert_ne!(w.seen().await, held(NoBroadcaster));
}

/// Its proof taken back, no road reaches the coin at any setting, on the word
/// of the block that held it and on a node's own, with the label too, in each of its forms; and the
/// read says that it waits for its proof. Proven again, every road does.
#[tokio::test]
async fn no_road_reaches_the_coin_before_its_proof_and_the_read_says_that_it_waits() {
    let mut cells = 0;
    for least in [
        ReceivedTake::Node,
        ReceivedTake::NodeCounted,
        ReceivedTake::CheckedProof,
    ] {
        for road in ROADS {
            for named in NAMED {
                let name = format!("{least:?} {road:?} named={named:?}");
                let mut w = asking(HEIGHT + 6, least).await;
                if road == Road::Inputs {
                    let mut kept = insertion();
                    kept.output_index = 1;
                    w.paid.mined.outputs = vec![kept];
                }
                assert_eq!(w.presented_mined().await, "accepted", "{name}");
                reorganised(&w).await;
                for word in ["the block's", "a node's"] {
                    let standing = w.standing().await;
                    assert_eq!(standing.word, Node, "{name}");
                    for spend in [standing.plain, standing.named] {
                        assert_eq!(spend.from, CheckedProof, "{name}, {word}");
                        // The list has no reason of its own for this kind.
                        let why = Some(ReceivedWait::OverUnproven);
                        assert_eq!(spend.waits, why, "{name}, {word}");
                    }
                    let did = w.does_naming(road, named).await;
                    let refused = if road.picks() {
                        Did::NotOffered
                    } else {
                        Did::PaymentHeld
                    };
                    assert_eq!(did, refused, "{name}, {word}");
                    w.push().await;
                    cells += 1;
                }
                assert_eq!(w.presented_mined().await, "accepted", "{name}");
                assert_eq!(w.standing().await.plain.waits, None, "{name}");
                let did = w.does_naming(road, named).await;
                assert!(matches!(did, Did::Spent { .. }), "{name}: {did:?}");
            }
        }
    }
    assert_eq!(cells, 120);
}
