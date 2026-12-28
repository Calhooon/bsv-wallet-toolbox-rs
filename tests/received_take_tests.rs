//! What a received payment is taken on: a word that follows a node's own
//! validation, or a proof this wallet checked. On a broadcaster's receipt of
//! its bytes it is held: kept, asked after, in no balance and no list.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;

use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, ReceivedState, ReceivedTake, ReceivedWord, WalletStorageManager,
    WalletStorageReader,
};
use common::{held, taken, Post, World};
use ReceivedWord::{Broadcaster, CheckedProof, NoBroadcaster, Node};

const BYTES: Post = Post::Takes(TakenBy::Broadcaster);
const NODE: Post = Post::Takes(TakenBy::Node);
const BLOCK: Post = Post::Takes(TakenBy::Block);

/// Each word a post can end on, at the receive door.
#[tokio::test]
async fn the_door_takes_a_payment_on_a_nodes_word_and_holds_it_short_of_one() {
    for (post, answer, seen) in [
        (Post::Silent, "held", held(NoBroadcaster)),
        (BYTES, "held", held(Broadcaster)),
        (NODE, "accepted", taken(Node)),
        (BLOCK, "accepted", taken(Node)),
    ] {
        let w = World::new(&[post], &["unknown"]).await;
        assert_eq!(w.presented().await, answer, "{post:?}");
        assert_eq!(w.seen().await, seen, "{post:?}");
        assert_eq!(w.posts(), 1, "{post:?}");
    }
}

/// Held on the bytes alone, the payment is taken by each road a node's word
/// comes by, with nothing asked of the payer and no second post where the
/// word needs none.
#[tokio::test]
async fn a_later_word_of_a_node_takes_a_held_payment() {
    // A broadcaster's push.
    let w = World::new(&[BYTES], &["unknown"]).await;
    assert_eq!(w.presented().await, "held");
    let lifted = w
        .store()
        .mark_transaction_seen_on_network_by(&w.paid.txid, "arc");
    assert!(lifted.await.unwrap());
    assert_eq!(w.seen().await, taken(Node), "a push");
    assert_eq!(w.words().await, ("unproven".into(), "unmined".into()));

    // The send-waiting pass, by a status source, between two posts.
    let w = World::new(&[BYTES], &["unknown", "known"]).await;
    assert_eq!(w.presented().await, "held");
    w.after(5).await;
    w.pass().await;
    let posts = w.posts();
    assert_eq!(w.seen().await, held(Broadcaster), "not known yet");
    w.after(5).await;
    w.pass().await;
    assert_eq!(w.seen().await, taken(Node), "a status source");
    assert_eq!(w.posts(), posts, "its status alone was read");

    // The same pass, by its own post.
    let w = World::new(&[BYTES, NODE], &["unknown"]).await;
    assert_eq!(w.presented().await, "held");
    w.after(120).await;
    w.pass().await;
    assert_eq!(w.seen().await, taken(Node), "a post");
    assert_eq!(w.posts(), 2);

    // The payment presented again with its proof.
    let w = World::new(&[BYTES], &["unknown"]).await;
    assert_eq!(w.presented().await, "held");
    assert_eq!(w.presented_mined().await, "accepted");
    assert_eq!(w.seen().await, taken(CheckedProof), "its proof");
    assert_eq!(w.posts(), 1);
}

/// Presented again, a payment is answered by what is known then. It is posted
/// again only while no node's word of it is on record.
#[tokio::test]
async fn presented_again_it_is_answered_by_what_is_known_then() {
    let w = World::new(&[BYTES], &["unknown"]).await;
    assert_eq!(w.presented().await, "held");
    assert_eq!(w.presented().await, "held", "held still");
    assert_eq!(w.seen().await, held(Broadcaster));
    let known = w
        .store()
        .record_broadcast_status(&w.paid.txid, "a host", "seen");
    known.await.unwrap();
    assert_eq!(w.seen().await, held(Node), "known, and not applied yet");
    assert_eq!(w.presented().await, "accepted");
    assert_eq!(w.seen().await, taken(Node));
    assert_eq!(w.words().await, ("unproven".into(), "unmined".into()));
    assert_eq!(w.posts(), 2);
}

/// The typed read: `None` for what is no received payment of the wallet's,
/// `Ended` for one that is over, and a manager answers for its active store.
#[tokio::test]
async fn the_read_answers_for_received_payments_alone_and_through_a_manager() {
    let w = World::new(&[BYTES], &["unknown"]).await;
    let auth = w.auth().await;
    let none = w.store().received_standing(&auth, &w.paid.txid).await;
    assert_eq!(none.unwrap(), None, "not presented yet");
    assert_eq!(w.presented().await, "held");

    let identity = auth.identity_key.clone();
    let store = std::sync::Arc::new(w.store().clone());
    let manager = WalletStorageManager::new(identity, Some(store), None);
    manager.make_available().await.unwrap();
    let read = manager.received_standing(&auth, &w.paid.txid).await;
    assert_eq!(read.unwrap(), Some(w.standing().await));

    sqlx::query("UPDATE transactions SET status = 'failed' WHERE txid = ?")
        .bind(&w.paid.txid)
        .execute(w.store().writer())
        .await
        .unwrap();
    assert_eq!(w.standing().await.state, ReceivedState::Ended);

    sqlx::query("UPDATE transactions SET is_outgoing = 1 WHERE txid = ?")
        .bind(&w.paid.txid)
        .execute(w.store().writer())
        .await
        .unwrap();
    let own = w.store().received_standing(&auth, &w.paid.txid).await;
    assert_eq!(own.unwrap(), None, "the wallet's own payment");
}

/// No broadcaster takes it, and a status source holds it: the proof pass's
/// status read takes a held payment, and counts it in that pass.
#[tokio::test]
async fn the_proof_pass_takes_a_held_payment_a_status_source_holds() {
    for post in [Post::Silent, BYTES] {
        let w = World::new(&[post], &["unknown", "known"]).await;
        assert_eq!(w.presented().await, "held", "{post:?}");
        let status = w.wallet.services().call_count("get_status_for_txids");
        let posts = w.posts();
        for _ in status..2 {
            let pass = w.store().synchronize_transaction_statuses();
            pass.await.unwrap();
        }
        assert_eq!(w.seen().await, taken(Node), "{post:?}");
        assert_eq!(w.words().await, ("unproven".into(), "unmined".into()));
        assert_eq!(w.posts(), posts, "{post:?}: nothing was posted");
    }
}

/// The same of a held payment a sync brought, which has no word on record.
#[tokio::test]
async fn the_proof_pass_takes_a_held_payment_a_sync_brought() {
    let from = World::asking(&[NODE], &["known"], ReceivedTake::CheckedProof).await;
    assert_eq!(from.presented().await, "held");
    let w = World::synced(&from, &[Post::Silent], &["known"]).await;
    assert_eq!(w.seen().await, held(NoBroadcaster));
    assert_eq!(w.words().await, ("sending".into(), "unmined".into()));
    w.store().synchronize_transaction_statuses().await.unwrap();
    assert_eq!(w.seen().await, taken(Node));
    assert_eq!(w.posts(), 0);
}

/// Presented again with no proof, a held payment is posted again, and is
/// taken by that call where a node takes it.
#[tokio::test]
async fn presented_again_it_is_taken_where_a_node_takes_it_then() {
    let w = World::new(&[BYTES, BYTES, NODE], &["unknown"]).await;
    assert_eq!(w.presented().await, "held");
    assert_eq!(w.presented().await, "held");
    assert_eq!(w.presented().await, "accepted");
    assert_eq!(w.seen().await, taken(Node));
    assert_eq!(w.words().await, ("unproven".into(), "unmined".into()));
    assert_eq!(w.presented().await, "accepted");
    assert_eq!(w.posts(), 3, "a node's word is on record");
}
