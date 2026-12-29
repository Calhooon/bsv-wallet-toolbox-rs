//! `WalletOptions::received_take`, the least word a received payment is taken
//! on: a node's, the default and `NodeCounted`, or a proof this wallet
//! checked. No value of it takes one on a broadcaster's receipt of its bytes.
//! What each lets an action spend: `received_table_tests.rs`.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;

use std::sync::Arc;

use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, ReceivedTake, ReceivedWord, StorageSqlx, WalletStorageManager,
    WalletStorageProvider, WalletStorageWriter,
};
use common::{held, taken, Post, World};
use ReceivedWord::{Broadcaster, CheckedProof, NoBroadcaster, Node};

const BYTES: Post = Post::Takes(TakenBy::Broadcaster);
const NODE: Post = Post::Takes(TakenBy::Node);
const BLOCK: Post = Post::Takes(TakenBy::Block);

/// Where the host names a checked proof, no other word takes a payment: a
/// node's leaves it held, and says so.
#[tokio::test]
async fn a_host_that_names_a_checked_proof_takes_a_payment_on_nothing_less() {
    for (post, word) in [
        (Post::Silent, NoBroadcaster),
        (BYTES, Broadcaster),
        (NODE, Node),
        (BLOCK, Node),
    ] {
        let w = World::asking(&[post], &["known"], ReceivedTake::CheckedProof).await;
        assert_eq!(w.presented().await, "held", "{post:?}");
        assert_eq!(w.seen().await, held(word), "{post:?}");
        w.after(5).await;
        w.pass().await;
        let _ = w
            .store()
            .mark_transaction_seen_on_network_by(&w.paid.txid, "arc")
            .await
            .unwrap();
        assert_eq!(w.presented().await, "held", "{post:?}");
        assert_eq!(w.seen().await, held(Node), "{post:?}: a node's word");
        assert_eq!(w.presented_mined().await, "accepted", "{post:?}");
        assert_eq!(w.seen().await, taken(CheckedProof), "{post:?}");
    }
}

/// A host that goes back to a node's word takes what waited for its proof
/// alone, and one that names the proof moves nothing it took before.
#[tokio::test]
async fn a_change_of_the_option_moves_only_what_the_word_now_takes() {
    let w = World::asking(&[NODE], &["unknown"], ReceivedTake::CheckedProof).await;
    assert_eq!(w.presented().await, "held");
    w.store()
        .set_received_take(ReceivedTake::Node)
        .await
        .unwrap();
    assert_eq!(w.seen().await, taken(Node));
    let proof = w.store().set_received_take(ReceivedTake::CheckedProof);
    proof.await.unwrap();
    assert_eq!(w.seen().await, taken(Node), "taken before");

    let w = World::new(&[BYTES], &["unknown"]).await;
    assert_eq!(w.presented().await, "held");
    for least in [
        ReceivedTake::CheckedProof,
        ReceivedTake::NodeCounted,
        ReceivedTake::Node,
    ] {
        w.store().set_received_take(least).await.unwrap();
        assert_eq!(w.seen().await, held(Broadcaster), "{least:?}");
    }
}

/// A manager hands the word to every store it holds, one it opens later
/// among them.
#[tokio::test]
async fn a_manager_hands_the_word_to_each_of_its_stores() {
    let w = World::new(&[BYTES], &["unknown"]).await;
    assert_eq!(w.presented().await, "held");
    let identity = w.root.public_key().to_hex();
    let active = Arc::new(w.store().clone());
    let manager = WalletStorageManager::new(identity.clone(), Some(active), None);
    manager.make_available().await.unwrap();
    let named = manager.set_received_take(ReceivedTake::CheckedProof);
    named.await.unwrap();
    let push = manager.mark_transaction_seen_on_network_by(&w.paid.txid, "arc");
    push.await.unwrap();
    assert_eq!(w.seen().await, held(Node), "the store keeps the word");

    let later = StorageSqlx::in_memory().await.unwrap();
    later.migrate("later", &"2".repeat(64)).await.unwrap();
    let added = manager.add_wallet_storage_provider(Arc::new(later.clone()));
    added.await.unwrap();
    let kept = "SELECT value FROM monitor_state WHERE key = 'received_take'";
    let kept = || async {
        let kept = sqlx::query_scalar(kept).fetch_optional(later.pool()).await;
        kept.unwrap() as Option<i64>
    };
    assert_eq!(kept().await, Some(1));
    let named = manager.set_received_take(ReceivedTake::NodeCounted);
    named.await.unwrap();
    assert_eq!(kept().await, Some(2));
    assert_eq!(w.seen().await, taken(Node), "counted as at the default");

    // The manager reads its active store's.
    let read = || manager.received_take();
    assert_eq!(read().await.unwrap(), ReceivedTake::NodeCounted);
    let one = later.set_received_take(ReceivedTake::Node);
    one.await.unwrap();
    assert_eq!(read().await.unwrap(), ReceivedTake::NodeCounted);
}

/// A remote store keeps no word of its own to take a payment on: it serves
/// the default alone, and says where no payment stands. Nothing is asked of
/// it.
#[cfg(feature = "remote")]
#[tokio::test]
async fn a_remote_store_takes_the_default_alone() {
    use bsv_wallet_toolbox_rs::{AuthId, StorageClient, WalletStorageReader};
    let wallet = bsv_rs::wallet::ProtoWallet::new(None);
    let client = StorageClient::new_unauthenticated(wallet, "http://127.0.0.1:9");
    client.set_received_take(ReceivedTake::Node).await.unwrap();
    assert_eq!(client.received_take().await.unwrap(), ReceivedTake::Node);
    for stricter in [ReceivedTake::NodeCounted, ReceivedTake::CheckedProof] {
        assert_eq!(
            client
                .set_received_take(stricter)
                .await
                .unwrap_err()
                .to_string(),
            "Invalid operation: a remote store does not keep the least word a received payment is \
             taken on"
        );
    }
    let read = client.received_standing(&AuthId::new("02aa"), "aa").await;
    assert_eq!(
        read.unwrap_err().to_string(),
        "Invalid operation: a remote store does not answer where a received payment stands"
    );
}
