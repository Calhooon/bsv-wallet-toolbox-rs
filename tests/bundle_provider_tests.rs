//! The receive door with the real provider client in place of the mock
//! services: a bundle of an unproven ancestor A and its child T, posted
//! through `Services` in Arcade mode against a local mock server. Arcade's
//! `/txs` answer accepts the batch and speaks of no transaction, so T is
//! not lifted on it: T's own status is read once, and T is lifted only
//! where that read holds T.
//!
//! Real SQLite storage with a tracker of its own for the bundle's proof;
//! the wallet's services are the real `Services` (its Arcade client at the
//! mock server, every explorer refused by the loopback rule).

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/internalize_payment.rs"]
mod common;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{Beef, MockChainTracker};
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageWriter};

const PREFIX: &str = "YnVuZGxl";
const ORIGIN: &str = "test.local";

async fn store(name: &str) -> StorageSqlx {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate(name, &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    store
}

/// T's rows' words and its request's word.
async fn words(store: &StorageSqlx, txid: &str) -> (Vec<String>, String) {
    let rows = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_all(store.pool())
        .await
        .unwrap();
    let request = sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    (rows, request)
}

/// The bundle received through the door, Arcade's `/txs` accepting the
/// batch and its status document of T answering `status` with `body`.
/// T's words, and how many times T's status was read.
async fn received(status: usize, body: fn(&str) -> String) -> ((Vec<String>, String), bool) {
    let root = PrivateKey::random();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, PREFIX, "ZnVuZA==");
    let (beef, _a, t) =
        bundle::bundle_paying(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let mut server = mockito::Server::new_async().await;
    let posted = server
        .mock("POST", "/txs")
        .with_status(202)
        .with_header("content-type", "application/json")
        .with_body(r#"{"duplicates":0,"submitted":2,"total":2}"#)
        .expect(1)
        .create_async()
        .await;
    let read = server
        .mock("GET", format!("/tx/{t}").as_str())
        .with_status(status)
        .with_header("content-type", "application/json")
        .with_body(body(&t))
        .expect_at_least(1)
        .create_async()
        .await;
    let services = Services::with_options(
        Chain::Main,
        ServicesOptions::mainnet()
            .with_arcade(server.url(), None)
            .without_bananablocks(),
    )
    .unwrap();
    // The store's own tracker carries the root of the bundle's one proof.
    let store = store("bundle-provider").await;
    let proof = Beef::from_binary(&beef).unwrap().bumps()[0].clone();
    let mut tracker = MockChainTracker::new(proof.block_height + 10);
    tracker.add_root(
        proof.block_height,
        proof.compute_root(None).unwrap().to_string(),
    );
    store.set_chain_tracker(Arc::new(tracker)).await;
    let wallet = Wallet::new(Some(root), store, services).await.unwrap();
    let _ = wallet
        .internalize_action(
            common::args(beef, common::payment(&sender, PREFIX, "ZnVuZA==")),
            Some(ORIGIN),
        )
        .await;
    posted.assert_async().await;
    (
        words(wallet.storage(), &t).await,
        read.matched_async().await,
    )
}

/// The batch accepted and no status source holding T: T is not lifted on
/// the batch's word; its status was read.
#[tokio::test]
async fn the_door_does_not_lift_the_child_on_the_batchs_acceptance() {
    let ((rows, request), read) = received(404, |_| "{}".to_string()).await;
    assert_eq!(rows, vec!["sending".to_string()]);
    assert_eq!(request, "unsent");
    assert!(read, "T's own status was read");
}

/// The batch accepted and Arcade's own status document holding T: T is
/// lifted on its own word.
#[tokio::test]
async fn the_door_lifts_the_child_on_its_own_status() {
    let ((rows, request), read) = received(200, |t| {
        format!(r#"{{"txid":"{t}","txStatus":"SEEN_ON_NETWORK"}}"#)
    })
    .await;
    assert_eq!(rows, vec!["unproven".to_string()]);
    assert_eq!(request, "unmined");
    assert!(read, "T's own status was read");
}
