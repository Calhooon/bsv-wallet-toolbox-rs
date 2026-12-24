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
use bsv_rs::script::{LockingScript, ProtocolEra};
use bsv_rs::transaction::{Beef, MerklePath, MockChainTracker, Transaction, TransactionOutput};
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, Wallet, WalletStorageWriter};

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

/// Arcade's status document for T naming another transaction, mined: no
/// word about T, which stays held.
#[tokio::test]
async fn the_door_does_not_lift_the_child_on_a_document_about_another_txid() {
    let ((rows, request), read) = received(200, |_| {
        format!(r#"{{"txid":"{}","txStatus":"MINED"}}"#, "cd".repeat(32))
    })
    .await;
    assert_eq!(rows, vec!["sending".to_string()]);
    assert_eq!(request, "unsent");
    assert!(read, "T's own status was read");
}

/// The real services in Arcade mode at `url`.
fn arcade_services(url: String) -> Services {
    Services::with_options(
        Chain::Main,
        ServicesOptions::mainnet()
            .with_arcade(url, None)
            .without_bananablocks(),
    )
    .unwrap()
}

/// A bundle of one transaction that carries its merkle path, paying `lock`:
/// the atomic BEEF, its txid, and a tracker that knows the path's root.
fn proven_paying(lock: LockingScript) -> (Vec<u8>, String, MockChainTracker) {
    let mut t = Transaction::new();
    t.inputs_mut().push(bundle::input(&"11".repeat(32), 0));
    t.outputs_mut().push(TransactionOutput {
        satoshis: Some(4_000),
        locking_script: lock,
        change: false,
    });
    let path = MerklePath::from_coinbase_txid(t.txid(), ProtocolEra::MAINNET_GENESIS_HEIGHT + 101);
    let mut tracker = MockChainTracker::new(path.block_height + 10);
    tracker.add_root(
        path.block_height,
        path.compute_root(None).unwrap().to_string(),
    );
    let mut beef = Beef::new();
    let bump = beef.merge_bump(path);
    beef.merge_raw_tx(t.to_binary(), Some(bump)).unwrap();
    (beef.to_binary_atomic(t.txid()).unwrap(), t.id(), tracker)
}

/// A bundle whose every transaction carries a path sends nothing: the
/// result says so and is no success, no broadcaster is asked, Arcade does
/// not become the sticky provider and the memory holds no row.
#[tokio::test]
async fn nothing_sent_is_said_and_nothing_is_recorded() {
    let (beef, t, _) = proven_paying(bundle::anyone_lock());
    for mode in [PostBeefMode::PromiseAll, PostBeefMode::UntilSuccess] {
        // No route: any request would be answered 501.
        let server = mockito::Server::new_async().await;
        let mut services = arcade_services(server.url());
        services.set_post_beef_mode(mode);
        let memory = Arc::new(InMemoryBroadcastMemory::new());
        services.set_broadcast_memory(memory.clone());
        let results = services
            .post_beef(&beef, std::slice::from_ref(&t))
            .await
            .unwrap();
        let rows = memory
            .broadcast_records(None, std::slice::from_ref(&t))
            .await
            .unwrap();
        assert_eq!(rows, vec![], "{mode:?}");
        let sticky = memory
            .get_broadcast_pref(PREF_LAST_ACCEPTED_PROVIDER)
            .await
            .unwrap();
        assert_eq!(sticky, None, "{mode:?}");
        if mode == PostBeefMode::UntilSuccess {
            assert_eq!(
                results.len(),
                1,
                "no other broadcaster is asked: {results:?}"
            );
        }
        assert_eq!(results[0].name, "ArcadeV2", "{mode:?}");
        assert_eq!(results[0].status, "nothingSent", "{mode:?}");
        assert!(!results[0].is_success(), "{mode:?}");
        assert!(results[0].txid_results.is_empty(), "{mode:?}");
        let outcome = bsv_wallet_toolbox_rs::classify_broadcast_results(&results);
        assert!(!outcome.is_success(), "{mode:?}");
    }
}

/// The receive door, Arcade the broadcaster, a payment whose path checks
/// and whose proof row the store does not take yet (its block above the
/// proof gate): counted at once, on the path's root the tracker confirmed;
/// nothing is posted and no take is recorded.
#[tokio::test]
async fn a_payment_whose_proof_waits_is_counted_on_its_checked_root() {
    proof_that_waits(false).await;
}

#[tokio::test]
async fn beside_another_user_a_checked_proof_that_waits_is_the_take() {
    proof_that_waits(true).await;
}

async fn proof_that_waits(another_user: bool) {
    let root = PrivateKey::random();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, PREFIX, "ZnVuZA==");
    let (beef, t, tracker) =
        proven_paying(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let mut server = mockito::Server::new_async().await;
    let posted = server
        .mock("POST", mockito::Matcher::Any)
        .expect(0)
        .create_async()
        .await;
    let store = store("bundle-proof-waits").await;
    store.set_chain_tracker(Arc::new(tracker)).await;
    store
        .set_max_acceptable_proof_height(ProtocolEra::MAINNET_GENESIS_HEIGHT)
        .await
        .unwrap();
    if another_user {
        store.find_or_insert_user(&"02".repeat(33)).await.unwrap();
    }
    let wallet = Wallet::new(Some(root), store, arcade_services(server.url()))
        .await
        .unwrap();
    let answer = wallet
        .internalize_action(
            common::args(beef, common::payment(&sender, PREFIX, "ZnVuZA==")),
            Some(ORIGIN),
        )
        .await;
    assert_eq!(common::answer_word(answer, "the payment"), "accepted");
    posted.assert_async().await;
    let (rows, request) = words(wallet.storage(), &t).await;
    assert_eq!(rows, vec!["unproven".to_string()]);
    assert_eq!(request, "unmined", "the proof task asks for the proof");
    assert_eq!(wallet.balance().await.unwrap().total, 4_000);
    let takes = wallet
        .storage()
        .broadcast_records(None, std::slice::from_ref(&t))
        .await
        .unwrap();
    let takes: Vec<_> = takes
        .iter()
        .map(|t| (t.provider.as_str(), t.status.as_str()))
        .collect();
    let recorded: &[_] = if another_user {
        &[("chain", "mined")]
    } else {
        &[]
    };
    assert_eq!(takes, recorded, "another user: {another_user}");
}
