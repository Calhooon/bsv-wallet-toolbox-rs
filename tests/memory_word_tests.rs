//! The broadcast memory's `accepted` is a word about that transaction.
//!
//! A bundle of an unproven ancestor A and its child T goes through the
//! receive door with the real `Services` (Arcade mode, a local mock
//! server) and the store's own memory attached. Arcade's `/txs` answer
//! accepts the batch and names no transaction: the memory records A and T
//! `handed`, neither `accepted`, and no reader of a take reads one from
//! those rows: the door presented again (the same user, another user of
//! the store) and the per-user `review_status`. An entry that names T with
//! an accepting word records `accepted` for T, and a `seen` row still
//! leaves A's bytes out of the next post.

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/internalize_payment.rs"]
mod common;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{Beef, MockChainTracker};
use bsv_rs::wallet::{BasketInsertion, InternalizeActionArgs, InternalizeOutput, WalletInterface};
use bsv_wallet_toolbox_rs::services::services::PostBeefMode;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{AuthId, StorageSqlx, Wallet, WalletStorageWriter};

const PREFIX: &str = "bWVtb3J5";
const SUFFIX: &str = "d29yZA==";
const ORIGIN: &str = "test.local";
const ARCADE: &str = "ArcadeV2";

type RealWallet = Wallet<StorageSqlx, Services>;

struct Scene {
    server: mockito::ServerGuard,
    wallet: RealWallet,
    root: PrivateKey,
    beef: Vec<u8>,
    a: String,
    t: String,
    args: InternalizeActionArgs,
}

/// The real services in Arcade mode at `server`, posting until one
/// provider takes the bundle: the mode whose record names every
/// transaction the provider was handed (the default mode posts the whole
/// package to every provider and records the requested txid alone).
fn services(server: &mockito::ServerGuard) -> Services {
    let mut services = default_services(server);
    services.set_post_beef_mode(PostBeefMode::UntilSuccess);
    services
}

fn default_services(server: &mockito::ServerGuard) -> Services {
    Services::with_options(
        Chain::Main,
        ServicesOptions::mainnet()
            .with_arcade(server.url(), None)
            .without_bananablocks(),
    )
    .unwrap()
}

/// Arcade's answer to a batch: accepted, a summary, no transaction named.
async fn batch_accepted(server: &mut mockito::ServerGuard) -> mockito::Mock {
    server
        .mock("POST", "/txs")
        .with_status(202)
        .with_header("content-type", "application/json")
        .with_body(r#"{"duplicates":0,"submitted":2,"total":2}"#)
        .create_async()
        .await
}

/// Arcade's status document does not hold `txid`.
async fn status_absent(server: &mut mockito::ServerGuard, txid: &str) -> mockito::Mock {
    server
        .mock("GET", format!("/tx/{txid}").as_str())
        .with_status(404)
        .with_body("{}")
        .create_async()
        .await
}

/// A store with the bundle's proof root in its tracker, a wallet of a new
/// root over it, and the bundle paying that root; nothing presented yet.
async fn scene(build: fn(&mockito::ServerGuard) -> Services) -> Scene {
    let root = PrivateKey::random();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, PREFIX, SUFFIX);
    let (beef, a, t) =
        bundle::bundle_paying(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let server = mockito::Server::new_async().await;
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("memory-word", &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    let proof = Beef::from_binary(&beef).unwrap().bumps()[0].clone();
    let mut tracker = MockChainTracker::new(proof.block_height + 10);
    tracker.add_root(
        proof.block_height,
        proof.compute_root(None).unwrap().to_string(),
    );
    store.set_chain_tracker(Arc::new(tracker)).await;
    let wallet = Wallet::new(Some(root.clone()), store, build(&server))
        .await
        .unwrap();
    let args = common::args(beef.clone(), common::payment(&sender, PREFIX, SUFFIX));
    Scene {
        server,
        wallet,
        root,
        beef,
        a,
        t,
        args,
    }
}

/// The scene with the bundle presented once: the batch accepted by its
/// summary, T's own status held by no source.
async fn presented() -> Scene {
    presented_through(services).await
}

async fn presented_through(build: fn(&mockito::ServerGuard) -> Services) -> Scene {
    let mut s = scene(build).await;
    let posted = batch_accepted(&mut s.server).await.expect(1);
    let read = status_absent(&mut s.server, &s.t).await;
    let _ = s
        .wallet
        .internalize_action(s.args.clone(), Some(ORIGIN))
        .await;
    posted.assert_async().await;
    drop(read);
    s
}

async fn memory_rows(store: &StorageSqlx, txid: &str) -> Vec<(String, String)> {
    sqlx::query_as("SELECT provider, status FROM broadcast_seen WHERE txid = ? ORDER BY provider")
        .bind(txid)
        .fetch_all(store.pool())
        .await
        .unwrap()
}

async fn row_words(store: &StorageSqlx, txid: &str) -> Vec<String> {
    sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ? ORDER BY user_id")
        .bind(txid)
        .fetch_all(store.pool())
        .await
        .unwrap()
}

fn handed() -> Vec<(String, String)> {
    vec![(ARCADE.to_string(), "handed".to_string())]
}

/// The batch's summary names neither A nor T: each is recorded handed,
/// neither accepted, and T is held.
#[tokio::test]
async fn a_batch_summary_records_each_member_handed_and_none_accepted() {
    let s = presented().await;
    let store = s.wallet.storage();
    assert_eq!(memory_rows(store, &s.a).await, handed(), "A's rows");
    assert_eq!(memory_rows(store, &s.t).await, handed(), "T's rows");
    assert_eq!(row_words(store, &s.t).await, vec!["sending".to_string()]);
}

/// The default mode records the requested txid alone: T handed, not
/// accepted, and A no row.
#[tokio::test]
async fn the_default_mode_records_the_posted_child_handed() {
    let s = presented_through(default_services).await;
    let store = s.wallet.storage();
    assert_eq!(memory_rows(store, &s.t).await, handed(), "T's rows");
    assert_eq!(memory_rows(store, &s.a).await, vec![], "A's rows");
    assert_eq!(row_words(store, &s.t).await, vec!["sending".to_string()]);
}

/// Presented again by the same user, T is not read as taken: the door
/// answers from the user's held row and T stays held.
#[tokio::test]
async fn presented_again_by_the_same_user_the_child_is_not_read_as_taken() {
    let mut s = presented().await;
    s.server.reset();
    let _posted = batch_accepted(&mut s.server).await;
    let _read = status_absent(&mut s.server, &s.t).await;
    let _ = s
        .wallet
        .internalize_action(s.args.clone(), Some(ORIGIN))
        .await;
    let store = s.wallet.storage();
    assert_eq!(row_words(store, &s.t).await, vec!["sending".to_string()]);
    assert_eq!(memory_rows(store, &s.t).await, handed());
}

/// Another user of the scene's store presents the bundle as a basket
/// insertion of T's output, through real services of its own at the same
/// server.
async fn another_user_presents(s: &Scene) {
    let other = Wallet::new(
        Some(PrivateKey::random()),
        s.wallet.storage().clone(),
        services(&s.server),
    )
    .await
    .unwrap();
    let insertion = InternalizeOutput {
        output_index: 0,
        protocol: "basket insertion".to_string(),
        payment_remittance: None,
        insertion_remittance: Some(BasketInsertion {
            basket: "tokens".to_string(),
            custom_instructions: None,
            tags: None,
        }),
    };
    let _ = other
        .internalize_action(common::args(s.beef.clone(), insertion), Some(ORIGIN))
        .await;
}

/// Presented by another user of the store, T is not read as taken: that
/// user's door posts it (the whole batch: a handed row leaves no bytes
/// out) and its row is held beside the presenter's.
#[tokio::test]
async fn presented_by_another_user_the_child_is_not_read_as_taken() {
    let mut s = presented().await;
    s.server.reset();
    let posted = batch_accepted(&mut s.server).await.expect(1);
    let _read = status_absent(&mut s.server, &s.t).await;
    another_user_presents(&s).await;
    posted.assert_async().await;
    let store = s.wallet.storage();
    assert_eq!(
        row_words(store, &s.t).await,
        vec!["sending".to_string(), "sending".to_string()]
    );
}

/// The per-user review heals a held receipt whose request reads `unmined`
/// on a record of a take: a handed row is none, so T stays held.
#[tokio::test]
async fn the_per_user_review_does_not_heal_a_held_receipt_on_a_handed_row() {
    let s = presented().await;
    let store = s.wallet.storage();
    sqlx::query("UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = ?")
        .bind(&s.t)
        .execute(store.writer())
        .await
        .unwrap();
    let identity = s.root.public_key().to_hex();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    let auth = AuthId::with_user_id(&identity, user.user_id);
    store
        .review_status(&auth, chrono::Utc::now())
        .await
        .expect("review_status");
    assert_eq!(row_words(store, &s.t).await, vec!["sending".to_string()]);
}

/// A seen report for A replaces its handed row, and the next post to that
/// provider (another user's presentation) leaves A's bytes out: T alone
/// goes to `/tx`. The answer names
/// T with an accepting word, so T is recorded `accepted` and lifted.
#[tokio::test]
async fn an_entry_naming_the_child_records_accepted_and_a_seen_ancestor_is_left_out() {
    let mut s = presented().await;
    let store = s.wallet.storage().clone();
    store
        .record_broadcast_status(&s.a, ARCADE, "seen")
        .await
        .unwrap();
    assert_eq!(
        memory_rows(&store, &s.a).await,
        vec![(ARCADE.to_string(), "seen".to_string())]
    );
    s.server.reset();
    let batch = s.server.mock("POST", "/txs").expect(0).create_async().await;
    let single = s
        .server
        .mock("POST", "/tx")
        .with_status(202)
        .with_header("content-type", "application/json")
        .with_body(format!(r#"{{"txid":"{}","txStatus":"RECEIVED"}}"#, s.t))
        .expect(1)
        .create_async()
        .await;
    another_user_presents(&s).await;
    batch.assert_async().await;
    single.assert_async().await;
    assert_eq!(
        memory_rows(&store, &s.t).await,
        vec![(ARCADE.to_string(), "accepted".to_string())]
    );
    assert_eq!(
        memory_rows(&store, &s.a).await,
        vec![(ARCADE.to_string(), "seen".to_string())]
    );
    assert_eq!(
        row_words(&store, &s.t).await,
        vec!["sending".to_string(), "unproven".to_string()],
        "the presenter's row; the other user's follows by the monitor"
    );
}
