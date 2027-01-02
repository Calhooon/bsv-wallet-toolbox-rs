//! A wallet over a `WalletStorageManager` that is running: the wallet is
//! built on the runtime it runs on, a `set_active` is acted on by the next
//! call without a new manager, and a sync asks its reader by the offsets in
//! the reference's order. In-memory stores, a mock broadcaster; nothing
//! touches the network.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
mod sync_support;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionOptions, CreateActionOutput, InternalizeActionArgs,
    WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::entities::{TableCertificate, TableCertificateField};
use bsv_wallet_toolbox_rs::{
    AuthId, MonitorStorage, StorageSqlx, Wallet, WalletStorageManager, WalletStorageReader,
    WalletStorageWriter,
};

use common::{other_lock, paying_derived, payment, wallet_on_manager};
use sync_support::double::Double;
use sync_support::{count, store, ALICE, DST, ENTITIES, SRC};

const PREFIX: &str = "cnVubmluZy1wcmVmaXg=";
const SUFFIX: &str = "cnVubmluZy1zdWZmaXg=";

/// Stores A and B whose rows of `identity` name A. B's numbers
/// start at 2, so the two stores number `identity` apart; its ids there.
async fn two(identity: &str) -> ([Arc<StorageSqlx>; 2], [i64; 2]) {
    let (a, b) = (store(SRC).await, store(DST).await);
    ::sqlx::query("INSERT INTO sqlite_sequence (name, seq) VALUES ('users', 1)")
        .execute(b.writer())
        .await
        .unwrap();
    let mut ids = [0; 2];
    for (id, s) in ids.iter_mut().zip([&a, &b]) {
        *id = s.find_or_insert_user(identity).await.unwrap().0.user_id;
        s.update_user_active_storage(*id, SRC).await.unwrap();
    }
    assert_ne!(ids[0], ids[1]);
    ([a, b], ids)
}

fn manager(identity: &str, stores: &[Arc<StorageSqlx>; 2]) -> WalletStorageManager {
    WalletStorageManager::new(
        identity.to_string(),
        Some(stores[0].clone() as Arc<dyn MonitorStorage>),
        Some(vec![stores[1].clone() as Arc<dyn MonitorStorage>]),
    )
}

async fn transactions(s: &StorageSqlx, user_id: i64) -> i64 {
    count(
        s,
        &format!("SELECT COUNT(*) FROM transactions WHERE user_id = {user_id}"),
    )
    .await
}

/// The wallet receives a payment on A and is switched to B: the running
/// manager answers B, and the wallet's next action is written on B alone,
/// under the number B gives the wallet's user, spending the coin the switch
/// carried there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_switch_is_acted_on_by_the_next_action() {
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    let (stores, ids) = two(&identity).await;
    let mgr = manager(&identity, &stores);
    mgr.make_available().await.unwrap();
    let services = MockWalletServices::builder().post_beef_success().build();
    let wallet = wallet_on_manager(&root, mgr, services).await;
    let sender = PrivateKey::random().public_key();
    let (tx, txid) = paying_derived(&root, &sender, PREFIX, SUFFIX);
    wallet
        .internalize_action(
            InternalizeActionArgs {
                tx,
                outputs: vec![payment(0, PREFIX, SUFFIX, &sender.to_hex())],
                description: "a payment to the wallet".to_string(),
                labels: None,
                seek_permission: None,
            },
            Some("test.local"),
        )
        .await
        .expect("the payment");

    wallet.storage().set_active(DST).await.expect("the switch");
    // A node's word is this store's own: a sync carries none.
    stores[1]
        .mark_transaction_seen_on_network_by(&txid, "arcade")
        .await
        .unwrap();
    let active = wallet.storage().get_active_store().await.unwrap();
    let enabled = wallet.storage().is_active_enabled().await;
    let on_a = transactions(&stores[0], ids[0]).await;
    let on_b = transactions(&stores[1], ids[1]).await;
    let created = wallet
        .create_action(
            CreateActionArgs {
                description: "a payment from the wallet".to_string(),
                input_beef: None,
                inputs: None,
                outputs: Some(vec![CreateActionOutput {
                    locking_script: other_lock().to_binary(),
                    satoshis: 1_000,
                    output_description: "a payment".to_string(),
                    basket: None,
                    custom_instructions: None,
                    tags: None,
                }]),
                lock_time: None,
                version: None,
                // A received coin is change under this label (the received rule).
                labels: Some(vec!["underReceivedRule".to_string()]),
                options: Some(CreateActionOptions {
                    accept_delayed_broadcast: Some(false),
                    ..Default::default()
                }),
            },
            Some("test.local"),
        )
        .await
        .map(|_| ())
        .map_err(|e| e.to_string());
    let written = (
        transactions(&stores[0], ids[0]).await - on_a,
        transactions(&stores[1], ids[1]).await - on_b,
    );
    println!(
        "WITNESS after set_active(B): active is B {}, enabled {enabled}; createAction {created:?}; new rows (A, B) {written:?}",
        active == DST
    );
    assert_eq!(active, DST);
    assert!(enabled);
    assert_eq!(created, Ok(()));
    assert_eq!(written, (0, 1));
    assert_eq!(transactions(&stores[1], 1).await, 0, "her number on A");
}

/// The calls that carry rows of the wallet's user made after a switch by
/// the auth the wallet was built with: a certificate and its fields are
/// stored on B, and read back there, under B's number of the user.
#[tokio::test]
async fn a_caller_keeps_its_auth_across_a_switch() {
    let (stores, ids) = two(ALICE).await;
    let mgr = manager(ALICE, &stores);
    mgr.make_available().await.unwrap();
    let auth = AuthId::with_user_id(ALICE, ids[0]);
    mgr.set_active(DST).await.unwrap();
    let now = chrono::Utc::now();
    let certificate = TableCertificate {
        certificate_id: 0,
        user_id: ids[0],
        cert_type: "t".into(),
        serial_number: "s".into(),
        certifier: "c".into(),
        subject: "s".into(),
        verifier: None,
        revocation_outpoint: "o.0".into(),
        signature: "sig".into(),
        created_at: now,
        updated_at: now,
        fields: None,
    };
    let field = TableCertificateField {
        certificate_field_id: 0,
        certificate_id: 0,
        user_id: ids[0],
        field_name: "f".into(),
        field_value: "v".into(),
        master_key: "k".into(),
        created_at: now,
        updated_at: now,
    };
    let stored = mgr
        .insert_certificate_with_fields(&auth, certificate, vec![field])
        .await
        .map(|_| ())
        .map_err(|e| e.to_string());
    let read = mgr
        .find_certificates(&auth, Default::default())
        .await
        .unwrap();
    let owners: Vec<i64> = read.iter().map(|c| c.user_id).collect();
    let on_a = count(&stores[0], "SELECT COUNT(*) FROM certificates").await;
    println!(
        "WITNESS a certificate after the switch: {stored:?}; owners on B {owners:?}; on A {on_a}"
    );
    assert_eq!(stored, Ok(()));
    assert_eq!(owners, vec![ids[1]]);
    assert_eq!(on_a, 0);
}

/// `Wallet::new` over a manager, on the runtime the caller runs on: the
/// wallet is built, and the manager and each of its stores hold the
/// services the wallet handed them; so does a store added after.
async fn built_on_this_runtime() {
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    let (stores, _) = two(&identity).await;
    let mgr = manager(&identity, &stores);
    mgr.make_available().await.unwrap();
    let wallet = Wallet::new(Some(root), mgr, MockWalletServices::new())
        .await
        .unwrap();
    let added = store(sync_support::cells::THIRD).await;
    wallet
        .storage()
        .add_wallet_storage_provider(added.clone() as Arc<dyn MonitorStorage>)
        .await
        .unwrap();
    for s in stores.iter().chain([&added]) {
        assert!(s.get_services().is_ok());
    }
    assert!(WalletStorageReader::get_services(wallet.storage()).is_ok());
    assert!(wallet.storage().get_services().await.is_ok());
}

#[tokio::test]
async fn a_wallet_over_a_manager_is_built_on_a_current_thread_runtime() {
    built_on_this_runtime().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wallet_over_a_manager_is_built_on_a_multi_thread_runtime() {
    built_on_this_runtime().await;
}

/// The reference's reader takes the offsets in its own order alone
/// (`getSyncChunk.ts`): the manager asks by that order.
#[tokio::test]
async fn a_sync_asks_by_the_offsets_in_the_references_order() {
    let reader = Arc::new(Double::new((*store(SRC).await).clone()));
    reader.inner.find_or_insert_user(ALICE).await.unwrap();
    let mgr = WalletStorageManager::new(
        ALICE.to_string(),
        Some(reader.clone() as Arc<dyn MonitorStorage>),
        None,
    );
    mgr.sync_to_writer(ALICE, store(DST).await).await.unwrap();
    let asked = reader.offsets.lock().unwrap().clone();
    assert!(!asked.is_empty());
    for offsets in asked {
        assert_eq!(offsets, ENTITIES);
    }
}
