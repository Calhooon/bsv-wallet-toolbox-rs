//! The take recorded by the wallet's own post (the held word, DECISIONS
//! 29.1): `process_action`'s success arm moves every row of the txid that
//! is neither `failed` nor `completed` to `unproven` and records the take in
//! the same write, each accepting instance's name with `accepted`, as the
//! internalize door and send-waiting record theirs, a host's own
//! `WalletServices` recording nothing.
//!
//! Real SQLite storage, a mock broadcaster and tracker; nothing is sent.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, CreateActionOutput, WalletInterface};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageWriter};

const PREFIX: &str = "b3duLXBvc3Q=";
const ORIGIN: &str = "test.local";

#[tokio::test]
async fn the_wallets_own_post_records_its_take() {
    // A pays C from a coin A received.
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("own-post", &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    let root_a = PrivateKey::random();
    let root_c = PrivateKey::random();
    // A host's services that accept every post and record nothing.
    let wallet_a = Wallet::new(
        Some(root_a.clone()),
        store.clone(),
        MockWalletServices::new(),
    )
    .await
    .unwrap();

    // A receives a payment its post takes, then spends it to C.
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root_a, &sender, PREFIX, "ZnVuZA==");
    let (funding, _) =
        common::beef_paying(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let answer = wallet_a
        .internalize_action(
            common::args(
                funding.clone(),
                common::payment(&sender, PREFIX, "ZnVuZA=="),
            ),
            Some(ORIGIN),
        )
        .await;
    assert_eq!(common::answer_word(answer, "A's funding"), "accepted");
    let a_key = root_a.public_key();
    let c_key = common::derived_key(&root_c, &a_key, PREFIX, "cGF5");
    let made = wallet_a
        .create_action(
            CreateActionArgs {
                description: "A pays C".to_string(),
                input_beef: None,
                inputs: None,
                outputs: Some(vec![CreateActionOutput {
                    locking_script: common::p2pkh_bytes(&c_key),
                    satoshis: 1_000,
                    output_description: "a payment to C".to_string(),
                    basket: None,
                    custom_instructions: None,
                    tags: None,
                }]),
                lock_time: None,
                version: None,
                labels: Some(vec!["underReceivedRule".to_string()]),
                options: Some(CreateActionOptions {
                    accept_delayed_broadcast: Some(false),
                    ..Default::default()
                }),
            },
            Some(ORIGIN),
        )
        .await
        .expect("A's own action, posted and accepted");
    let own = made.txid.expect("txid").to_string();
    let recorded: Vec<(String, String)> =
        sqlx::query_as("SELECT provider, status FROM broadcast_seen WHERE txid = ?")
            .bind(&own)
            .fetch_all(store.pool())
            .await
            .unwrap();

    println!("A's own post recorded {recorded:?}");
    assert_eq!(
        recorded,
        vec![("MockProvider".to_string(), "accepted".to_string())],
        "the take of A's own post, recorded in its write"
    );
}
