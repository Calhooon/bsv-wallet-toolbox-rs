//! A payment received mined while its proof row is deferred (the proof
//! gate at 0: no monitor has processed a header), then spent: the bundle
//! the create door builds for the spend carries the payment's own path,
//! the one the store holds inside the payment's stored bundle, and ends
//! there (no parent of the payment rides). No proof row is held for the
//! payment, so the path is judged by the bytes beside it
//! (`proof_leaf::proven_by`).
//!
//! Real SQLite storage, a mock broadcaster and tracker; nothing is sent.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/insertion.rs"]
mod insertion;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::Beef;
use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, CreateActionOutput, WalletInterface};

use common::{args, other_lock, p2pkh_bytes};
use insertion::{TestWallet, PREFIX, SUFFIX};

/// A wallet of `root` that received a payment carrying its own path, the
/// proof gate left closed: the wallet, the payment's txid and its parent's.
async fn received_mined(root: &PrivateKey) -> (TestWallet, String, String) {
    let sender = PrivateKey::random().public_key();
    let derived = common::derived_key(root, &sender, PREFIX, SUFFIX);
    let lock = LockingScript::from_binary(&p2pkh_bytes(&derived)).unwrap();
    let (proven, txid) = common::proven_beef_paying(lock.clone());
    let parent = common::beef_paying_parts(lock).parent_txid;
    let wallet = insertion::wallet(root, &txid).await;
    let paid = wallet
        .internalize_action(
            args(proven, common::payment(&sender, PREFIX, SUFFIX)),
            Some("test.local"),
        )
        .await
        .expect("the payment is internalized");
    assert!(paid.accepted);
    (wallet, txid, parent)
}

fn tid(text: &str) -> bsv_rs::Txid {
    bsv_rs::Txid::from_hex(text).unwrap()
}

async fn count(wallet: &TestWallet, sql: &'static str, txid: &str) -> i64 {
    sqlx::query_scalar(sql)
        .bind(txid)
        .fetch_one(wallet.storage().pool())
        .await
        .unwrap()
}

fn spend_args(sign_and_process: bool) -> CreateActionArgs {
    CreateActionArgs {
        description: "a spend of the mined payment".to_string(),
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
        labels: Some(vec!["underReceivedRule".to_string()]),
        options: Some(CreateActionOptions {
            no_send: Some(true),
            sign_and_process: Some(sign_and_process),
            ..CreateActionOptions::default()
        }),
    }
}

/// The bundle the create door built for a spend: the BEEF the deferred
/// answer hands back to be signed.
async fn spend_bundle(wallet: &TestWallet) -> Beef {
    let made = wallet
        .create_action(spend_args(false), Some("test.local"))
        .await
        .expect("createAction");
    let signable = made.signable_transaction.expect("a signable transaction");
    Beef::from_binary(&signable.tx).expect("the door's bundle")
}

#[tokio::test]
async fn a_mined_payment_whose_proof_row_is_deferred_is_spent_with_its_path() {
    let (wallet, txid, parent) = received_mined(&PrivateKey::random()).await;
    assert_eq!(
        count(
            &wallet,
            "SELECT COUNT(*) FROM proven_txs WHERE txid = ?",
            &txid
        )
        .await,
        0,
        "the proof row is deferred"
    );
    let beef = spend_bundle(&wallet).await;
    let entry = beef.find_txid(tid(&txid)).expect("the payment rides");
    println!(
        "CELL deferred payment: path {} parent rides {}",
        entry.bump_index().is_some(),
        beef.find_txid(tid(&parent)).is_some()
    );
    assert!(entry.bump_index().is_some(), "the payment carries its path");
    assert!(
        beef.find_txid(tid(&parent)).is_none(),
        "the path ends the bundle: no parent rides"
    );
}
