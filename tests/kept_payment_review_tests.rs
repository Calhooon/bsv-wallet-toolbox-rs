//! A payment made `noSend` and kept, and a second action that names a coin it
//! spends: the review names the payment by its txid, and carries its bytes
//! where they have left the wallet, so after a `sendWith` of it. Beside it,
//! what every other door answers of the same kept payment.
//!
//! The real `Wallet` over an in-memory `StorageSqlx`, the real signer, a mock
//! broadcaster; nothing touches the network.

#![cfg(feature = "sqlite")]

#[path = "common/sendwith_seed.rs"]
mod seed;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::Beef;
use bsv_rs::wallet::{
    AbortActionArgs, BasketInsertion, CreateActionArgs, CreateActionInput, CreateActionOptions,
    CreateActionOutput, InternalizeActionArgs, InternalizeActionResult, InternalizeOutput,
    Outpoint, ReviewActionResult, ReviewActionResultStatus, SignActionArgs, SignActionSpend,
    WalletInterface,
};
use bsv_rs::Txid;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::{AuthId, Error, StorageSqlx, Wallet, WalletStorageWriter};

const ORIGIN: &str = "test.local";
const SIK: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const PAYEE: &str = "76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac";

/// A wallet of `coins` change coins that has posted `coin`, an output of its
/// own in a basket that a script of one byte unlocks.
struct Scene {
    wallet: Wallet<StorageSqlx, MockWalletServices>,
    auth: AuthId,
    coin: Txid,
}

fn output(script: Vec<u8>, satoshis: u64, basket: Option<&str>) -> CreateActionOutput {
    CreateActionOutput {
        locking_script: script,
        satoshis,
        output_description: "an output of the test".to_string(),
        basket: basket.map(str::to_string),
        custom_instructions: None,
        tags: None,
    }
}

fn action(
    coin: Option<Txid>,
    outputs: Option<Vec<CreateActionOutput>>,
    options: CreateActionOptions,
) -> CreateActionArgs {
    CreateActionArgs {
        description: "an action of the test".to_string(),
        input_beef: None,
        inputs: coin.map(|txid| {
            vec![CreateActionInput {
                outpoint: Outpoint::new(txid, 0),
                input_description: "the coin in the basket".to_string(),
                unlocking_script: Some(vec![0x51]),
                unlocking_script_length: None,
                sequence_number: None,
            }]
        }),
        outputs,
        lock_time: None,
        version: None,
        labels: None,
        options: Some(CreateActionOptions {
            randomize_outputs: Some(false),
            accept_delayed_broadcast: Some(false),
            ..options
        }),
    }
}

fn pay(coin: Option<Txid>, options: CreateActionOptions) -> CreateActionArgs {
    let payee = output(hex::decode(PAYEE).unwrap(), 5_000, None);
    action(coin, Some(vec![payee]), options)
}

fn no_send() -> CreateActionOptions {
    CreateActionOptions {
        no_send: Some(true),
        ..Default::default()
    }
}

fn sending(txid: Txid) -> CreateActionOptions {
    CreateActionOptions {
        send_with: Some(vec![txid]),
        ..Default::default()
    }
}

async fn scene(coins: u32) -> Scene {
    let storage = StorageSqlx::in_memory().await.unwrap();
    storage.migrate("kept-payment", SIK).await.unwrap();
    storage.make_available().await.unwrap();
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    let (user, _) = storage.find_or_insert_user(&identity).await.unwrap();
    seed::seed_coins(&storage, &root, user.user_id, coins, 100_000).await;
    let services = MockWalletServices::builder().post_beef_success().build();
    let wallet = Wallet::new(Some(root), storage, services).await.unwrap();
    let coin = output(vec![0x61], 1_000, Some("tokens"));
    let made = wallet
        .create_action(
            action(None, Some(vec![coin]), CreateActionOptions::default()),
            Some(ORIGIN),
        )
        .await
        .unwrap();
    Scene {
        wallet,
        auth: AuthId::with_user_id(identity, user.user_id),
        coin: made.txid.unwrap(),
    }
}

impl Scene {
    /// The payment that spends the coin, signed and kept: its txid and AtomicBEEF.
    async fn keep(&self) -> (Txid, Vec<u8>) {
        let made = self
            .wallet
            .create_action(pay(Some(self.coin), no_send()), Some(ORIGIN))
            .await
            .unwrap();
        let txid = made.txid.unwrap();
        let mut beef = Beef::from_binary(&made.beef.unwrap()).unwrap();
        (txid, beef.to_binary_atomic(txid).unwrap())
    }

    /// A second action that names the coin is refused with one review.
    async fn review(&self) -> ReviewActionResult {
        let refused = self
            .wallet
            .create_action(pay(Some(self.coin), no_send()), Some(ORIGIN))
            .await
            .unwrap_err();
        let bsv_rs::Error::WalletReviewActions(mut refusal) = refused else {
            panic!("expected a review, got {refused:?}");
        };
        assert_eq!(refusal.review_action_results.len(), 1);
        refusal.review_action_results.remove(0)
    }

    /// The review names `payment` and carries a BEEF of its txid alone.
    async fn names_alone(&self, payment: Txid) {
        let review = self.review().await;
        assert_eq!(review.status, ReviewActionResultStatus::DoubleSpend);
        assert_eq!(review.competing_txs, Some(vec![payment]));
        let beef = Beef::from_binary(&review.competing_beef.unwrap()).unwrap();
        assert_eq!(beef.txs().len(), 1);
        assert!(beef.find_txid(payment).unwrap().is_txid_only());
    }

    /// `internalizeAction` of the wallet's own payment, into a basket.
    async fn internalize(&self, tx: Vec<u8>) -> bsv_rs::Result<InternalizeActionResult> {
        self.wallet
            .internalize_action(
                InternalizeActionArgs {
                    tx,
                    outputs: vec![InternalizeOutput {
                        output_index: 0,
                        protocol: "basket insertion".to_string(),
                        payment_remittance: None,
                        insertion_remittance: Some(BasketInsertion {
                            basket: "kept".to_string(),
                            custom_instructions: None,
                            tags: None,
                        }),
                    }],
                    description: "the kept payment".to_string(),
                    labels: None,
                    seek_permission: None,
                },
                Some(ORIGIN),
            )
            .await
    }

    /// The change coin that `txid` spends.
    async fn change_spent_by(&self, txid: Txid) -> i64 {
        sqlx::query_scalar(
            "SELECT o.output_id FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by \
             WHERE t.txid = ? AND o.change = 1",
        )
        .bind(txid.to_string())
        .fetch_one(self.wallet.storage().pool())
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn a_review_carries_a_kept_payments_bytes_once_they_have_left() {
    let s = scene(1).await;
    let (payment, _) = s.keep().await;

    s.names_alone(payment).await;

    // Sent by its txid: the same review now carries it and what it spends.
    s.wallet
        .create_action(action(None, None, sending(payment)), Some(ORIGIN))
        .await
        .unwrap();
    let review = s.review().await;
    assert_eq!(review.competing_txs, Some(vec![payment]));
    let mut beef = Beef::from_binary(&review.competing_beef.unwrap()).unwrap();
    assert!(beef.find_txid(payment).unwrap().raw_tx().is_some());
    assert!(beef.find_txid(s.coin).unwrap().raw_tx().is_some());
    assert!(beef.verify_valid(false).valid);
}

/// The maker's own `internalizeAction` moves the payment to `unproven` and
/// posts nothing: that status is no record of the bytes having left.
#[tokio::test]
async fn a_review_reads_no_leaving_from_the_makers_own_internalize() {
    let s = scene(1).await;
    let (payment, tx) = s.keep().await;
    let posts = s.wallet.services().call_count("post_beef");
    assert!(s.internalize(tx).await.unwrap().accepted);
    assert_eq!(s.wallet.services().call_count("post_beef"), posts);
    let status: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(payment.to_string())
        .fetch_one(s.wallet.storage().pool())
        .await
        .unwrap();
    assert_eq!(status, "unproven");
    s.names_alone(payment).await;
}

/// What the other doors answer of a kept payment, or of a coin it spends.
#[tokio::test]
async fn the_other_doors_answer_a_kept_payment_as_before() {
    // The must-spend list and the pick, offered the change it spends.
    let s = scene(1).await;
    let (payment, tx) = s.keep().await;
    let change = s.change_spent_by(payment).await;
    let store = s.wallet.storage();
    let named = store
        .create_action_offering(&s.auth, pay(None, no_send()), &[change], &[change])
        .await
        .unwrap_err();
    println!("DOOR must-spend: {named}");
    assert!(
        matches!(&named, Error::ValidationError(text) if text.ends_with("is spent or reserved"))
    );
    let picked = store
        .create_action_offering(&s.auth, pay(None, no_send()), &[change], &[])
        .await
        .unwrap_err();
    println!("DOOR pick: {picked}");
    assert!(matches!(picked, Error::InsufficientFunds { .. }));

    // `internalizeAction` of the payment's own bytes.
    let taken = s.internalize(tx).await;
    println!("DOOR internalizeAction: {taken:?}");
    assert!(taken.unwrap().accepted);

    // `sendWith`.
    let s = scene(1).await;
    let (payment, _) = s.keep().await;
    let sent = s
        .wallet
        .create_action(action(None, None, sending(payment)), Some(ORIGIN))
        .await
        .unwrap();
    let words = sent.send_with_results.unwrap();
    println!("DOOR sendWith: {} {:?}", words.len(), words[0].status);
    assert_eq!((words.len(), words[0].txid), (1, payment));
    assert_eq!(format!("{:?}", words[0].status), "Unproven");

    // `abortAction`.
    let s = scene(1).await;
    let (payment, _) = s.keep().await;
    let ended = s
        .wallet
        .abort_action(
            AbortActionArgs {
                reference: payment.to_string(),
            },
            Some(ORIGIN),
        )
        .await;
    println!("DOOR abortAction: {ended:?}");
    assert!(ended.unwrap().aborted);

    // `signAction` of an action whose bytes spend the coin the payment took:
    // the coin's row is freed by hand between the two.
    let s = scene(2).await;
    let mut unsigned = pay(
        Some(s.coin),
        CreateActionOptions {
            sign_and_process: Some(false),
            ..no_send()
        },
    );
    let input = &mut unsigned.inputs.as_mut().unwrap()[0];
    (input.unlocking_script, input.unlocking_script_length) = (None, Some(1));
    let open = s
        .wallet
        .create_action(unsigned, Some(ORIGIN))
        .await
        .unwrap()
        .signable_transaction
        .unwrap();
    sqlx::query("UPDATE outputs SET spent_by = NULL, spendable = 1 WHERE txid = ? AND vout = 0")
        .bind(s.coin.to_string())
        .execute(s.wallet.storage().writer())
        .await
        .unwrap();
    let (payment, _) = s.keep().await;
    let refused = s
        .wallet
        .sign_action(
            SignActionArgs {
                spends: std::collections::HashMap::from([(
                    0,
                    SignActionSpend {
                        unlocking_script: vec![0x51],
                        sequence_number: None,
                    },
                )]),
                reference: bsv_rs::primitives::to_base64(&open.reference),
                options: None,
            },
            Some(ORIGIN),
        )
        .await
        .unwrap_err()
        .to_string();
    println!("DOOR signAction: {refused}");
    assert!(refused.contains("is spent by another action of this wallet (reference "));
    assert!(!refused.contains(&payment.to_string()));
}
