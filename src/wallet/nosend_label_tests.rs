//! The BRC-177 `nosend` module at the `WalletInterface` boundary (#312,
//! ruling 19.1 (a')). The reference routes any `p nosend ` label to
//! `createNoSendExpiryAction` (ts-stack@edf6e03 `Wallet.ts:1162-1165`), which
//! refuses on a store without the capability (`createNoSendExpiryAction.ts:201-203`).
//! In the port the create validator refuses it (`create_args.rs`, run by the
//! wallet before storage and by the storage door, #416), ahead of any storage
//! write; the wallet hands it to the caller as `WalletRefusal`, the action
//! unwritten.

use super::busy_door_tests::{fund_tagged, own_lock, store_snapshot, wallet};
use super::*;
use crate::services::mock::MockWalletServices;
use crate::StorageSqlx;
use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, CreateActionOutput};
use bsv_rs::WalletRefusalClass;

fn expiry_payment(label: &str) -> CreateActionArgs {
    CreateActionArgs {
        description: "a BRC-177 label test".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: hex::decode("76a914dbc0a7c84983c5bf199b7b2d41b3acf0408ee5aa88ac")
                .unwrap(),
            satoshis: 1_000,
            output_description: "a payment".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: Some(vec![label.to_string()]),
        options: Some(CreateActionOptions {
            no_send: Some(true),
            ..Default::default()
        }),
    }
}

/// `create_action` refuses `label` with `text` and the store is unchanged.
async fn assert_refused(label: &str, expected_class: WalletRefusalClass, text: &str) {
    let (_dir, wallet) = wallet().await;
    fund_tagged(&wallet, &own_lock(&wallet), 0).await;
    let before = store_snapshot(&wallet).await;

    let result = wallet
        .create_action(expiry_payment(label), Some("nosend.example.com"))
        .await;
    let error = result.expect_err("the action must be refused");
    assert_eq!(error.to_string(), text, "{label}");
    assert!(matches!(error, bsv_rs::Error::WalletRefusal { class, .. } if class == expected_class));
    assert_eq!(store_snapshot(&wallet).await, before, "{label}");
}

#[tokio::test]
async fn nosend_expiry_label_is_refused_through_wallet_interface() {
    assert_refused(
        "p nosend expiry seconds 300",
        WalletRefusalClass::InvalidOperation,
        "Invalid operation: Active storage does not support BRC-177 noSend expiry",
    )
    .await;
}

#[tokio::test]
async fn label_outside_the_prefix_still_creates_through_wallet_interface() {
    let (_dir, wallet) = wallet().await;
    fund_tagged(&wallet, &own_lock(&wallet), 0).await;

    wallet
        .create_action(expiry_payment("p nosendx"), Some("nosend.example.com"))
        .await
        .unwrap();
}

/// The originator of the internalize fixture.
const ORIGIN: &str = "nosend.example.com";

/// A one-input, one-output transaction spending `outpoint`'s output 0 to
/// `lock` (hex).
fn spend_to(outpoint: String, satoshis: u64, lock: &str) -> bsv_rs::transaction::Transaction {
    use bsv_rs::script::{LockingScript, UnlockingScript};
    use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(&outpoint).unwrap(), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    tx.inputs_mut().push(input);
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(satoshis),
        locking_script: LockingScript::from_hex(lock).unwrap(),
        change: false,
    });
    tx
}

/// An `AtomicBEEF` whose subject pays `lock` (hex) and whose parent is
/// proven by a coinbase-shaped BUMP.
fn atomic_beef_paying(lock: &str) -> Vec<u8> {
    atomic_beef_paying_at(lock, 100_001)
}

/// [`atomic_beef_paying`] with the parent's BUMP at `height`.
pub(super) fn atomic_beef_paying_at(lock: &str, height: u32) -> Vec<u8> {
    use bsv_rs::transaction::{Beef, MerklePath};

    let parent = spend_to("11".repeat(32), 20_000, "7551");
    let parent_txid = parent.id();
    let child = spend_to(parent_txid.clone(), 10_000, lock);
    let txid = child.id();
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(
        bsv_rs::Txid::from_hex(&parent_txid).unwrap(),
        height,
    ));
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    beef.merge_transaction(child);
    beef.to_binary_atomic(bsv_rs::Txid::from_hex(&txid).unwrap())
        .unwrap()
}

/// A basket insertion of an output locked by `7551` (`OP_DROP OP_1`),
/// carrying `label`.
fn insertion(label: &str) -> InternalizeActionArgs {
    insertion_labelled(&[label])
}

fn insertion_labelled(labels: &[&str]) -> InternalizeActionArgs {
    use bsv_rs::wallet::{BasketInsertion, InternalizeOutput};

    InternalizeActionArgs {
        tx: atomic_beef_paying("7551"),
        outputs: vec![InternalizeOutput {
            output_index: 0,
            protocol: "basket insertion".to_string(),
            payment_remittance: None,
            insertion_remittance: Some(BasketInsertion {
                basket: "nosend".to_string(),
                custom_instructions: None,
                tags: None,
            }),
        }],
        description: "a BRC-177 label test".to_string(),
        labels: Some(labels.iter().map(ToString::to_string).collect()),
        seek_permission: None,
    }
}

/// The internalize door (#357): the reference refuses the label on
/// internalizeAction (ts-stack@edf6e03 `Wallet.ts:1248-1250`); the port's
/// storage door refuses it ahead of any write, and the wallet hands the
/// reference's text to the caller as `WalletRefusal`.
#[tokio::test]
async fn nosend_label_is_refused_on_internalize_through_wallet_interface() {
    let (_dir, wallet) = wallet().await;
    let before = store_snapshot(&wallet).await;

    let result = wallet
        .internalize_action(insertion("p nosend expiry seconds 300"), Some(ORIGIN))
        .await;
    match result {
        Err(error @ bsv_rs::Error::WalletRefusal { class: WalletRefusalClass::InvalidParameter, .. }) => assert_eq!(
            error.to_string(),
            "Validation error: The labels parameter must be BRC-177 noSend expiry labels only on outgoing createAction requests"
        ),
        Err(other) => panic!("refused with another error: {other:?}"),
        Ok(_) => panic!("the action was internalized"),
    }
    assert_eq!(store_snapshot(&wallet).await, before);
}

/// The label grammar answers ahead of the capability refusal (#359,
/// `Wallet.ts:1163`; `brc177NoSendExpiry.ts:96-98`).
#[tokio::test]
async fn nosend_batch_label_is_refused_with_the_grammar_text_through_wallet_interface() {
    assert_refused(
        "p nosend batch",
        WalletRefusalClass::InvalidParameter,
        "Validation error: The labels parameter must be exactly one BRC-177 noSend expiry label",
    )
    .await;
}

/// `internalize_action` refuses `args` with `text` and the store is unchanged.
async fn assert_internalize_refused(
    wallet: &Wallet<StorageSqlx, MockWalletServices>,
    args: InternalizeActionArgs,
    expected_class: WalletRefusalClass,
    text: &str,
) {
    let before = store_snapshot(wallet).await;
    let error = wallet
        .internalize_action(args, Some(ORIGIN))
        .await
        .unwrap_err();
    match error {
        bsv_rs::Error::WalletRefusal { class, message } => {
            assert_eq!(class, expected_class);
            assert_eq!(message, text);
        }
        other => panic!("refused with another error: {other:?}"),
    }
    assert_eq!(store_snapshot(wallet).await, before);
}

/// #365 pair (a): validateLabel (ts-stack@edf6e03 validationHelpers.ts:1054,
/// 385-387, 409-417) answers ahead of the BRC-177 refusal (Wallet.ts:1248-1250).
#[tokio::test]
async fn over_long_label_answers_ahead_of_the_nosend_refusal_through_wallet_interface() {
    let (_dir, wallet) = wallet().await;
    let long = "a".repeat(301);
    assert_internalize_refused(
        &wallet,
        insertion_labelled(&["p nosend expiry seconds 300", &long]),
        WalletRefusalClass::InvalidParameter,
        "Validation error: The label parameter must be no more than 300 length.",
    )
    .await;
}

/// #380: validateStringLength(args.description, 'description', 5, 2000)
/// (ts-stack@edf6e03 validationHelpers.ts:1053) answers ahead of the labels
/// (1054); the wallet serves the store's text.
#[tokio::test]
async fn short_description_answers_ahead_of_an_over_long_label_through_wallet_interface() {
    let (_dir, wallet) = wallet().await;
    let long = "a".repeat(301);
    let mut args = insertion_labelled(&[&long]);
    args.description = "abcd".to_string();
    assert_internalize_refused(
        &wallet,
        args,
        WalletRefusalClass::InvalidParameter,
        "Validation error: The description parameter must be at least 5 length.",
    )
    .await;
}

/// The insertion fixture made a wallet payment, its remittance `prefix`,
/// `suffix` and `sender` as given.
fn payment_of(prefix: &str, suffix: &str, sender: &str) -> InternalizeActionArgs {
    let mut args = insertion_labelled(&[]);
    let output = &mut args.outputs[0];
    output.protocol = "wallet payment".to_string();
    output.insertion_remittance = None;
    output.payment_remittance = Some(bsv_rs::wallet::WalletPayment {
        derivation_prefix: prefix.to_string(),
        derivation_suffix: suffix.to_string(),
        sender_identity_key: sender.to_string(),
    });
    args
}

const PAYMENT_SENDER: &str = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";

/// ts-stack@edf6e03 signer/methods/internalizeAction.ts:57-58.
#[tokio::test]
async fn internalize_output_index_is_an_invalid_parameter_without_writes() {
    let (_dir, wallet) = wallet().await;
    let mut args = payment_of("cHJlZml4", "c3VmZml4", PAYMENT_SENDER);
    args.outputs[0].output_index = 1;
    assert_internalize_refused(
        &wallet,
        args,
        WalletRefusalClass::InvalidParameter,
        "output_index 1 exceeds transaction output count 1",
    )
    .await;
}

/// #377, #376: the shared validator refuses an empty derivationPrefix or
/// derivationSuffix ahead of the script comparison with validateBase64String's
/// text (ts-stack@edf6e03 validationHelpers.ts:439-441,
/// 490-491, called at 918-919), the prefix ahead of the suffix.
#[tokio::test]
async fn empty_derivation_answers_the_base64_text_through_wallet_interface() {
    let (_dir, wallet) = wallet().await;
    for (prefix, suffix) in [("", ""), ("test_prefix", "c3VmZml4")] {
        assert_internalize_refused(
            &wallet,
            payment_of(prefix, suffix, PAYMENT_SENDER),
            WalletRefusalClass::InvalidParameter,
            "Validation error: The derivationPrefix parameter must be valid base64 string",
        )
        .await;
    }
    assert_internalize_refused(
        &wallet,
        payment_of("cHJlZml4", "", PAYMENT_SENDER),
        WalletRefusalClass::InvalidParameter,
        "Validation error: The derivationSuffix parameter must be valid base64 string",
    )
    .await;
}

/// #377: on the fixture's `7551` output, which the wallet's derivation check
/// skips (not P2PKH), the door's validateWalletPayment texts are served
/// (validationHelpers.ts:914-923).
#[tokio::test]
async fn door_payment_texts_are_served_through_wallet_interface() {
    let (_dir, wallet) = wallet().await;
    assert_internalize_refused(
        &wallet,
        payment_of("cHJlZml4", "sender_key", "sender_key"),
        WalletRefusalClass::InvalidParameter,
        "Validation error: The derivationSuffix parameter must be valid base64 string",
    )
    .await;
    assert_internalize_refused(
        &wallet,
        payment_of("cHJlZml4", "c3VmZml4", "sender_key"),
        WalletRefusalClass::InvalidParameter,
        "Validation error: The senderIdentityKey parameter must be hexadecimal string.",
    )
    .await;
}

/// The payment fixture on a P2PKH output paying the wallet's own key for
/// counterparty self under `cHJlZml4 c3VmZml4`, its sender as given.
fn own_payment(
    wallet: &Wallet<StorageSqlx, MockWalletServices>,
    sender: &str,
) -> InternalizeActionArgs {
    let mut args = payment_of("cHJlZml4", "c3VmZml4", sender);
    args.tx = atomic_beef_paying(&hex::encode(own_lock(wallet)));
    args
}

/// #376: invalid and empty senders meet the same argument refusal before
/// derivation, for either P2PKH script (validationHelpers.ts:525-528).
#[tokio::test]
async fn invalid_sender_on_p2pkh_answers_the_argument_text_through_wallet_interface() {
    let (_dir, wallet) = wallet().await;
    let own = hex::encode(own_lock(&wallet));
    let other = format!("76a914{}88ac", "00".repeat(20));
    for (sender, lock) in [
        ("sender_key", own.as_str()),
        ("", own.as_str()),
        ("", other.as_str()),
    ] {
        let mut args = payment_of("cHJlZml4", "c3VmZml4", sender);
        args.tx = atomic_beef_paying(lock);
        assert_internalize_refused(
            &wallet,
            args,
            WalletRefusalClass::InvalidParameter,
            "Validation error: The senderIdentityKey parameter must be hexadecimal string.",
        )
        .await;
    }
}

/// The wallet's BRC-29 key under `cHJlZml4 c3VmZml4` for `PAYMENT_SENDER`.
fn derived_for_sender(wallet: &Wallet<StorageSqlx, MockWalletServices>) -> PublicKey {
    use bsv_rs::wallet::{Counterparty, KeyDeriverApi, Protocol, SecurityLevel};
    wallet
        .proto_wallet
        .key_deriver()
        .derive_public_key(
            &Protocol::new(SecurityLevel::Counterparty, "3241645161d8"),
            "cHJlZml4 c3VmZml4",
            &Counterparty::Other(PublicKey::from_hex(PAYMENT_SENDER).unwrap()),
            true,
        )
        .unwrap()
}

/// #453: a valid sender padded with whitespace is the validated sender the
/// reference derives from (ts-stack@edf6e03 signer/methods/internalizeAction.ts:86
/// reads `vargs.outputs` at 56, validateHexString trimmed and lowercased it at
/// validationHelpers.ts:524, 533). The P2PKH output is locked to the key the
/// unpadded sender derives, so the padded payment's derivation is the
/// unpadded one's; the payment is accepted and stored under the validated
/// sender. Before #453 it was refused with `Invalid sender_identity_key:
/// invalid hex string: Invalid character ' ' at position 0`.
#[tokio::test]
async fn padded_sender_on_p2pkh_derives_from_the_validated_sender() {
    let (_dir, wallet) = wallet().await;
    wallet
        .storage()
        .set_services(std::sync::Arc::new(MockWalletServices::new()));
    let derived = derived_for_sender(&wallet);
    let lock = format!("76a914{}88ac", hex::encode(derived.hash160()));
    let mut args = payment_of(
        "cHJlZml4",
        "c3VmZml4",
        &format!(" {} ", PAYMENT_SENDER.to_uppercase()),
    );
    let genesis = bsv_rs::script::ProtocolEra::MAINNET_GENESIS_HEIGHT;
    args.tx = atomic_beef_paying_at(&lock, genesis + 1);
    let result = wallet
        .internalize_action(args, Some(ORIGIN))
        .await
        .expect("the padded sender's payment is accepted");
    assert!(result.accepted);
    let (stored,): (Option<String>,) = sqlx::query_as(
        "SELECT sender_identity_key FROM outputs WHERE locking_script = ? AND change = 1",
    )
    .bind(hex::decode(&lock).unwrap())
    .fetch_one(wallet.storage().pool())
    .await
    .unwrap();
    assert_eq!(stored.as_deref(), Some(PAYMENT_SENDER));
}

/// #371: a wallet payment with no paymentRemittance, and a basket insertion
/// with no insertionRemittance, answer the door's `output remittance` text
/// (ts-stack@edf6e03 validationHelpers.ts:972, 975) through the wallet.
#[tokio::test]
async fn missing_remittance_answers_the_door_text_through_wallet_interface() {
    let (_dir, wallet) = wallet().await;
    let mut args = payment_of("cHJlZml4", "c3VmZml4", PAYMENT_SENDER);
    args.outputs[0].payment_remittance = None;
    assert_internalize_refused(
        &wallet,
        args,
        WalletRefusalClass::InvalidParameter,
        "Validation error: The output remittance parameter must be only paymentRemittance for wallet payment",
    )
    .await;
    let mut args = insertion_labelled(&[]);
    args.outputs[0].insertion_remittance = None;
    assert_internalize_refused(
        &wallet,
        args,
        WalletRefusalClass::InvalidParameter,
        "Validation error: The output remittance parameter must be only insertionRemittance for basket insertion",
    )
    .await;
}

/// #376: argument validation precedes the BRC-29 script comparison.
#[tokio::test]
async fn nosend_refusal_precedes_bad_derivation_through_wallet_interface() {
    let (_dir, wallet) = wallet().await;
    let mut args = own_payment(&wallet, PAYMENT_SENDER);
    args.labels = Some(vec!["p nosend expiry seconds 300".to_string()]);
    assert_internalize_refused(
        &wallet,
        args,
        WalletRefusalClass::InvalidParameter,
        "Validation error: The labels parameter must be BRC-177 noSend expiry labels only on outgoing createAction requests",
    )
    .await;
}

/// #376: the labels array bound precedes the BRC-29 script comparison.
#[tokio::test]
async fn labels_bound_precedes_bad_derivation_through_wallet_interface() {
    let (_dir, wallet) = wallet().await;
    let mut args = own_payment(&wallet, PAYMENT_SENDER);
    args.labels = Some(vec!["label".to_string(); 100_001]);
    assert_internalize_refused(
        &wallet,
        args,
        WalletRefusalClass::InvalidParameter,
        "Validation error: The labels parameter must be an array of at most 100000 items",
    )
    .await;
}

/// Valid arguments still reach the BRC-29 comparison after validation.
#[tokio::test]
async fn valid_args_still_refuse_bad_derivation_through_wallet_interface() {
    let (_dir, wallet) = wallet().await;
    let args = own_payment(&wallet, PAYMENT_SENDER);
    let derived = derived_for_sender(&wallet);
    let text = format!(
        "Derivation mismatch for output 0: derived {} != script {}",
        hex::encode(derived.hash160()),
        hex::encode(&own_lock(&wallet)[3..23]),
    );
    assert_internalize_refused(&wallet, args, WalletRefusalClass::InvalidParameter, &text).await;
}
