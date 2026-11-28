//! Can this line's `createAction` (with `signAndProcess` true and false,
//! the latter then `signAction`) assemble a transaction that serializes to
//! exactly 64 bytes with no change? An empty unlocking script is refused
//! as an argument on both roads (create: not a hex string, or a length
//! that is not positive; signAction: not a valid script), so the shape of
//! an empty unlock and a four-byte output is never assembled. A one-byte
//! unlock and a three-byte output is assembled on both roads, and the
//! process step refuses it by name, so nothing is stored or posted.
//!
//! Real SQLite storage, a mock broadcaster and tracker; nothing is sent.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;

use std::collections::HashMap;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{Beef, MerklePath, Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput, SignActionArgs,
    SignActionSpend, WalletInterface,
};

/// The process step's refusal of a 64-byte transaction, as the wallet
/// answers it.
const REFUSED: &str = "wallet error: Process action failed: Validation error: a transaction \
of exactly 64 bytes cannot be created: a merkle path can never complete it. Transaction \
aborted and UTXOs released.";

/// A proven parent whose output 0 of `sats` is locked by `OP_DROP OP_TRUE`, and its
/// BEEF.
fn parent(sats: u64) -> (Transaction, Vec<u8>) {
    let mut input = TransactionInput::new(bsv_rs::Txid::from_hex(&"11".repeat(32)).unwrap(), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    let mut parent = Transaction::new();
    parent.inputs_mut().push(input);
    parent.outputs_mut().push(TransactionOutput {
        satoshis: Some(sats),
        locking_script: LockingScript::from_hex("7551").unwrap(),
        change: false,
    });
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_coinbase_txid(
        parent.txid(),
        ProtocolEra::MAINNET_GENESIS_HEIGHT + 101,
    ));
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    (parent.clone(), beef.to_binary().unwrap())
}

/// The action's arguments: `unlock` the caller's unlocking script (else
/// its length, one byte), `lock` the output's script.
fn args(
    parent: &Transaction,
    beef: Vec<u8>,
    out_sats: u64,
    sign_and_process: bool,
    unlock: Option<Vec<u8>>,
    lock: &str,
) -> CreateActionArgs {
    CreateActionArgs {
        description: "a sixty-four byte attempt".to_string(),
        input_beef: Some(beef),
        inputs: Some(vec![CreateActionInput {
            outpoint: serde_json::from_value(serde_json::json!(format!("{}.0", parent.id())))
                .unwrap(),
            input_description: "the caller's coin".to_string(),
            unlocking_script_length: unlock.is_none().then_some(1),
            unlocking_script: unlock,
            sequence_number: None,
        }]),
        outputs: Some(vec![CreateActionOutput {
            locking_script: hex::decode(lock).unwrap(),
            satoshis: out_sats,
            output_description: "four bytes".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: Some(CreateActionOptions {
            sign_and_process: Some(sign_and_process),
            no_send: Some(true),
            ..CreateActionOptions::default()
        }),
    }
}

/// One road: `unlock` the script given at create (`signAndProcess`) or at
/// `signAction`, `lock` the output's script; the two make 64 bytes with no
/// change.
async fn road(sign_and_process: bool, unlock: Vec<u8>, lock: &str) -> String {
    let root = PrivateKey::random();
    let wallet = common::wallet("sixty-four-create", &root, &"00".repeat(32)).await;
    let (parent, beef) = parent(1_000);
    let mut answers = Vec::new();
    for out_sats in [1_000u64, 994, 993] {
        let made = wallet
            .create_action(
                args(
                    &parent,
                    beef.clone(),
                    out_sats,
                    sign_and_process,
                    sign_and_process.then(|| unlock.clone()),
                    lock,
                ),
                Some("test.local"),
            )
            .await;
        let answer = match made {
            Err(e) => format!("create: {e}"),
            Ok(made) if sign_and_process => {
                let len = made.tx.as_ref().map(|tx| {
                    Transaction::from_atomic_beef(tx)
                        .or_else(|_| Transaction::from_binary(tx))
                        .map(|t| t.to_binary().len())
                });
                format!("created, signed length {len:?}")
            }
            Ok(made) => {
                let signable = made.signable_transaction.expect("a signable transaction");
                let mut spends = HashMap::new();
                spends.insert(
                    0,
                    SignActionSpend {
                        unlocking_script: unlock.clone(),
                        sequence_number: None,
                    },
                );
                let signed = wallet
                    .sign_action(
                        SignActionArgs {
                            spends,
                            reference: to_base64(&signable.reference),
                            options: None,
                        },
                        Some("test.local"),
                    )
                    .await;
                match signed {
                    Err(e) => format!("signAction: {e}"),
                    Ok(s) => format!("signed {:?}", s.txid.map(|t| t.to_string())),
                }
            }
        };
        answers.push(format!("out {out_sats}: {answer}"));
    }
    answers.join(" | ")
}

#[tokio::test]
async fn sign_and_process_true() {
    let answer = road(true, vec![0x51], "516161").await;
    println!("CELL item7 signAndProcess true, unlock 51, lock 3 bytes: {answer}");
    assert!(
        answer.ends_with(&format!("out 993: create: {REFUSED}")),
        "{answer}"
    );
    let answer = road(true, Vec::new(), "51616161").await;
    println!("CELL item7 signAndProcess true, empty unlock, lock 4 bytes: {answer}");
    assert!(
        answer.ends_with("out 993: create: Validation error: The unlockingScript parameter must be hexadecimal string."),
        "{answer}"
    );
}

#[tokio::test]
async fn sign_and_process_false_then_sign_action() {
    let answer = road(false, Vec::new(), "51616161").await;
    println!("CELL item7 signAndProcess false, empty unlock, lock 4 bytes: {answer}");
    assert!(
        answer.ends_with("out 993: signAction: Validation error: The inputs[0].unlockScript parameter must be valid."),
        "{answer}"
    );
    let answer = road(false, vec![0x51], "516161").await;
    println!("CELL item7 signAndProcess false, unlock 51, lock 3 bytes: {answer}");
    assert!(
        answer.ends_with(&format!("out 993: signAction: {REFUSED}")),
        "{answer}"
    );
}
