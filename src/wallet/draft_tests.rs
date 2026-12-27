//! `build_unsigned_transaction` on drafts made by hand: what a draft may
//! differ in from the request, and the limits on the rest of it.

use super::{build_unsigned_transaction, Built, WalletOptions};
use crate::storage::{
    StorageCreateActionResult, StorageCreateTransactionInput, StorageCreateTransactionOutput,
    StorageProvidedBy,
};
use crate::{DraftRefusal, Error};
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{CreateActionArgs, CreateActionOutput, ProtoWallet};

const COIN: u64 = 10_000;
const PAID: u64 = 1_000;

fn root() -> PrivateKey {
    PrivateKey::from_bytes(&[9; 32]).unwrap()
}

fn request() -> CreateActionArgs {
    CreateActionArgs {
        description: "a payment".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: vec![0x51],
            satoshis: PAID,
            output_description: "the payment".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: None,
    }
}

fn output(vout: u32, satoshis: u64, change: bool) -> StorageCreateTransactionOutput {
    StorageCreateTransactionOutput {
        vout,
        satoshis,
        locking_script: if change { "" } else { "51" }.to_string(),
        provided_by: match change {
            true => StorageProvidedBy::Storage,
            false => StorageProvidedBy::You,
        },
        purpose: change.then(|| "change".to_string()),
        derivation_suffix: change.then(|| format!("suffix{vout}")),
        ..Default::default()
    }
}

/// A transaction that pays `values`, one output each, to a script of the
/// wallet's.
pub(super) fn source(values: &[u64]) -> Transaction {
    let mut source = Transaction::new();
    let mut input = TransactionInput::new(crate::tid(&"cd".repeat(32)), 0);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    source.inputs_mut().push(input);
    for value in values {
        source.outputs_mut().push(TransactionOutput {
            satoshis: Some(*value),
            locking_script: LockingScript::from_hex("76a914").unwrap(),
            change: false,
        });
    }
    source
}

/// Coins of the wallet's that hold `values`, each an output of one source
/// transaction whose bytes are beside it.
pub(super) fn coins(values: &[u64]) -> Vec<StorageCreateTransactionInput> {
    let source = source(values);
    let spends = |(vout, value): (usize, &u64)| StorageCreateTransactionInput {
        vin: vout as u32,
        source_txid: source.id(),
        source_vout: vout as u32,
        source_satoshis: *value,
        source_transaction: Some(source.to_binary()),
        unlocking_script_length: 107,
        provided_by: StorageProvidedBy::Storage,
        input_type: "P2PKH".to_string(),
        ..Default::default()
    };
    values.iter().enumerate().map(spends).collect()
}

/// One coin of the wallet's, the payment, and `change` outputs that leave
/// `fee`.
fn draft(fee: u64, change: u32) -> StorageCreateActionResult {
    let mut outputs = vec![output(0, PAID, false)];
    let left = COIN - PAID - fee;
    for i in 0..change {
        let satoshis = if i == 0 {
            left - u64::from(change - 1)
        } else {
            1
        };
        outputs.push(output(1 + i, satoshis, true));
    }
    StorageCreateActionResult {
        inputs: coins(&[COIN]),
        outputs,
        derivation_prefix: "prefix".to_string(),
        version: 1,
        reference: "cmVmZXJlbmNl".to_string(),
        ..Default::default()
    }
}

fn build(draft: &StorageCreateActionResult, request: &CreateActionArgs) -> crate::Result<Built> {
    build_under(draft, request, &WalletOptions::default())
}

fn build_under(
    draft: &StorageCreateActionResult,
    request: &CreateActionArgs,
    options: &WalletOptions,
) -> crate::Result<Built> {
    let keys = ProtoWallet::new(Some(root()));
    build_unsigned_transaction(draft, Some(keys.key_deriver()), request, options)
}

fn refusal(draft: &StorageCreateActionResult, request: &CreateActionArgs) -> String {
    match build(draft, request) {
        Err(error) => error.to_string(),
        Ok(_) => panic!("the draft was built"),
    }
}

#[test]
fn the_version_and_the_lock_time_are_the_requests() {
    build(&draft(21, 1), &request()).unwrap();
    let mut asked = request();
    (asked.version, asked.lock_time) = (Some(2), Some(850_000));
    let mut answered = draft(21, 1);
    assert!(refusal(&answered, &asked).contains("the version 1 is not the request's 2"));
    answered.version = 2;
    assert!(refusal(&answered, &asked).contains("the lock time 0 is not the request's 850000"));
    answered.lock_time = 850_000;
    build(&answered, &asked).unwrap();
}

/// 202 bytes: 101 satoshis at 500 a thousand bytes, and 100 more.
#[test]
fn a_fee_is_taken_up_to_the_limit_and_refused_above_it() {
    build(&draft(201, 1), &request()).unwrap();
    let says = refusal(&draft(202, 1), &request());
    assert!(
        says.contains("the fee 202 is above the limit 201 for 202 bytes"),
        "{says}"
    );
}

#[test]
fn a_negative_fee_is_refused() {
    let mut answered = draft(0, 1);
    build(&answered, &request()).unwrap();
    answered.outputs[1].satoshis += 1;
    let says = refusal(&answered, &request());
    assert!(
        says.contains("the outputs' 10001 satoshis are above the inputs' 10000"),
        "{says}"
    );
}

#[test]
fn amounts_that_do_not_sum_are_refused() {
    let mut answered = draft(21, 2);
    answered.outputs[1].satoshis = u64::MAX;
    assert!(refusal(&answered, &request()).contains("its amounts do not sum"));
    let mut answered = draft(21, 1);
    answered.inputs = coins(&[2_100_000_000_000_000; 8_785]);
    let says = refusal(&answered, &request());
    assert!(says.contains("its amounts do not sum"), "{says}");
}

/// A longer unlocking script than the wallet's own signature takes adds
/// nothing to the limit.
#[test]
fn an_unlocking_length_the_wallet_does_not_write_does_not_raise_the_limit() {
    let mut answered = draft(8_000, 1);
    answered.inputs[0].unlocking_script_length = 100_000;
    let says = refusal(&answered, &request());
    assert!(
        says.contains("the fee 8000 is above the limit 201 for 202 bytes"),
        "{says}"
    );
}

#[test]
fn change_outputs_are_taken_up_to_the_limit_and_refused_above_it() {
    build(&draft(5_000, 1_000), &request()).unwrap();
    let says = refusal(&draft(5_000, 1_001), &request());
    assert!(
        says.contains("1001 change outputs are above max_change_outputs 1000"),
        "{says}"
    );
}

/// Many small coins pay: no count of inputs is refused.
#[test]
fn a_draft_of_a_thousand_inputs_is_built() {
    let mut answered = draft(0, 1);
    answered.inputs = coins(&[20; 1_000]);
    answered.outputs[1].satoshis = 1_000 * 20 - PAID - 15_000;
    build(&answered, &request()).unwrap();
}

/// The host's three limits are the ones that hold.
#[test]
fn the_limits_are_the_hosts() {
    let options = WalletOptions {
        max_fee_rate: 1_000,
        max_fee_extra: 7,
        max_change_outputs: 1,
        ..Default::default()
    };
    // 202 bytes at a satoshi a byte, and 7.
    build_under(&draft(209, 1), &request(), &options).unwrap();
    for (fee, change, says) in [
        (210, 1, "the fee 210 is above the limit 209 for 202 bytes"),
        (100, 2, "2 change outputs are above max_change_outputs 1"),
    ] {
        let refused = build_under(&draft(fee, change), &request(), &options);
        assert!(refused.unwrap_err().to_string().contains(says));
    }
}

#[test]
fn every_refusal_is_read_back_from_its_message() {
    for why in [
        DraftRefusal::Version {
            draft: 2,
            request: 1,
        },
        DraftRefusal::LockTime {
            draft: u32::MAX,
            request: 0,
        },
        DraftRefusal::InputNumber { vin: 7 },
        DraftRefusal::OutputNumber { vout: 8 },
        DraftRefusal::Input { vin: 3 },
        DraftRefusal::SpentTwice { vin: 2 },
        DraftRefusal::OutputOrder { vout: 9 },
        DraftRefusal::Source {
            vin: 4,
            txid: crate::tid(&"0123456789abcdef".repeat(4)),
            vout: 56,
        },
        DraftRefusal::Amounts,
        DraftRefusal::Overspent {
            outputs: u64::MAX,
            inputs: 5,
        },
        DraftRefusal::Fee {
            fee: 1_240,
            limit: 196,
            size: 191,
        },
        DraftRefusal::ChangeOutputs {
            count: 13,
            limit: 12,
        },
    ] {
        for held in [None, Some("cmVmMTIz".to_string())] {
            let message = Error::DraftRefused { why, held }.to_string();
            assert_eq!(DraftRefusal::from_message(&message), Some(why), "{message}");
        }
    }
    for other in ["", "Draft refused: ", "Draft refused: 1 of 2; no", "a fee"] {
        assert_eq!(DraftRefusal::from_message(other), None);
    }
}
