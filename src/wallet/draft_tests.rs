//! `build_unsigned_transaction` on drafts made by hand: what a draft may
//! differ in from the request, and the limits on the rest of it.

use super::{build_unsigned_transaction, Built, WalletOptions};
use crate::storage::{
    StorageCreateActionResult, StorageCreateTransactionInput, StorageCreateTransactionOutput,
    StorageProvidedBy,
};
use crate::{DraftRefusal, Error, OutputMark};
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionInput, CreateActionOutput, Outpoint, ProtoWallet,
};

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

/// A draft that leaves `miner` for the miner and holds, beside the payment
/// and the change, the storage's fees of `fees`.
fn with_fees(miner: u64, fees: &[u64]) -> StorageCreateActionResult {
    let mut answered = draft(miner + fees.iter().sum::<u64>(), 1);
    for (vout, fee) in (2..).zip(fees) {
        answered.outputs.push(StorageCreateTransactionOutput {
            provided_by: StorageProvidedBy::Storage,
            purpose: Some("storage-commission".to_string()),
            ..output(vout, *fee, false)
        });
    }
    answered
}

fn why(draft: &StorageCreateActionResult, limit: Option<u64>) -> Option<DraftRefusal> {
    let options = WalletOptions {
        max_server_fee: limit,
        ..Default::default()
    };
    match build_under(draft, &request(), &options) {
        Ok(_) => None,
        Err(Error::DraftRefused { why, .. }) => Some(why),
        Err(other) => panic!("not a refused draft: {other}"),
    }
}

/// The storage's fee is taken once in a draft and up to the host's limit;
/// with no limit none is.
#[test]
fn the_storages_fee_is_taken_once_up_to_the_hosts_limit() {
    let refused = |vout, satoshis, mark, limit| {
        Some(DraftRefusal::AddedOutput {
            vout,
            satoshis,
            mark,
            limit,
        })
    };
    let fee = OutputMark::ServerFee;
    for (limit, says) in [
        (None, refused(2, 700, fee, None)),
        (Some(699), refused(2, 700, fee, Some(699))),
        (Some(700), None),
        (Some(u64::MAX), None),
    ] {
        assert_eq!(why(&with_fees(21, &[700]), limit), says, "{limit:?}");
    }
    let second = refused(3, 1, OutputMark::SecondServerFee, Some(700));
    assert_eq!(why(&with_fees(21, &[700, 1]), Some(700)), second);
}

/// The miner's fee is held to its own limit beside the storage's: neither
/// makes room for the other.
#[test]
fn the_storages_fee_is_no_part_of_the_miners() {
    // 212 bytes at 500 a thousand, and 100 more.
    assert_eq!(why(&with_fees(206, &[700]), Some(700)), None);
    let above = DraftRefusal::Fee {
        fee: 207,
        limit: 206,
        size: 212,
    };
    assert_eq!(why(&with_fees(207, &[700]), Some(700)), Some(above));
}

/// A transaction wholly the caller's own keeps the fee it gives the miner
/// only while the store adds nothing: with a server fee it is held to the
/// limit.
#[test]
fn the_callers_own_transaction_has_a_limit_once_a_server_fee_is_added() {
    let coin = &coins(&[COIN])[0];
    let mut asked = request();
    asked.inputs = Some(vec![CreateActionInput {
        outpoint: Outpoint {
            txid: crate::tid(&coin.source_txid),
            vout: 0,
        },
        input_description: "the caller's own".to_string(),
        unlocking_script: Some(vec![0; 107]),
        unlocking_script_length: None,
        sequence_number: None,
    }]);
    let options = WalletOptions {
        max_server_fee: Some(700),
        ..Default::default()
    };
    let mut answered = draft(5_000, 1);
    answered.outputs.truncate(1);
    build_under(&answered, &asked, &options).unwrap();
    let mut fee = with_fees(0, &[700]).outputs.remove(2);
    fee.vout = 1;
    answered.outputs.push(fee);
    let refused = build_under(&answered, &asked, &options).unwrap_err();
    let says = refused.to_string();
    assert!(says.contains("the fee 8300 is above the limit"), "{says}");
}

/// Only the storage's own mark is one: any other added output is refused
/// whatever the limit, by what it is marked as.
#[test]
fn an_added_output_without_the_storages_mark_is_refused_under_any_limit() {
    type Case = (OutputMark, fn(&mut StorageCreateTransactionOutput));
    let cases: [Case; 7] = [
        (OutputMark::Other, |o| o.purpose = None),
        (OutputMark::Other, |o| {
            o.purpose = Some("service".to_string());
        }),
        (OutputMark::Other, |o| {
            o.provided_by = StorageProvidedBy::You;
        }),
        (OutputMark::Other, |o| o.locking_script.clear()),
        (OutputMark::Change, |o| {
            o.purpose = Some("change".to_string());
        }),
        (OutputMark::Change, |o| {
            o.derivation_suffix = Some("suffix".to_string());
        }),
        (OutputMark::Other, |o| {
            o.locking_script = "not hexadecimal".to_string();
        }),
    ];
    for (case, (mark, change)) in cases.into_iter().enumerate() {
        let mut answered = with_fees(21, &[700]);
        change(&mut answered.outputs[2]);
        let refused = DraftRefusal::AddedOutput {
            vout: 2,
            satoshis: 700,
            mark,
            limit: Some(u64::MAX),
        };
        assert_eq!(why(&answered, Some(u64::MAX)), Some(refused), "case {case}");
    }
}

#[test]
fn every_refusal_is_read_back_from_its_message() {
    let marks = [
        OutputMark::ServerFee,
        OutputMark::SecondServerFee,
        OutputMark::Change,
        OutputMark::Other,
    ];
    let limits = [None, Some(0), Some(u64::MAX)];
    let added = marks.into_iter().flat_map(|mark| {
        limits.map(|limit| DraftRefusal::AddedOutput {
            vout: 6,
            satoshis: 1_500,
            mark,
            limit,
        })
    });
    let others = [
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
        DraftRefusal::MissingOutputs {
            missing: 1,
            asked: 3,
        },
    ];
    for why in others.into_iter().chain(added) {
        for held in [None, Some("cmVmMTIz".to_string())] {
            let message = Error::DraftRefused { why, held }.to_string();
            assert_eq!(DraftRefusal::from_message(&message), Some(why), "{message}");
        }
    }
    for other in ["", "Draft refused: ", "Draft refused: 1 of 2; no", "a fee"] {
        assert_eq!(DraftRefusal::from_message(other), None);
    }
}
