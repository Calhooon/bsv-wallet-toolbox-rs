//! Every refusal of a spend and of a signed transaction reads back as itself
//! from the text a server carries, alone, behind a prefix and with a tail.

use super::*;

fn spend(input: Option<u32>, why: SpendRefusal) -> Error {
    Error::SpendRefused {
        offset: 5,
        txid: "ab".repeat(32),
        input,
        why,
    }
}

fn read(text: &str) -> Error {
    refusal("processAction", text).unwrap_or_else(|| panic!("not read: {text}"))
}

#[test]
fn a_spend_refusal_reads_back_as_itself() {
    let limit = |of| ScriptResourceLimit::new(of, 100_000_000, 100_000_001);
    let judged = |cause| SpendRefusal::NotJudged { input: 2, cause };
    let whys = [
        SpendRefusal::Resource(limit(ScriptResource::Stack)),
        SpendRefusal::Resource(limit(ScriptResource::AltStack)),
        SpendRefusal::Resource(limit(ScriptResource::ElementSize)),
        SpendRefusal::Resource(limit(ScriptResource::Work)),
        SpendRefusal::Resource(limit(ScriptResource::Work).with_work_spent(7)),
        judged(NotJudgedCause::WorkBudgetExceeded {
            input: 2,
            budget: 1 << 31,
            work_done: 9,
        }),
        judged(NotJudgedCause::TransactionWorkBudgetExceeded {
            input: 2,
            limit: 1 << 31,
            total: 1 << 32,
        }),
        judged(NotJudgedCause::StreamWorkBudgetExceeded {
            input: 2,
            limit: 1 << 31,
            total: 1 << 32,
        }),
        judged(NotJudgedCause::PreGenesisCoin {
            height: 5,
            genesis_height: 620_538,
        }),
        judged(NotJudgedCause::PreGenesisSpend {
            height: 5,
            genesis_height: 620_538,
        }),
        judged(NotJudgedCause::TipHeightOverflow { tip: u32::MAX }),
        judged(NotJudgedCause::SourceHeightOverflow { height: u64::MAX }),
        judged(NotJudgedCause::CoinEraUnsettled {
            floor: 620_538,
            spend_height: 943_816,
        }),
        judged(NotJudgedCause::Confiscation),
        SpendRefusal::Script("The signature must use SIGHASH_FORKID.".to_string()),
    ];
    for why in whys {
        for input in [Some(2), None] {
            let text = spend(input, why.clone()).to_string();
            for wire in [text.clone(), format!("WERR_X: storage: {text}")] {
                let Error::SpendRefused {
                    offset: 5,
                    txid,
                    input: named,
                    why: read_why,
                } = read(&wire)
                else {
                    panic!("{wire}")
                };
                assert_eq!((txid, named), ("ab".repeat(32), input));
                assert_eq!(read_why, why, "{wire}");
            }
        }
    }
}

#[test]
fn a_decline_with_a_tail_is_still_a_decline() {
    let why = SpendRefusal::Resource(ScriptResourceLimit::new(ScriptResource::Stack, 10, 11));
    let text = format!("{}. Transaction aborted.", spend(Some(0), why));
    let Error::SpendRefused { why, .. } = read(&text) else {
        panic!("{text}")
    };
    assert!(why.is_decline());
}

/// A cause of a later version is not read as a script verdict.
#[test]
fn an_unknown_not_judged_cause_is_not_a_verdict() {
    let text = format!(
        "spend refused at offset 5, input 0 of {}: input 0 not judged: a cause of tomorrow.",
        "ab".repeat(32)
    );
    assert!(refusal("processAction", &text).is_none());
}

#[test]
fn a_transaction_refusal_is_read_from_process_action_alone() {
    for says in TRANSACTION_REFUSALS {
        for wire in [
            says.to_string(),
            format!("Validation error: {says}"),
            format!("WERR_INTERNAL: Validation error: {says}"),
        ] {
            assert!(
                matches!(read(&wire), Error::TransactionRefused(text) if text == says),
                "{wire}"
            );
            assert!(refusal("internalizeAction", &wire).is_none());
        }
    }
}

#[test]
fn what_judged_nothing_is_not_read_as_a_refusal() {
    for text in [
        "wallet busy: Store busy: sqlite code 5",
        "An internal error has occurred.",
        "Entity not found: Transaction with id reference=abc",
        "Validation error: transaction with reference (abc) has no inputBEEF. This suggests the transaction may have already been processed. Try with (is_new_tx = false)",
        "Invalid transaction status: transaction with reference (abc) is not in a valid status for processing (status: nosend)",
        "txid mismatch: aa != bb",
        "a note that a txid mismatch: provided",
    ] {
        assert!(refusal("processAction", text).is_none(), "{text}");
    }
}
