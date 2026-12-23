//! The work budget (bsv-rs #472, the keeper's word on #487): 2^31 units per
//! input at the doors and the signer, and 2^31 per transaction at the doors,
//! bsv-rs's `WorkBudget` (#519, #527) charged by bsv-rs's rule. The witnesses
//! lower both through the test seam (`live_word::WORK_OVERRIDE`); no test
//! could exhaust 2^31.

use super::*;
use crate::storage::sqlx::beef_verification::{
    self, live_word::WORK_OVERRIDE, VerificationHeaders,
};
use bsv_rs::script::NotJudgedCause;
use bsv_rs::transaction::beef_stream::Verdict;
use bsv_rs::transaction::{MockChainTracker, WorkBudget};

/// The budget `(per input, per transaction)` as bsv-rs's one type.
fn budget((per_input, per_transaction): (u64, u64)) -> WorkBudget {
    WorkBudget::new()
        .with_per_input(Some(per_input))
        .with_per_transaction(Some(per_transaction))
}

/// Runs `f` under `budget`.
fn with_budget<T>(budget: WorkBudget, f: impl FnOnce() -> T) -> T {
    WORK_OVERRIDE.with(|cell| cell.set(Some(budget)));
    let out = f();
    WORK_OVERRIDE.with(|cell| cell.set(None));
    out
}

/// Runs `f` under the budgets `(per input, per transaction)`.
fn with_work<T>(budgets: (u64, u64), f: impl FnOnce() -> T) -> T {
    with_budget(budget(budgets), f)
}

/// A P2PKH coin with `count` outputs, proven at Genesis, and a spend of all
/// of them, each input signed ALL|FORKID.
fn p2pkh_spends(count: u32) -> (Transaction, Transaction) {
    let key = PrivateKey::random();
    let hash = bsv_rs::primitives::hash160(&key.public_key().to_compressed());
    let lock = [&[0x76, 0xa9, 0x14][..], &hash[..], &[0x88, 0xac][..]].concat();
    let mut parent = source(&lock);
    *parent.outputs_mut() = vec![parent.outputs()[0].clone(); count as usize];
    let mut child = spend(&parent, 0, None);
    for vout in 1..count {
        child
            .inputs_mut()
            .push(TransactionInput::new(crate::tid(&parent.id()), vout));
    }
    let unsigned = child.to_binary();
    for vin in 0..count as usize {
        let script = P2PKH::unlock(&key, SignOutputs::All, false)
            .sign(&SigningContext::new(
                &unsigned,
                vin,
                SATOSHIS,
                &Script::from_binary(&lock).unwrap(),
            ))
            .unwrap();
        child.inputs_mut()[vin].unlocking_script = Some(script);
    }
    (parent, child)
}

/// `proven_frame`'s bytes and tracker, and its headers' snapshot.
fn frame(
    parent: &Transaction,
    child: &Transaction,
) -> (Vec<u8>, MockChainTracker, VerificationHeaders) {
    let (mut beef, tracker) = proven_frame(parent, child);
    let headers = VerificationHeaders {
        tip: Some(tip()),
        roots: beef_roots(&beef).into_iter().collect(),
    };
    (beef.to_binary().unwrap(), tracker, headers)
}

/// The live door's word pass over `child` with its proven `parent`.
fn word_pass(parent: &Transaction, child: &Transaction) -> Result<()> {
    let (bytes, _, headers) = frame(parent, child);
    beef_verification::live_word::verify(&bytes, &headers, "main", None)
}

/// The door's whole verification, the structure pass ahead of the word pass.
async fn door(parent: &Transaction, child: &Transaction) -> Result<()> {
    let (bytes, tracker, headers) = frame(parent, child);
    let roots: Vec<_> = headers.roots.into_iter().collect();
    beef_verification::verify_beef_spends_with_verifier(&bytes, &roots, &tracker, "main", None)
        .await
}

/// The cause of a not-judged refusal at `input`.
fn work_cause(result: Result<()>, input: u32) -> NotJudgedCause {
    match result.unwrap_err() {
        Error::SpendRefused {
            input: Some(at),
            why:
                SpendRefusal::NotJudged {
                    input: index,
                    cause,
                },
            ..
        } if at == input && index == input => {
            eprintln!("input {input} not judged: {cause}");
            cause
        }
        other => panic!("expected input {input} not judged, got {other:?}"),
    }
}

/// The signer SKIPS an input past its budget (#461 as amended): a fork-ID-less
/// signature it refuses under the budget passes when the budget stops the judgement.
#[test]
fn the_signer_skips_an_input_past_its_work_budget() {
    let (parent, child) = p2pkh_spend(0x01);
    assert!(matches!(
        judge(&child, &parent, Some(GENESIS)),
        Err(Error::SpendRefused {
            why: SpendRefusal::Script(_),
            ..
        })
    ));
    with_work((3, 3), || judge(&child, &parent, Some(GENESIS))).unwrap();
}

/// The signer keeps the per-input bound alone: two inputs whose sum passes a
/// per-transaction bound are both judged and pass.
#[test]
fn the_signer_has_no_transaction_total() {
    let (parent, child) = p2pkh_spends(2);
    with_work((u64::MAX, 600), || judge(&child, &parent, Some(GENESIS))).unwrap();
}

/// The doors REFUSE the same input, not judged, never invalid.
#[test]
fn the_word_pass_refuses_an_input_past_its_work_budget() {
    let (parent, child) = p2pkh_spends(1);
    word_pass(&parent, &child).unwrap();
    let cause = work_cause(with_work((3, u64::MAX), || word_pass(&parent, &child)), 0);
    assert!(matches!(
        cause,
        NotJudgedCause::WorkBudgetExceeded {
            input: 0,
            budget: 3,
            work_done
        } if work_done <= 3
    ));
}

/// The door's structure pass runs no script, so it carries no budget: the
/// word pass alone refuses the input past its per-input budget, and the door
/// answers that refusal (the keeper's word of 2026-10-30, structure-only).
#[tokio::test]
async fn the_door_refuses_an_input_past_its_work_budget() {
    let (parent, child) = p2pkh_spends(1);
    door(&parent, &child).await.unwrap();
    // The override is the test thread's; the door's synchronous passes run
    // on it under the current-thread runtime.
    WORK_OVERRIDE.with(|cell| cell.set(Some(budget((3, u64::MAX)))));
    let result = door(&parent, &child).await;
    WORK_OVERRIDE.with(|cell| cell.set(None));
    let cause = work_cause(result, 0);
    assert!(matches!(
        cause,
        NotJudgedCause::WorkBudgetExceeded { budget: 3, .. }
    ));
}

/// The doors bound the transaction's total with bsv-rs's per-transaction
/// budget and cause (#519): the input whose charge carries the total past the
/// bound is not judged, `TransactionWorkBudgetExceeded` naming it, the bound
/// and the total including its whole charge. At bsv-rs 0.10,
/// whose budget also charges the bytes written onto either stack, the pair's
/// inputs spend 677 and 491 units at most (1,165 to 1,168 together over 400
/// signings), so 900 admits one and not two; at 0.9 they spent 497 and 311,
/// and the bound was 600.
/// Before the beta.5 re-pin the port's own sum answered `WorkBudgetExceeded`
/// with the total as its budget, the crossing input run under what was left;
/// since the beta.6 re-pin the charge is bsv-rs's `WorkBudget::charge` (#567).
#[test]
fn the_word_pass_bounds_the_transactions_total_work() {
    let (parent, child) = p2pkh_spends(2);
    with_work((u64::MAX, 1_200), || word_pass(&parent, &child)).unwrap();
    let result = with_work((u64::MAX, 900), || word_pass(&parent, &child));
    let text = result.as_ref().unwrap_err().to_string();
    match work_cause(result, 1) {
        NotJudgedCause::TransactionWorkBudgetExceeded {
            input: 1,
            limit: 900,
            total,
        } => {
            assert!((901..=1_200).contains(&total), "{total}");
            assert!(
                text.contains(&format!(
                    "exceeded transaction work budget 900 units after {total} units of work."
                )),
                "{text}"
            );
        }
        other => panic!("expected the total's refusal, got {other:?}"),
    }
}

/// bsv-rs's rule with a transaction bound alone: the inputs run unbounded and
/// are charged, the crossing input named (`WorkBudget::input_limit`'s rule).
#[test]
fn a_transaction_bound_alone_still_charges_each_input() {
    let (parent, child) = p2pkh_spends(2);
    let only_total = WorkBudget::new().with_per_transaction(Some(900));
    let cause = work_cause(with_budget(only_total, || word_pass(&parent, &child)), 1);
    let NotJudgedCause::TransactionWorkBudgetExceeded { input, limit, .. } = cause else {
        panic!("expected the total's refusal, got {cause:?}");
    };
    assert_eq!((input, limit), (1, 900));
}

#[cfg(test)]
#[path = "structure_pass_tests.rs"]
mod structure_pass;
