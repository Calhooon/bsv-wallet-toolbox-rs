//! The refusals of a spend and of a signed transaction, read back from the
//! text a storage server carries (#980). A JSON-RPC error has a class at most,
//! and one class covers both the refusal that ends an action and those that
//! judged nothing, so the client reads which it was from this crate's own
//! sentences, whatever name, code or prefix a server puts around them.

use super::Error;
use bsv_rs::script::{NotJudgedCause, ScriptResource, ScriptResourceLimit};
use bsv_rs::transaction::beef_stream::SpendRefusal;

/// How a refusal of the signed transaction itself begins: this crate's store
/// (`sqlx/process_action.rs`), then the reference's `processAction`
/// (`processAction.ts:444,447,495` at ts-stack 4d0ea63c8).
const TRANSACTION_REFUSALS: [&str; 10] = [
    "txid mismatch: provided ",
    "raw_tx is not one whole transaction: ",
    "a script is not inside raw_tx",
    "a transaction of exactly 64 bytes cannot be created",
    "Output vout ",
    "Locking script mismatch at vout ",
    "The rawTx parameter must be the transaction of its action: ",
    "Parsing serialized transaction failed.",
    "Hash of serialized transaction doesn't match expected txid",
    "Transaction did not include an output to cover service fee.",
];

/// The refusal `text` carries: a spend's from any method, the signed
/// transaction's from `processAction` alone. `None` for every other text.
pub(crate) fn refusal(method: &str, text: &str) -> Option<Error> {
    match text.find("spend refused at offset ") {
        Some(at) => spend_refused(&text[at..]),
        None if method == "processAction" => transaction_refused(text),
        None => None,
    }
}

fn transaction_refused(text: &str) -> Option<Error> {
    let starts = std::iter::once(0).chain(text.match_indices(": ").map(|(at, sep)| at + sep.len()));
    starts
        .map(|at| &text[at..])
        .find(|rest| {
            TRANSACTION_REFUSALS
                .iter()
                .any(|says| rest.starts_with(says))
        })
        .map(|rest| Error::TransactionRefused(rest.to_string()))
}

/// `Error::SpendRefused` from its own Display.
fn spend_refused(text: &str) -> Option<Error> {
    let rest = text.strip_prefix("spend refused at offset ")?;
    let (offset, rest) = rest.split_once(", input ")?;
    let (input, rest) = rest.split_once(" of ")?;
    let (txid, reason) = rest.split_once(": ")?;
    if txid.len() != 64 || !txid.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(Error::SpendRefused {
        offset: offset.parse().ok()?,
        txid: txid.to_string(),
        input: match input {
            "none" => None,
            input => Some(input.parse().ok()?),
        },
        why: reason_of(reason)?,
    })
}

/// The reason: a budget's or a not-judged cause typed, any other as its text.
/// A not-judged cause this version cannot name is `None`, never a verdict.
fn reason_of(text: &str) -> Option<SpendRefusal> {
    if let Some((input, cause)) = text
        .strip_prefix("input ")
        .and_then(|rest| rest.split_once(" not judged: "))
    {
        let input = input.parse().ok()?;
        let cause = not_judged(input, cause)?;
        return Some(SpendRefusal::NotJudged { input, cause });
    }
    Some(match resource(text) {
        Some(limit) => SpendRefusal::Resource(limit),
        None => SpendRefusal::Script(text.to_string()),
    })
}

/// The numbers of a sentence, in order.
fn numbers(text: &str) -> impl Iterator<Item = u64> + '_ {
    text.split(|c: char| !c.is_ascii_digit())
        .filter_map(|digits| digits.parse().ok())
}

/// The limit whose own sentence `text` begins with. The usage it met is not
/// in the sentence: read as one past the limit.
fn resource(text: &str) -> Option<ScriptResourceLimit> {
    let mut numbers = numbers(text);
    let one = numbers.next()?;
    let two = numbers.next().unwrap_or(one);
    let limit = |of, limit: u64| ScriptResourceLimit::new(of, limit, limit.saturating_add(1));
    [
        limit(ScriptResource::Stack, one),
        limit(ScriptResource::AltStack, one),
        limit(ScriptResource::ElementSize, one),
        limit(ScriptResource::Work, two).with_work_spent(one),
        limit(ScriptResource::Work, one),
    ]
    .into_iter()
    .find(|limit| text.starts_with(&limit.to_string()))
}

/// The cause whose own sentence `text` begins with.
fn not_judged(input: u32, text: &str) -> Option<NotJudgedCause> {
    // The one sentence with no number in it.
    if text.starts_with(&NotJudgedCause::Confiscation.to_string()) {
        return Some(NotJudgedCause::Confiscation);
    }
    let mut numbers = numbers(text);
    let one = numbers.next()?;
    let two = numbers.next().unwrap_or(one);
    let mut causes = vec![
        NotJudgedCause::WorkBudgetExceeded {
            input,
            budget: one,
            work_done: two,
        },
        NotJudgedCause::TransactionWorkBudgetExceeded {
            input,
            limit: one,
            total: two,
        },
        NotJudgedCause::StreamWorkBudgetExceeded {
            input,
            limit: one,
            total: two,
        },
        NotJudgedCause::SourceHeightOverflow { height: one },
    ];
    if let (Ok(height), Ok(genesis_height)) = (u32::try_from(one), u32::try_from(two)) {
        causes.extend([
            NotJudgedCause::PreGenesisCoin {
                height,
                genesis_height,
            },
            NotJudgedCause::PreGenesisSpend {
                height,
                genesis_height,
            },
            NotJudgedCause::TipHeightOverflow { tip: height },
            NotJudgedCause::CoinEraUnsettled {
                floor: height,
                spend_height: genesis_height,
            },
        ]);
    }
    causes
        .into_iter()
        .find(|cause| text.starts_with(&cause.to_string()))
}

#[cfg(test)]
#[path = "from_wire_tests.rs"]
mod tests;
