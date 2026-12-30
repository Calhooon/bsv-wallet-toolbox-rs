//! THE VERDICT ASKED WITHOUT THE ABORT IS THE ABORT'S OWN ANSWER (#1094): held
//! at every abort of every test, in a test build and in the integration
//! tests' (`bench-support`) alone. `abort_on` asks a reader with its write
//! open and nothing written, so both read one state of the store, and hands
//! what each answered here.

use super::*;

/// Is `error` a refusal of the abort, not a store that could not be read or
/// written?
fn is_refusal(error: &Error) -> bool {
    use bsv_rs::Error::{AbortAccepted, WalletRefusal};
    matches!(
        error,
        Error::InvalidTransactionStatus(_)
            | Error::SdkError(AbortAccepted(_) | WalletRefusal { .. })
    )
}

/// Are the two one refusal: its kind, and all it says?
fn one_refusal(one: &Error, other: &Error) -> bool {
    use bsv_rs::Error::{AbortAccepted, WalletRefusal};
    match (one, other) {
        (Error::InvalidTransactionStatus(one), Error::InvalidTransactionStatus(other)) => {
            one == other
        }
        (Error::SdkError(AbortAccepted(one)), Error::SdkError(AbortAccepted(other))) => {
            one == other
        }
        (
            Error::SdkError(WalletRefusal { class, message }),
            Error::SdkError(WalletRefusal {
                class: other_class,
                message: other_message,
            }),
        ) => (class, message) == (other_class, other_message),
        _ => false,
    }
}

/// Whether `asked`, what a reader was told, is what the abort then answered:
/// open and aborted, or one refusal, field for field. An abort that failed on
/// the store itself says nothing of the verdict.
pub(super) fn agree(asked: &Result<AbortVerdict>, answer: &Result<AbortActionResult>) -> bool {
    match (asked, answer) {
        (_, Err(error)) if !is_refusal(error) => true,
        (Ok(AbortVerdict::Open(..)), Ok(done)) => done.aborted,
        (Ok(AbortVerdict::Refused(asked, _)), Err(refused)) => one_refusal(asked, refused),
        _ => false,
    }
}

/// Fails the test where they do not agree. A post that was taken in flight
/// between the two reads is in memory alone, which no lock of the store
/// holds: then the reader, asked again, answers as the abort did.
pub(super) async fn the_answer_is(
    storage: &StorageSqlx,
    user_id: i64,
    reference: &str,
    asked: Result<AbortVerdict>,
    answer: &Result<AbortActionResult>,
) {
    if agree(&asked, answer) {
        return;
    }
    let again = abort_verdict(storage, user_id, reference).await;
    assert!(
        answer.is_err() && agree(&again, answer),
        "the verdict of {reference} is {asked:?}, then {again:?}; the abort answered {answer:?}"
    );
}
