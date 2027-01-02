//! WHERE A PAYMENT THE WALLET SENT STANDS, for a host that shows it to a
//! person (#1094): the state, the one thing its person may do, why no more,
//! and what each service said. One read transaction over the wallet's own
//! outgoing actions: no service is asked, nothing is written, nothing is
//! decided.
//!
//! WHAT THE PERSON MAY DO is asked, not worked out here. Of a live payment it
//! is the abort's own decision (`abort_action::abort_verdict_on`), which says
//! beside a refusal what closed it; who that is is worked out here, for the
//! reader alone (`held::closed_by_on`). Of an ended one a second payment is
//! safe on one ground alone: a checked proof beats it as the store reads now
//! (`held::beaten_for_good_on`). That the wallet never signed it is no such
//! ground: whether its caller named an input, and so can complete it alone,
//! is not on record.

use sqlx::SqliteConnection;

use super::abort_action::{
    abort_verdict_on, find_transaction, AbortVerdict, ClosedBy, TransactionRecord,
};
use super::abort_recovery::never_posted_on;
use super::end_record::EndCause;
use super::held::beaten_for_good_on;
use super::held_receipts::node_or_proof_condition;
use super::recovery_reads::end_of;
use super::StorageSqlx;
use crate::error::Result;
use crate::storage::{
    HeardKind, HeardWord, SentBecause, SentEnd, SentEndCause, SentMay, SentStanding, SentState,
    ServiceSaid,
};

/// Where the payment `of`, a reference or a txid, stands: of the row that an
/// abort of `of` finds. `None` where that is no payment the user made.
// Not a write: the pool's connections are `query_only`.
#[allow(clippy::disallowed_methods)]
pub(super) async fn standing_of(
    storage: &StorageSqlx,
    user_id: i64,
    of: &str,
) -> Result<Option<SentStanding>> {
    let mut read = storage.pool().begin().await?;
    let found = find_transaction(&mut read, user_id, of).await?;
    let standing = match found.filter(|tx| tx.is_outgoing) {
        Some(tx) => Some(standing_on(storage, &mut read, &tx).await?),
        None => None,
    };
    read.rollback().await?;
    Ok(standing)
}

async fn standing_on(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    tx: &TransactionRecord,
) -> Result<SentStanding> {
    let txid = tx.txid.as_deref().filter(|txid| !txid.is_empty());
    let services = match txid {
        Some(txid) => super::heard::said_on(conn, txid).await?,
        None => Vec::new(),
    };
    let (state, may, because) = match tx.status.as_str() {
        "completed" => {
            let nothing = Some(SentBecause::NothingToDo);
            (SentState::Mined, SentMay::Wait, nothing)
        }
        "failed" => ended_on(conn, tx, txid).await?,
        _ => {
            let state = live_state_on(storage, conn, tx, txid, &services).await?;
            match abort_verdict_on(storage, conn, tx, &tx.reference).await? {
                AbortVerdict::Open(..) => (state, SentMay::Abort, None),
                AbortVerdict::Refused(_, closed_by) => {
                    let because = why_closed_on(storage, conn, txid, &closed_by).await?;
                    (state, SentMay::Wait, because)
                }
            }
        }
    };
    Ok(SentStanding {
        reference: tx.reference.clone(),
        txid: txid.map(str::to_string),
        state,
        may,
        because,
        services,
    })
}

/// What closed the abort of the payment `txid`, for its person; none where it
/// is a status that this version does not know.
async fn why_closed_on(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    txid: Option<&str>,
    closed_by: &ClosedBy,
) -> Result<Option<SentBecause>> {
    Ok(match (closed_by, txid) {
        (ClosedBy::ItsStatus, _) => None,
        (ClosedBy::OutputSpent, _) => Some(SentBecause::OutputSpent),
        (ClosedBy::Held { held, carried }, Some(txid)) => {
            Some(storage.closed_by_on(conn, txid, held, *carried).await?)
        }
        (ClosedBy::NoTxid | ClosedBy::Held { .. }, _) => {
            Some(SentBecause::MayBeHeld { by: Vec::new() })
        }
    })
}

/// The state of a payment that has neither ended nor been mined.
async fn live_state_on(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    tx: &TransactionRecord,
    txid: Option<&str>,
    services: &[ServiceSaid],
) -> Result<SentState> {
    if tx.status == "unproven" {
        let (node, accepted) = match txid {
            Some(txid) => words_on_record(conn, txid).await?,
            None => (false, false),
        };
        let takes = services.iter().flat_map(|service| &service.last_take);
        let said = takes.map(|word| word.kind.takes()).max().unwrap_or(0);
        return Ok(if node || said > HeardKind::Taken.takes() {
            SentState::SeenByANode
        } else if accepted || said > 0 {
            SentState::Taken
        } else {
            SentState::Unclear
        });
    }
    if never_posted_on(conn, tx.transaction_id, txid).await? {
        return Ok(if tx.status == "sending" {
            SentState::Queued
        } else {
            SentState::NotSent
        });
    }
    let out = txid.is_some_and(|txid| storage.posts_in_flight.holds(txid));
    Ok(if out || services.iter().any(gave_a_clear_word) {
        SentState::Trying
    } else {
        SentState::Unclear
    })
}

/// Of `txid`: whether a node's word or a checked proof is on record, and
/// whether a broadcaster's own take is.
async fn words_on_record(conn: &mut SqliteConnection, txid: &str) -> Result<(bool, bool)> {
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {}, EXISTS (SELECT 1 FROM broadcast_seen \
         WHERE txid = t.txid AND status = 'accepted') FROM (SELECT ? AS txid) t",
        node_or_proof_condition("t.txid")
    )))
    .bind(txid)
    .fetch_one(conn)
    .await?)
}

/// Whether `service` ever refused the payment, took it, or missed an input.
fn gave_a_clear_word(service: &ServiceSaid) -> bool {
    let clear = |word: &HeardWord| {
        word.is_refusal() || word.kind.takes() > 0 || word.kind == HeardKind::MissingInputs
    };
    let words = [&service.last, &service.first_refusal, &service.last_take];
    words.into_iter().flatten().any(clear)
}

/// How a payment ended, and whether a second one is safe.
async fn ended_on(
    conn: &mut SqliteConnection,
    tx: &TransactionRecord,
    txid: Option<&str>,
) -> Result<(SentState, SentMay, Option<SentBecause>)> {
    let beaten = match txid {
        Some(txid) => beaten_for_good_on(conn, txid).await?,
        None => false,
    };
    let end = end_of(conn, tx.transaction_id).await?;
    let cause = end.as_ref().map_or(EndCause::NotKnown, |end| end.cause);
    let signed: bool = sqlx::query_scalar(
        "SELECT COALESCE(txid, '') <> '' OR COALESCE(length(raw_tx), 0) > 0 \
         FROM transactions WHERE transaction_id = ?",
    )
    .bind(tx.transaction_id)
    .fetch_one(&mut *conn)
    .await?;
    let because = if beaten {
        None
    } else if !signed {
        Some(SentBecause::NeverSigned)
    } else {
        Some(match cause {
            EndCause::AbortedByUser | EndCause::AgedOut | EndCause::Aborted => {
                SentBecause::BytesMayBeOut
            }
            _ => SentBecause::NotBeaten,
        })
    };
    let may = match because {
        None => SentMay::PayAgain,
        Some(_) => SentMay::DoNotPayAgain,
    };
    let (rival, over, at) = match end {
        Some(end) => (end.rival, end.over, end.at),
        None => (None, None, None),
    };
    let ended = SentEnd {
        cause: match cause {
            // These are of a received payment.
            EndCause::NobodyTookIt | EndCause::PostFailed => SentEndCause::NotKnown,
            cause => shown_cause(cause),
        },
        rival,
        over,
        at,
        beaten,
    };
    Ok((SentState::Ended(ended), may, because))
}

/// The cause as a host reads it.
pub(super) fn shown_cause(cause: EndCause) -> SentEndCause {
    match cause {
        EndCause::AbortedByUser => SentEndCause::AbortedByUser,
        EndCause::AgedOut => SentEndCause::AgedOut,
        EndCause::Aborted => SentEndCause::Aborted,
        EndCause::RivalProven => SentEndCause::RivalProven,
        EndCause::Retired => SentEndCause::Retired,
        EndCause::Refused => SentEndCause::Refused,
        EndCause::RequestInvalid => SentEndCause::RequestInvalid,
        EndCause::BuiltOnEnded => SentEndCause::BuiltOnEnded,
        EndCause::NobodyTookIt => SentEndCause::NobodyTookIt,
        EndCause::PostFailed => SentEndCause::PostFailed,
        EndCause::NotKnown => SentEndCause::NotKnown,
    }
}

#[cfg(test)]
#[path = "sent_standing_tests.rs"]
mod tests;
