//! WHERE A PAYMENT THE WALLET SENT STANDS, for a host that shows it to a
//! person (#1094): the state, the one thing its person may do, why no more,
//! and what each service said. One read transaction over the wallet's own
//! outgoing actions: no service is asked, nothing is written, nothing is
//! decided.
//!
//! WHAT THE PERSON MAY DO is asked, not worked out here. Of a live payment it
//! is the abort's own decision (`abort_action::abort_verdict_on`), which names
//! beside a refusal what keeps the abort closed. Of an ended one a second
//! payment is safe on two grounds alone: a checked proof beats it as the store
//! reads now (`held::beaten_for_good_on`), or the wallet never signed it and
//! no input of it was the caller's to sign ([`the_wallet_alone_signs`]).

use std::collections::HashSet;

use bsv_rs::transaction::{Beef, Transaction};
use chrono::{DateTime, Utc};
use sqlx::SqliteConnection;

use super::abort_action::{abort_verdict_on, find_made, AbortVerdict, TransactionRecord};
use super::abort_recovery::{held_transaction_on, never_posted_on};
use super::create_action::MANAGED_CHANGE_CLAUSE;
use super::end_record::EndCause;
use super::held::beaten_for_good_on;
use super::held_receipts::node_or_proof_condition;
use super::recovery_reads::end_of;
use super::stored_rows::get;
use super::StorageSqlx;
use crate::error::Result;
use crate::storage::{
    HeardKind, HeardWord, SentBecause, SentEnd, SentEndCause, SentMay, SentStanding, SentState,
    ServiceSaid,
};

/// Where the payment `of`, a reference or a txid, stands; `None` where the
/// user made no such payment.
// Not a write: the pool's connections are `query_only`.
#[allow(clippy::disallowed_methods)]
pub(super) async fn standing_of(
    storage: &StorageSqlx,
    user_id: i64,
    of: &str,
) -> Result<Option<SentStanding>> {
    let mut read = storage.pool().begin().await?;
    let standing = match find_made(&mut read, user_id, of).await? {
        Some(tx) => Some(standing_on(storage, &mut read, user_id, &tx).await?),
        None => None,
    };
    read.rollback().await?;
    Ok(standing)
}

async fn standing_on(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    user_id: i64,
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
        "failed" => ended_on(conn, user_id, tx, txid).await?,
        _ => {
            let state = live_state_on(storage, conn, tx, txid, &services).await?;
            match abort_verdict_on(storage, conn, tx, &tx.reference).await? {
                AbortVerdict::Open(..) => (state, SentMay::Abort, None),
                AbortVerdict::Refused(_, closed_by) => (state, SentMay::Wait, closed_by),
            }
        }
    };
    Ok(SentStanding {
        txid: txid.map(str::to_string),
        state,
        may,
        because,
        services,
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
    user_id: i64,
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
        let alone = the_wallet_alone_signs(conn, user_id, tx.transaction_id).await?;
        (!alone).then_some(SentBecause::CallerCouldComplete)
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
        cause: shown_cause(cause),
        rival,
        over,
        at,
        beaten,
    };
    Ok((SentState::Ended(ended), may, because))
}

fn shown_cause(cause: EndCause) -> SentEndCause {
    match cause {
        EndCause::AbortedByUser => SentEndCause::AbortedByUser,
        EndCause::AgedOut => SentEndCause::AgedOut,
        EndCause::Aborted => SentEndCause::Aborted,
        EndCause::RivalProven => SentEndCause::RivalProven,
        EndCause::Retired => SentEndCause::Retired,
        EndCause::Refused => SentEndCause::Refused,
        EndCause::RequestInvalid => SentEndCause::RequestInvalid,
        EndCause::BuiltOnEnded => SentEndCause::BuiltOnEnded,
        // The first two are of a received payment.
        EndCause::NobodyTookIt | EndCause::PostFailed | EndCause::NotKnown => {
            SentEndCause::NotKnown
        }
    }
}

/// Whether every input of the action `transaction_id`, never signed here, was
/// a coin the wallet signs for by itself. An abort gives the coins back and
/// leaves no list of them, so it is told by what is left:
///
/// - the action's input BEEF names every transaction it takes a coin of;
/// - naming a coin as an input stamps the coin's row (`updated_at`), giving it
///   back stamps it again, and no write moves a stamp back. So a coin whose
///   row was last written before the action was made is no input of it;
/// - a coin the wallet picks is its own managed change, which a caller cannot
///   name;
/// - a coin that one of those transactions spends is no input of another.
///
/// So it was where each output of each of those transactions is spent in the
/// BEEF, or has a row of the user's that is managed change or was last written
/// before the action. Any other output may have been the caller's: a coin the store holds no row of,
/// one written since, a transaction whose bytes are not held. Then the store
/// cannot tell, and the answer is no.
async fn the_wallet_alone_signs(
    conn: &mut SqliteConnection,
    user_id: i64,
    transaction_id: i64,
) -> Result<bool> {
    let (made, beef): (DateTime<Utc>, Option<Vec<u8>>) =
        sqlx::query_as("SELECT created_at, input_beef FROM transactions WHERE transaction_id = ?")
            .bind(transaction_id)
            .fetch_one(&mut *conn)
            .await?;
    let beef = beef.and_then(|bytes| Beef::from_binary(&bytes).ok());
    let Some(beef) = beef.filter(|beef| !beef.txs().is_empty()) else {
        return Ok(false);
    };
    let rows = format!(
        "SELECT o.output_id, o.vout, o.updated_at, o.change = 1 {MANAGED_CHANGE_CLAUSE} AS managed \
         FROM transactions t CROSS JOIN outputs o ON o.transaction_id = t.transaction_id \
         WHERE t.txid = ? AND +t.user_id = ?"
    );
    let mut spent = HashSet::new();
    for input in beef
        .txs()
        .iter()
        .filter_map(|entry| entry.tx())
        .flat_map(Transaction::inputs)
    {
        if let Ok(source) = input.get_source_txid() {
            spent.insert((source.to_string(), input.source_output_index));
        }
    }
    for source in beef.txs() {
        let txid = source.txid().to_string();
        let outputs = match source.tx() {
            Some(tx) => tx.outputs().len(),
            None => match held_transaction_on(conn, &txid).await? {
                Some(tx) => tx.outputs().len(),
                None => return Ok(false),
            },
        };
        let rows = sqlx::query(sqlx::AssertSqlSafe(rows.as_str()))
            .bind(&txid)
            .bind(user_id)
            .fetch_all(&mut *conn)
            .await?;
        let of_this = spent.iter().filter(|(spent, _)| *spent == txid);
        let mut not_the_callers: HashSet<u32> = of_this.map(|(_, vout)| *vout).collect();
        for row in &rows {
            if get(row, "managed")? || get::<DateTime<Utc>>(row, "updated_at")? < made {
                not_the_callers.insert(super::stored_rows::vout(row)?);
            }
        }
        if not_the_callers.len() < outputs {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
#[path = "sent_standing_tests.rs"]
mod tests;
