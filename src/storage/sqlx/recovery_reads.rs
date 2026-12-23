//! The reads of migration 010's records, each of three answers ([`Recorded`]).
//! No rule of this version calls one: they are what a rule asks, so that none
//! reads the tables itself and takes a missing row for a "no".
//!
//! What a "no" cannot tell: an earlier version of this crate, run on the store
//! after this one, writes none of these records. What it signs or posts leaves
//! marks the read of an action looks for ([`action_fact`]); bytes it gives to
//! a caller again leave none.
#![allow(dead_code)]

use sqlx::SqliteConnection;

use super::abort_recovery::{post_record_on, PostRecord};
use crate::error::Result;

/// What a record answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Recorded {
    /// It was written.
    Yes,
    /// It was written that it is not so.
    No,
    /// Nothing was written that answers.
    Unknown,
}

impl Recorded {
    /// A column of a fact, or a count: NULL or no row is unknown, 0 is no.
    fn of(column: Option<i64>) -> Self {
        match column {
            None => Self::Unknown,
            Some(0) => Self::No,
            Some(_) => Self::Yes,
        }
    }
}

/// Does the transaction `txid` spend the coin? No only where its inputs were
/// read from its bytes and the coin is not among them; one only named as the
/// coin's spender is unknown.
pub(crate) async fn spends(
    conn: &mut SqliteConnection,
    txid: &str,
    source_txid: &str,
    source_vout: u32,
) -> Result<Recorded> {
    let (at_the_coin, read): (bool, bool) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM tx_inputs WHERE source_txid = lower(?2) \
                 AND source_vout = ?3 AND txid = lower(?1) AND vin IS NOT NULL), \
             EXISTS (SELECT 1 FROM tx_inputs WHERE txid = lower(?1) AND vin IS NOT NULL)",
    )
    .bind(txid)
    .bind(source_txid)
    .bind(i64::from(source_vout))
    .fetch_one(conn)
    .await?;
    Ok(match (at_the_coin, read) {
        (true, _) => Recorded::Yes,
        (false, true) => Recorded::No,
        (false, false) => Recorded::Unknown,
    })
}

/// Is the stranger's transaction `txid` proven, by its last check?
pub(crate) async fn spender_proven(conn: &mut SqliteConnection, txid: &str) -> Result<Recorded> {
    let proven: Option<Option<i64>> =
        sqlx::query_scalar("SELECT proven FROM spenders WHERE txid = lower(?)")
            .bind(txid)
            .fetch_optional(conn)
            .await?;
    Ok(Recorded::of(proven.flatten()))
}

/// Does the action stand in the relation `kind` to `other_txid`?
pub(crate) async fn related(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    other_txid: &str,
    kind: &str,
) -> Result<Recorded> {
    let holds: Option<i64> = sqlx::query_scalar(
        "SELECT holds FROM action_relations \
         WHERE transaction_id = ? AND other_txid = lower(?) AND kind = ?",
    )
    .bind(transaction_id)
    .bind(other_txid)
    .bind(kind)
    .fetch_optional(conn)
    .await?;
    Ok(Recorded::of(holds))
}

/// Is the coin held out of offer?
pub(crate) async fn held_out(conn: &mut SqliteConnection, output_id: i64) -> Result<Recorded> {
    let held: Option<i64> = sqlx::query_scalar("SELECT held FROM output_marks WHERE output_id = ?")
        .bind(output_id)
        .fetch_optional(conn)
        .await?;
    Ok(Recorded::of(held))
}

/// The facts `action_records` holds of an action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ActionFact {
    Posted,
    BytesReturned,
    Taken,
    SpendsReceived,
    OverUnproven,
    VoidByWord,
    Ended,
    /// Offered to the network again.
    Offered,
    /// Its proof asked for once it had ended.
    Asked,
}

impl ActionFact {
    pub(crate) const ALL: [Self; 9] = [
        Self::Posted,
        Self::BytesReturned,
        Self::Taken,
        Self::SpendsReceived,
        Self::OverUnproven,
        Self::VoidByWord,
        Self::Ended,
        Self::Offered,
        Self::Asked,
    ];

    fn column(self) -> &'static str {
        match self {
            Self::Posted => "posted",
            Self::BytesReturned => "bytes_returned",
            Self::Taken => "taken",
            Self::SpendsReceived => "spends_received",
            Self::OverUnproven => "over_unproven",
            Self::VoidByWord => "void_by_word",
            Self::Ended => "ended",
            Self::Offered => "offers",
            Self::Asked => "asks",
        }
    }
}

/// Is `fact` so of the action? A written "no" is answered only while nothing
/// says an earlier version, which keeps no records, acted on it since: the row
/// has the txid the record was written for, its request is as this version last
/// wrote it (`request_at`: every version writes the request before it posts),
/// and the request's history and the broadcast memory read whole and show no
/// post (`post_record_on`). So a "no" is not known, too, once this version
/// moves the request on; by then the action was posted.
pub(crate) async fn action_fact(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    fact: ActionFact,
) -> Result<Recorded> {
    let row: Option<(Option<i64>, bool, Option<String>)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT r.{}, lower(t.txid) IS r.txid AND r.request_at IS \
                 (SELECT updated_at FROM proven_tx_reqs q WHERE q.txid = t.txid), t.txid \
             FROM action_records r JOIN transactions t ON t.transaction_id = r.transaction_id \
             WHERE r.transaction_id = ?",
            fact.column()
        )))
        .bind(transaction_id)
        .fetch_optional(&mut *conn)
        .await?;
    let Some((column, as_recorded, txid)) = row else {
        return Ok(Recorded::Unknown);
    };
    let recorded = Recorded::of(column);
    if recorded == Recorded::No
        && !(as_recorded
            && post_record_on(conn, transaction_id, txid.as_deref()).await?
                == PostRecord::NeverPosted)
    {
        return Ok(Recorded::Unknown);
    }
    Ok(recorded)
}
