//! The reads of migration 010's records, each of three answers ([`Recorded`]).
//! No rule of this version calls one: they are what a rule asks, so that none
//! reads the tables itself and takes a missing row for a "no". Who spends a
//! coin is asked of `spends.rs`, which knows how far `tx_inputs` is whole.
//!
//! A fact of an action ([`action_fact`]) is a "yes" or not known, never a
//! "no": an earlier version of this crate, run on the store after this one,
//! acts on an action and writes none of these records.
#![allow(dead_code)]

use sqlx::SqliteConnection;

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

/// Does the transaction `txid` spend the coin? Its bytes name every coin it
/// spends, so where the store holds them they alone answer, yes or no, and no
/// record is read. Where it does not, a coin recorded as an input read from
/// those bytes is a yes, and any other is unknown.
pub(crate) async fn spends(
    conn: &mut SqliteConnection,
    txid: &str,
    source_txid: &str,
    source_vout: u32,
) -> Result<Recorded> {
    let copies: Vec<Vec<u8>> = sqlx::query_scalar(HELD_BYTES_SQL)
        .bind(txid)
        .fetch_all(&mut *conn)
        .await?;
    if let Some(tx) = copies
        .iter()
        .find_map(|raw| super::abort_recovery::transaction_of(txid, raw))
    {
        let coin = (source_txid.to_ascii_lowercase(), source_vout);
        return Ok(if super::competitor_proof::inputs_of(&tx).contains(&coin) {
            Recorded::Yes
        } else {
            Recorded::No
        });
    }
    Ok(
        if input_recorded(conn, txid, source_txid, source_vout).await? {
            Recorded::Yes
        } else {
            Recorded::Unknown
        },
    )
}

/// Every copy of a transaction's bytes the store holds.
const HELD_BYTES_SQL: &str = "\
    SELECT raw_tx FROM transactions WHERE txid IN (lower(?1), upper(?1)) AND raw_tx IS NOT NULL \
    UNION ALL SELECT raw_tx FROM proven_txs WHERE txid IN (lower(?1), upper(?1)) \
    UNION ALL SELECT raw_tx FROM proven_tx_reqs WHERE txid IN (lower(?1), upper(?1)) \
    UNION ALL SELECT raw_tx FROM spenders WHERE txid = lower(?1) AND raw_tx IS NOT NULL";

/// Is the coin recorded as an input read from the bytes of `txid`? One row,
/// by the primary key.
async fn input_recorded(
    conn: &mut SqliteConnection,
    txid: &str,
    source_txid: &str,
    source_vout: u32,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM tx_inputs WHERE source_txid = lower(?) \
             AND source_vout = ? AND txid = lower(?) AND vin IS NOT NULL)",
    )
    .bind(source_txid)
    .bind(i64::from(source_vout))
    .bind(txid)
    .fetch_one(conn)
    .await?)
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

/// Is `fact` so of the action? Yes where it was written, else not known.
/// Whether its bytes left is asked of its txid, so a row made again for the
/// same transaction answers what the one before it did. One this store holds a
/// checked proof of was posted: the proof says it, and no row is written.
pub(crate) async fn action_fact(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    fact: ActionFact,
) -> Result<Recorded> {
    let of_the_action = match fact {
        ActionFact::Posted | ActionFact::BytesReturned => {
            "r.txid = (SELECT lower(txid) FROM transactions WHERE transaction_id = ?1)"
        }
        _ => "r.transaction_id = ?1",
    };
    let or_proven = if fact == ActionFact::Posted {
        let proven = super::held_receipts::checked_proof_condition("lower(t.txid)");
        format!(
            " OR EXISTS (SELECT 1 FROM transactions t WHERE t.transaction_id = ?1 AND {proven})"
        )
    } else {
        String::new()
    };
    let written: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM action_records r WHERE {of_the_action} AND r.{} <> 0){or_proven}",
        fact.column()
    )))
    .bind(transaction_id)
    .fetch_one(conn)
    .await?;
    Ok(if written {
        Recorded::Yes
    } else {
        Recorded::Unknown
    })
}
