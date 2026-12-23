//! A spent coin stays spent across a sync (#839): what a synced output row
//! does to a held coin's spender, and the coins that wait for one.
//!
//! A coin the sender holds closed (not spendable) may come before the
//! transaction that spends it, or from a sender that names no spender. It is
//! stored closed and AWAITS its spender: the sync's stored map keeps it
//! (`sync_map::Ids::awaited`), the spender is set when it arrives
//! ([`settle`]), and until then nothing here that opens a transaction's own
//! outputs opens it ([`awaited_outputs`]).

use std::collections::{HashMap, HashSet};

use sqlx::SqliteConnection;

use crate::error::Result;
use crate::storage::entities::{TableTransaction, TransactionStatus};

/// The spender an awaiting coin's sender did not name. No row has this id.
const UNNAMED: i64 = 0;

/// The spender a synced output row names.
#[derive(Clone, Copy)]
pub(super) enum Named {
    /// None: the coin is not spent, or the sender does not say by what.
    Nobody,
    /// The sender's transaction of this id, which the sync has not mapped.
    Unmapped(i64),
    /// This store's row of it, and whether that is `failed`.
    Here { id: i64, failed: bool },
}

/// A held coin, as far as its spending goes.
#[derive(Clone, Copy)]
pub(super) struct Held {
    pub(super) spendable: bool,
    pub(super) spent_by: Option<i64>,
    /// `spent_by` is a transaction that is not `failed` here.
    pub(super) spent: bool,
}

/// What the merge writes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Merged {
    pub(super) spendable: bool,
    pub(super) spent_by: Option<i64>,
    awaits: Awaits,
}

/// What a row says of the spender its coin awaits.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Awaits {
    /// The sender's transaction of this id, or one it does not name.
    Spender(i64),
    /// None: the coin has its spender, or is offered.
    Nothing,
    /// The row says nothing new of it.
    AsBefore,
}

/// The spending of a coin after a synced row of it (`spendable`, `named`),
/// `held` this store's row where it has one.
///
/// A row that names no spender known here never clears a held one. A coin
/// spent here stays closed until its spender is `failed`; a coin whose
/// spender the sender names is closed, by an older row too, unless this
/// store holds that spender `failed`.
pub(super) fn merged(held: Option<Held>, newer: bool, spendable: bool, named: Named) -> Merged {
    let was = held.unwrap_or(Held {
        spendable: false,
        spent_by: None,
        spent: false,
    });
    let of = |spendable, spent_by, awaits| Merged {
        spendable,
        spent_by,
        awaits,
    };
    match named {
        Named::Here { id, .. } if newer => of(spendable, Some(id), Awaits::Nothing),
        Named::Here { id, failed: false } if !was.spent && !spendable => {
            of(false, Some(id), Awaits::Nothing)
        }
        Named::Unmapped(id) if newer || !was.spent => of(false, was.spent_by, Awaits::Spender(id)),
        Named::Nobody if newer && spendable && !was.spent => of(true, None, Awaits::Nothing),
        Named::Nobody if !spendable && (newer || !was.spendable) && was.spent_by.is_none() => {
            of(false, None, Awaits::Spender(UNNAMED))
        }
        Named::Nobody if !spendable && newer => of(false, was.spent_by, Awaits::AsBefore),
        _ => of(was.spendable, was.spent_by, Awaits::AsBefore),
    }
}

/// Keeps or drops the output `id` among the coins that await their spender,
/// after `merged`. `void`: the sender's own row of the coin's transaction is
/// `failed`, which closes the coin unspent.
pub(super) fn keep_awaited(awaited: &mut HashMap<i64, i64>, id: i64, merged: Merged, void: bool) {
    match merged.awaits {
        Awaits::Spender(UNNAMED) if !void => {
            awaited.entry(id).or_insert(UNNAMED);
        }
        Awaits::Spender(UNNAMED) | Awaits::Nothing => {
            awaited.remove(&id);
        }
        Awaits::Spender(spender) => {
            awaited.insert(id, spender);
        }
        Awaits::AsBefore => {}
    }
}

/// The coins of `awaited` by the sender's id of the spender each names.
pub(super) fn by_spender(awaited: &HashMap<i64, i64>) -> HashMap<i64, Vec<i64>> {
    let mut coins: HashMap<i64, Vec<i64>> = HashMap::new();
    for (output, spender) in awaited {
        if *spender != UNNAMED {
            coins.entry(*spender).or_default().push(*output);
        }
    }
    coins
}

/// A synced transaction arrived and is this store's row `here`, which reads
/// `status`: the coins that await it (`coins`, [`by_spender`]) and the held
/// coins its bytes spend, where no spender is recorded, are spent by it. The
/// bytes are read only where they hash to the row's txid. A `failed` one
/// spends nothing.
pub(super) async fn settle(
    conn: &mut SqliteConnection,
    user_id: i64,
    tx: &TableTransaction,
    here: i64,
    status: &str,
    coins: &HashMap<i64, Vec<i64>>,
    awaited: &mut HashMap<i64, i64>,
) -> Result<()> {
    if status == TransactionStatus::Failed.as_str() {
        return Ok(());
    }
    for output in coins.get(&tx.transaction_id).into_iter().flatten() {
        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
            .bind(here)
            .bind(output)
            .execute(&mut *conn)
            .await?;
        awaited.remove(output);
    }
    let txid: Option<String> =
        sqlx::query_scalar("SELECT txid FROM transactions WHERE transaction_id = ?")
            .bind(here)
            .fetch_one(&mut *conn)
            .await?;
    let spends = (txid.as_deref().zip(tx.raw_tx.as_deref()))
        .and_then(|(txid, raw)| super::abort_recovery::transaction_of(txid, raw))
        .map(|tx| super::internalize_action::extract_input_outpoints(&tx));
    for (txid, vout) in spends.into_iter().flatten() {
        let spent: Vec<i64> = sqlx::query_scalar(
            "UPDATE outputs SET spendable = 0, spent_by = ? \
             WHERE transaction_id IN (SELECT transaction_id FROM transactions WHERE txid = ? AND user_id = ?) \
               AND vout = ? AND user_id = ? AND spent_by IS NULL \
             RETURNING output_id",
        )
        .bind(here)
        .bind(txid)
        .bind(user_id)
        .bind(i64::from(vout))
        .bind(user_id)
        .fetch_all(&mut *conn)
        .await?;
        for output in spent {
            awaited.remove(&output);
        }
    }
    Ok(())
}

/// Every coin of the store that awaits its spender, whichever sender's sync
/// closed it.
pub(crate) async fn awaited_outputs(conn: &mut SqliteConnection) -> Result<HashSet<i64>> {
    let outputs: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT CAST(o.key AS INTEGER) FROM sync_states s, \
         json_each(CASE WHEN json_valid(s.sync_map) THEN s.sync_map ELSE '{{}}' END, '$.{}.idMap') o",
        super::sync_map::AWAITED
    )))
    .fetch_all(&mut *conn)
    .await?;
    Ok(outputs.into_iter().collect())
}
