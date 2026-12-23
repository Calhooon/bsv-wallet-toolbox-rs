//! A spent coin stays spent across a sync (#839): what a synced output row
//! does to a held coin's spender, and the coins that wait for one.
//!
//! A coin the sender holds closed (not spendable) may come before the
//! transaction that spends it, or from a sender that names no spender. It is
//! stored closed and AWAITS its spender: the sync's stored map keeps it
//! ([`Waits`]), the spender is set when it arrives, by its
//! id ([`settle_named`]) or by the coin its bytes spend, asked once a chunk's
//! rows are in ([`settle_spends`]) and at the end of a run
//! ([`settle_waiting`]), and until then nothing here that opens a transaction's own
//! outputs opens it ([`awaited_outputs`]).
//!
//! A row older than this store's may close a coin, and its columns and its
//! date stay this store's: a merge never dates a row. So the date of the row
//! that closed it is kept beside it ([`Closing`]), and once the spender is
//! `failed` here a sender's row newer than THAT date opens the coin, though
//! it is older than this store's row.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use sqlx::{Row, SqliteConnection};

use super::internalize_action::extract_input_outpoints;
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

/// What closed a coin whose own row is newer, dates in microseconds.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Closing {
    /// The date of the sender's row that closed it.
    pub(super) at: i64,
    /// The date of this store's row then. Every write of this store's own
    /// that opens a coin dates its row, so another date there means the coin
    /// has been opened since and this closing is over.
    pub(super) row: i64,
}

/// What a sync knows of the coins that are closed.
#[derive(Clone, Default)]
pub(super) struct Waits {
    /// This store's outputs, each with the sender's id of the spender it
    /// awaits, [`UNNAMED`] where none is named.
    pub(super) awaited: HashMap<i64, i64>,
    /// The outputs this chunk opened or gave their spender: no sender's sync
    /// awaits one for them any more.
    pub(super) resolved: HashSet<i64>,
    /// The outputs a row older than this store's closed, by any sender.
    pub(super) closings: HashMap<i64, Closing>,
    /// The outputs this chunk opened, or closed by a newer row: no closing
    /// of theirs stands.
    pub(super) reopened: HashSet<i64>,
    /// Of [`Waits::closings`], the outputs a live transaction here spends,
    /// once asked ([`spent_by_a_live_one`]).
    pub(super) live: Option<HashSet<i64>>,
}

impl Waits {
    /// The output `id` is offered or has its spender.
    fn resolve(&mut self, id: i64) {
        self.awaited.remove(&id);
        self.resolved.insert(id);
    }

    /// The date an older row closed the output `id` at, its row here dated
    /// `row`.
    fn closed_at(&self, id: i64, row: DateTime<Utc>) -> Option<i64> {
        let closing = self.closings.get(&id)?;
        (closing.row == row.timestamp_micros()).then_some(closing.at)
    }

    /// Does a row of `date` come after the older row that closed `id`?
    pub(super) fn follows_closing(&self, id: i64, row: DateTime<Utc>, date: DateTime<Utc>) -> bool {
        (self.closed_at(id, row)).is_some_and(|at| date.timestamp_micros() > at)
    }

    /// A sender's row of `date` closed the output `id`, `offered` until
    /// then or not, its row here dated `row`. Kept where it is the older of
    /// the two rows, and where the coin was offered or an older row had
    /// closed it: what this store itself closed stays its own.
    pub(super) fn close(
        &mut self,
        id: i64,
        row: DateTime<Utc>,
        date: DateTime<Utc>,
        offered: bool,
    ) {
        let before = self.closed_at(id, row);
        if date >= row || !(offered || before.is_some()) {
            return;
        }
        let at = date.timestamp_micros().max(before.unwrap_or(i64::MIN));
        let row = row.timestamp_micros();
        self.closings.insert(id, Closing { at, row });
        self.reopened.remove(&id);
    }

    /// The output `id` is offered again, or its row here is a newer one.
    pub(super) fn reopen(&mut self, id: i64) {
        self.closings.remove(&id);
        self.reopened.insert(id);
    }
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

/// Keeps or drops the output `id` among the coins that await their spender
/// (`waits`), after `merged`. `void`: the sender's own row of the coin's transaction is
/// `failed`, which closes the coin unspent.
pub(super) fn keep_awaited(waits: &mut Waits, id: i64, merged: Merged, void: bool) {
    match merged.awaits {
        Awaits::Nothing => waits.resolve(id),
        Awaits::Spender(UNNAMED) if void => {
            waits.awaited.remove(&id);
        }
        Awaits::Spender(spender) => {
            waits.resolved.remove(&id);
            if spender == UNNAMED {
                waits.awaited.entry(id).or_insert(UNNAMED);
            } else {
                waits.awaited.insert(id, spender);
            }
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

/// A synced transaction the sender numbers `theirs` arrived and is this
/// store's row `here`: the coins that await it (`coins`, [`by_spender`]) are
/// spent by it, unless it is `failed` here, which spends nothing.
pub(super) async fn settle_named(
    conn: &mut SqliteConnection,
    (theirs, here): (i64, i64),
    status: &str,
    coins: &HashMap<i64, Vec<i64>>,
    waits: &mut Waits,
) -> Result<()> {
    if status == TransactionStatus::Failed.as_str() {
        return Ok(());
    }
    for output in coins.get(&theirs).into_iter().flatten() {
        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
            .bind(here)
            .bind(output)
            .execute(&mut *conn)
            .await?;
        waits.resolve(*output);
    }
    Ok(())
}

/// The held coins that the bytes of `tx`, a chunk's row of this store's
/// transaction `here`, spend, where no spender that is not `failed` is
/// recorded, are spent by it. Asked once every row of the chunk is in, for
/// a chunk brings a transaction ahead of the coins. The bytes are read only
/// where they hash to the row's txid; a `failed` row spends nothing.
pub(super) async fn settle_spends(
    conn: &mut SqliteConnection,
    user_id: i64,
    here: i64,
    tx: &TableTransaction,
    waits: &mut Waits,
) -> Result<()> {
    let Some(raw) = tx.raw_tx.as_deref() else {
        return Ok(());
    };
    let txid: Option<String> = sqlx::query_scalar(
        "SELECT txid FROM transactions \
         WHERE transaction_id = ? AND status <> 'failed' AND txid IS NOT NULL",
    )
    .bind(here)
    .fetch_optional(&mut *conn)
    .await?;
    let spends = txid
        .and_then(|txid| super::abort_recovery::transaction_of(&txid, raw))
        .map(|tx| extract_input_outpoints(&tx));
    for outpoint in spends.into_iter().flatten() {
        spend(&mut *conn, user_id, (here, tx.updated_at), &outpoint, waits).await?;
    }
    Ok(())
}

/// The end of a run: a coin that still awaits its spender takes the
/// transaction held here whose bytes spend it, whichever chunk or sync
/// brought that.
pub(super) async fn settle_waiting(
    conn: &mut SqliteConnection,
    user_id: i64,
    waits: &mut Waits,
) -> Result<()> {
    let ids = waits.awaited.keys().copied().collect();
    let waiting = outpoints_of(&mut *conn, ids).await?;
    for found in live_spends(&mut *conn, &waiting).await? {
        if found.user_id == user_id {
            let here = (found.here, found.date);
            spend(&mut *conn, user_id, here, &found.outpoint, waits).await?;
        }
    }
    Ok(())
}

/// The outpoint of each of the outputs `ids` whose transaction has a txid.
async fn outpoints_of(
    conn: &mut SqliteConnection,
    ids: Vec<i64>,
) -> Result<HashMap<(String, u32), Vec<i64>>> {
    let mut outpoints: HashMap<_, Vec<i64>> = HashMap::new();
    if ids.is_empty() {
        return Ok(outpoints);
    }
    let rows: Vec<(i64, String, u32)> = sqlx::query_as(
        "SELECT o.output_id, t.txid, o.vout FROM outputs o \
         JOIN transactions t ON t.transaction_id = o.transaction_id \
         WHERE o.output_id IN (SELECT value FROM json_each(?)) AND t.txid IS NOT NULL",
    )
    .bind(serde_json::to_string(&ids)?)
    .fetch_all(&mut *conn)
    .await?;
    for (id, txid, vout) in rows {
        outpoints.entry((txid, vout)).or_default().push(id);
    }
    Ok(outpoints)
}

/// A transaction held here, not `failed`, whose bytes spend `outpoint`.
struct LiveSpend {
    here: i64,
    user_id: i64,
    date: DateTime<Utc>,
    outpoint: (String, u32),
}

/// Which of `wanted` the transactions of this store that are not `failed`
/// spend, by bytes that hash to their txid: one pass over them, however
/// many are wanted, and none where none is.
async fn live_spends(
    conn: &mut SqliteConnection,
    wanted: &HashMap<(String, u32), Vec<i64>>,
) -> Result<Vec<LiveSpend>> {
    const PAGE: i64 = 500;
    let mut found = Vec::new();
    let mut after = 0;
    while !wanted.is_empty() {
        let page = sqlx::query(
            "SELECT t.transaction_id, t.user_id, t.updated_at, t.txid, \
                    COALESCE(NULLIF(t.raw_tx, X''), p.raw_tx) AS raw \
             FROM transactions t LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
             WHERE t.transaction_id > ? AND t.status <> 'failed' AND t.txid IS NOT NULL \
             ORDER BY t.transaction_id LIMIT ?",
        )
        .bind(after)
        .bind(PAGE)
        .fetch_all(&mut *conn)
        .await?;
        let Some(last) = page.last() else { break };
        after = last.get("transaction_id");
        for row in &page {
            let raw: Option<&[u8]> = row.get("raw");
            let Some(tx) =
                raw.and_then(|raw| bsv_rs::transaction::Transaction::from_binary(raw).ok())
            else {
                continue;
            };
            let mut spends = extract_input_outpoints(&tx);
            spends.retain(|outpoint| wanted.contains_key(outpoint));
            if !spends.is_empty() && tx.id().eq_ignore_ascii_case(row.get("txid")) {
                found.extend(spends.into_iter().map(|outpoint| LiveSpend {
                    here: row.get("transaction_id"),
                    user_id: row.get("user_id"),
                    date: row.get("updated_at"),
                    outpoint,
                }));
            }
        }
    }
    Ok(found)
}

/// The user's coin at an outpoint is spent by this store's transaction
/// `here`, the sender's row of it dated `date`, where no spender is recorded
/// or the recorded one is `failed`.
async fn spend(
    conn: &mut SqliteConnection,
    user_id: i64,
    (here, date): (i64, DateTime<Utc>),
    (txid, vout): &(String, u32),
    waits: &mut Waits,
) -> Result<()> {
    let coins: Vec<(i64, bool, DateTime<Utc>)> = sqlx::query_as(
        "SELECT o.output_id, o.spendable, o.updated_at FROM outputs o \
         LEFT JOIN transactions s ON s.transaction_id = o.spent_by \
         WHERE o.transaction_id IN (SELECT transaction_id FROM transactions WHERE txid = ? AND user_id = ?) \
           AND o.vout = ? AND o.user_id = ? AND (o.spent_by IS NULL OR s.status = 'failed')",
    )
    .bind(txid)
    .bind(user_id)
    .bind(i64::from(*vout))
    .bind(user_id)
    .fetch_all(&mut *conn)
    .await?;
    for (output, offered, row) in coins {
        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
            .bind(here)
            .bind(output)
            .execute(&mut *conn)
            .await?;
        waits.close(output, row, date, offered);
        waits.resolve(output);
    }
    Ok(())
}

/// Does a transaction of this store that is not `failed` spend the output
/// `id`, one an older row closed, by its bytes? Asked before a row older
/// than this store's opens it. The store's transactions are read once a
/// chunk, for every such output: a chunk's own are in before its outputs.
pub(super) async fn spent_by_a_live_one(
    conn: &mut SqliteConnection,
    id: i64,
    waits: &mut Waits,
) -> Result<bool> {
    if waits.live.is_none() {
        let closed = outpoints_of(&mut *conn, waits.closings.keys().copied().collect()).await?;
        let found = live_spends(&mut *conn, &closed).await?;
        let ids = found.iter().filter_map(|found| closed.get(&found.outpoint));
        waits.live = Some(ids.flatten().copied().collect());
    }
    Ok(waits.live.as_ref().is_some_and(|live| live.contains(&id)))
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
