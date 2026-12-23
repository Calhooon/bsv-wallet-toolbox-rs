//! What a sync does with a coin's spending (#839).
//!
//! WHAT THE SYNC PROMISES. One store of a user writes at a time, the
//! manager's active store; the others are backups that only receive, and a
//! store takes over by `set_active`, or by a pull from a backup. In such a
//! history a sync keeps a backup whole and never opens a coin on a guess. Two
//! stores of one user that both made transactions on the same coins at the
//! same time are outside that promise: there the network settles which
//! transaction lives, and no sync does.
//!
//! - A coin whose spender is not `failed` here keeps it, whatever a row says
//!   or names.
//! - A coin whose spender is `failed` here is opened by no row. It stays
//!   closed, and the end of the run queues it for the locked-input re-check
//!   (`locked_inputs`), which returns it on a provider's unspent word.
//! - A coin a row offers that is new here, or was closed with no spender, is
//!   stored spent where the bytes of a pending transaction held here (neither
//!   `failed` nor `completed`) spend it ([`settle_opened`]).
//! - A coin the sender holds closed (not spendable) may come before the
//!   transaction that spends it, or from a sender that names no spender. It is
//!   stored closed and AWAITS its spender: the sync's stored map keeps it
//!   ([`Waits`]), the spender is set when it arrives, by its id
//!   ([`settle_named`]) or by the coin its bytes spend, asked once a chunk's
//!   rows are in ([`settle_spends`]) and at the end of a run
//!   ([`settle_waiting`]), and until then nothing here that opens a
//!   transaction's own outputs opens it ([`awaited_outputs`]).

#[cfg(test)]
#[path = "sync_spends_tests.rs"]
mod tests;

use std::collections::{HashMap, HashSet};

use sqlx::SqliteConnection;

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

/// The coins that await their spender, as one sender's sync knows them.
#[derive(Clone, Default)]
pub(super) struct Waits {
    /// This store's outputs, each with the sender's id of the spender it
    /// awaits, [`UNNAMED`] where none is named.
    pub(super) awaited: HashMap<i64, i64>,
    /// The outputs this chunk opened or gave their spender: no sender's sync
    /// awaits one for them any more.
    pub(super) resolved: HashSet<i64>,
}

impl Waits {
    /// The output `id` is offered or has its spender.
    fn resolve(&mut self, id: i64) {
        self.awaited.remove(&id);
        self.resolved.insert(id);
    }
}

/// What the merge writes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Merged {
    pub(super) spendable: bool,
    pub(super) spent_by: Option<i64>,
    /// The row offers a coin that was not offered here.
    pub(super) opened: bool,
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
/// A coin spent here stays closed under its own spender, whatever the row
/// says. One whose spender is `failed` stays closed too: the re-check opens
/// it, no row does. A row that names no spender known here never clears a held
/// one; a coin whose spender the sender names is closed, by an older row too,
/// unless this store holds that spender `failed`.
pub(super) fn merged(held: Option<Held>, newer: bool, spendable: bool, named: Named) -> Merged {
    let was = held.unwrap_or(Held {
        spendable: false,
        spent_by: None,
        spent: false,
    });
    let of = |spendable, spent_by, awaits| Merged {
        spendable,
        spent_by,
        opened: spendable && !was.spendable,
        awaits,
    };
    if was.spent {
        let awaits = match named {
            Named::Here { .. } if newer => Awaits::Nothing,
            Named::Unmapped(id) if newer => Awaits::Spender(id),
            _ => Awaits::AsBefore,
        };
        return of(false, was.spent_by, awaits);
    }
    // Closed by a `failed` transaction: the chain's to open.
    let spendable = spendable && (was.spendable || was.spent_by.is_none());
    match named {
        Named::Here { id, .. } if newer => of(spendable, Some(id), Awaits::Nothing),
        Named::Here { id, failed: false } if !spendable => of(false, Some(id), Awaits::Nothing),
        Named::Unmapped(id) => of(false, was.spent_by, Awaits::Spender(id)),
        Named::Nobody if newer && spendable => of(true, None, Awaits::Nothing),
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
/// spent by it, but for one whose spender is not `failed` here, which keeps
/// that. One that is `failed` here spends nothing and may be spent over: it
/// is only recorded on a coin with no spender, which it holds until the chain
/// answers for the coin.
pub(super) async fn settle_named(
    conn: &mut SqliteConnection,
    (theirs, here): (i64, i64),
    status: &str,
    coins: &HashMap<i64, Vec<i64>>,
    waits: &mut Waits,
) -> Result<()> {
    let failed = status == TransactionStatus::Failed.as_str();
    for output in coins.get(&theirs).into_iter().flatten() {
        sqlx::query(
            "UPDATE outputs SET spendable = 0, spent_by = ?1 \
             WHERE output_id = ?2 AND (spent_by IS NULL OR (NOT ?3 AND NOT EXISTS \
                 (SELECT 1 FROM transactions t \
                  WHERE t.transaction_id = outputs.spent_by AND t.status <> 'failed')))",
        )
        .bind(here)
        .bind(output)
        .bind(failed)
        .execute(&mut *conn)
        .await?;
        waits.resolve(*output);
    }
    Ok(())
}

/// The held coins that the bytes of `tx`, a chunk's row of this store's
/// transaction `here`, spend, where no spender that is not `failed` is
/// recorded, are spent by it. Asked once every row of the chunk is in, for
/// a chunk brings a transaction ahead of the coins. The bytes are the row's,
/// or those held here, its proof row's where a purge cleared its own, and are
/// read only where they hash to its txid; a `failed` row spends nothing.
pub(super) async fn settle_spends(
    conn: &mut SqliteConnection,
    user_id: i64,
    here: i64,
    tx: &TableTransaction,
    waits: &mut Waits,
) -> Result<()> {
    type Held = (String, Option<Vec<u8>>, Option<Vec<u8>>);
    let held: Option<Held> = sqlx::query_as(
        "SELECT t.txid, t.raw_tx, p.raw_tx \
         FROM transactions t LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
         WHERE t.transaction_id = ? AND t.status <> 'failed' AND t.txid IS NOT NULL",
    )
    .bind(here)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((txid, own, proven)) = held else {
        return Ok(());
    };
    let spends = [tx.raw_tx.as_deref(), own.as_deref(), proven.as_deref()]
        .into_iter()
        .flatten()
        .find_map(|raw| super::abort_recovery::transaction_of(&txid, raw))
        .map(|tx| extract_input_outpoints(&tx));
    for outpoint in spends.into_iter().flatten() {
        spend(&mut *conn, user_id, here, &outpoint, waits).await?;
    }
    Ok(())
}

/// The coins a chunk's rows opened (`opened`, each output here with its
/// outpoint), asked once the chunk's rows are in: one that a pending
/// transaction of the user held here spends by its bytes is spent by it.
/// Pending is neither `failed` nor `completed`, the words listed so that the
/// status index finds them: one read a chunk, matched in memory. A
/// `completed` spender is named by the sender's row, or matched when its own
/// transaction arrives ([`settle_spends`]).
pub(super) async fn settle_opened(
    conn: &mut SqliteConnection,
    user_id: i64,
    opened: &[(i64, &str, u32)],
) -> Result<()> {
    if opened.is_empty() {
        return Ok(());
    }
    let mut coins: HashMap<(String, u32), Vec<i64>> = HashMap::new();
    for &(output, txid, vout) in opened {
        (coins.entry((txid.to_ascii_lowercase(), vout)).or_default()).push(output);
    }
    let pending: Vec<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT t.transaction_id, COALESCE(NULLIF(t.raw_tx, X''), p.raw_tx) AS raw \
         FROM transactions t LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
         WHERE t.status IN ('unprocessed', 'sending', 'unproven', 'unsigned', 'nosend', \
                            'nonfinal', 'unfail') \
           AND t.user_id = ? AND raw IS NOT NULL \
         ORDER BY t.transaction_id",
    )
    .bind(user_id)
    .fetch_all(&mut *conn)
    .await?;
    for (here, raw) in &pending {
        let Ok(tx) = bsv_rs::transaction::Transaction::from_binary(raw) else {
            continue;
        };
        for outpoint in extract_input_outpoints(&tx) {
            for output in coins.get(&outpoint).into_iter().flatten() {
                sqlx::query(
                    "UPDATE outputs SET spendable = 0, spent_by = ? \
                     WHERE output_id = ? AND spendable = 1",
                )
                .bind(here)
                .bind(output)
                .execute(&mut *conn)
                .await?;
            }
        }
    }
    Ok(())
}

/// The end of a run: a coin that still awaits its spender takes the
/// transaction held here whose bytes spend it, whichever chunk or sync
/// brought that. One pass over the user's transactions, only where there is a
/// coin to ask of.
pub(super) async fn settle_waiting(
    conn: &mut SqliteConnection,
    user_id: i64,
    waits: &mut Waits,
) -> Result<()> {
    const PAGE: i64 = 500;
    let coins: Vec<i64> = waits.awaited.keys().copied().collect();
    if coins.is_empty() {
        return Ok(());
    }
    let waiting: Vec<(String, u32)> = sqlx::query_as(
        "SELECT t.txid, o.vout FROM outputs o \
         JOIN transactions t ON t.transaction_id = o.transaction_id \
         WHERE o.output_id IN (SELECT value FROM json_each(?)) \
           AND o.user_id = ? AND t.txid IS NOT NULL",
    )
    .bind(serde_json::to_string(&coins)?)
    .bind(user_id)
    .fetch_all(&mut *conn)
    .await?;
    let waiting: HashSet<(String, u32)> = waiting.into_iter().collect();
    let mut after = 0;
    while !waiting.is_empty() {
        let page: Vec<(i64, String, Option<Vec<u8>>)> = sqlx::query_as(
            "SELECT t.transaction_id, t.txid, COALESCE(NULLIF(t.raw_tx, X''), p.raw_tx) \
             FROM transactions t LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
             WHERE t.user_id = ? AND t.transaction_id > ? \
               AND t.status <> 'failed' AND t.txid IS NOT NULL \
             ORDER BY t.transaction_id LIMIT ?",
        )
        .bind(user_id)
        .bind(after)
        .bind(PAGE)
        .fetch_all(&mut *conn)
        .await?;
        let Some((last, ..)) = page.last() else { break };
        after = *last;
        for (here, txid, raw) in &page {
            let Some(tx) = (raw.as_deref())
                .and_then(|raw| bsv_rs::transaction::Transaction::from_binary(raw).ok())
            else {
                continue;
            };
            let mut spends = extract_input_outpoints(&tx);
            spends.retain(|outpoint| waiting.contains(outpoint));
            if spends.is_empty() || !tx.id().eq_ignore_ascii_case(txid) {
                continue;
            }
            for outpoint in &spends {
                spend(&mut *conn, user_id, *here, outpoint, waits).await?;
            }
        }
    }
    Ok(())
}

/// The user's coin at an outpoint is spent by this store's transaction
/// `here`, where no spender is recorded or the recorded one is `failed`.
async fn spend(
    conn: &mut SqliteConnection,
    user_id: i64,
    here: i64,
    (txid, vout): &(String, u32),
    waits: &mut Waits,
) -> Result<()> {
    let spent: Vec<i64> = sqlx::query_scalar(
        "UPDATE outputs SET spendable = 0, spent_by = ? \
         WHERE transaction_id IN (SELECT transaction_id FROM transactions WHERE txid = ? AND user_id = ?) \
           AND vout = ? AND user_id = ? \
           AND (spent_by IS NULL \
                OR spent_by IN (SELECT transaction_id FROM transactions WHERE status = 'failed')) \
         RETURNING output_id",
    )
    .bind(here)
    .bind(txid)
    .bind(user_id)
    .bind(i64::from(*vout))
    .bind(user_id)
    .fetch_all(&mut *conn)
    .await?;
    for output in spent {
        waits.resolve(output);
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
