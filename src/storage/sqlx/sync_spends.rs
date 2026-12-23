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
//! - Spends are settled when all of a run's rows are in ([`settle_run`]): a
//!   coin with no spender, or a `failed` one, that the bytes of a transaction
//!   held here (not `failed`) spend is spent by it. So the size of a chunk
//!   never changes the result. Until then a coin that a transaction of the
//!   chunk or a pending one spends is only closed ([`close_spent`]), so that a
//!   run cut short does not offer it.
//! - A coin the sender holds closed (not spendable) is stored closed. It
//!   AWAITS a spender its sender's row names and this store does not hold yet:
//!   the sync's stored map keeps it ([`Waits`]), the spender is set when it
//!   arrives ([`settle_named`]), and until then nothing here that opens a
//!   transaction's own outputs opens it ([`awaited_outputs`]).
//! - A closed coin with no spender named waits only where its own transaction
//!   is signed and not `failed` at the sender: something spent it there, and
//!   the sender does not say what. A coin that is closed because its own
//!   transaction is not signed, or `failed`, waits for nothing: its own
//!   transaction's state opens it.
//! - A newer output row's `txid` is written by the merge (`sync.rs`).

#[cfg(test)]
#[path = "sync_spends_tests.rs"]
mod tests;

use std::collections::{HashMap, HashSet};

use sqlx::SqliteConnection;

use super::internalize_action::extract_input_outpoints;
use crate::error::Result;
use crate::storage::entities::TransactionStatus;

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
/// (`waits`), after `merged`. `void`: the coin's transaction is `failed` or not
/// signed at the sender, which closes the coin unspent.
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

/// The bytes of a transaction `t`, its proof row's (`p`) where a purge
/// cleared its own.
const BYTES: &str = "COALESCE(NULLIF(t.raw_tx, X''), p.raw_tx)";

/// The outpoints for which `asked` that the transaction `raw`, bytes of the
/// row of `txid`, spends: none where they do not hash to it.
fn spends(txid: &str, raw: &[u8], asked: impl Fn(&(String, u32)) -> bool) -> Vec<(String, u32)> {
    let Ok(tx) = bsv_rs::transaction::Transaction::from_binary(raw) else {
        return Vec::new();
    };
    let mut spends = extract_input_outpoints(&tx);
    spends.retain(asked);
    if !spends.is_empty() && !tx.id().eq_ignore_ascii_case(txid) {
        spends.clear();
    }
    spends
}

/// Closes each offered coin of the user that a transaction held here, not
/// `failed`, spends by its bytes: a coin of any transaction of `brought`,
/// the chunk's own rows here, and a coin of `opened`, those the chunk's rows
/// opened, each output here with its outpoint, that a pending transaction
/// spends. Pending is neither `failed` nor `completed`, the words listed so
/// that the status index finds them: one read a chunk, matched in memory.
/// The spender is recorded at the end of the run ([`settle_run`]).
pub(super) async fn close_spent(
    conn: &mut SqliteConnection,
    user_id: i64,
    brought: &[i64],
    opened: &[(i64, &str, u32)],
) -> Result<()> {
    if !brought.is_empty() {
        let rows: Vec<(String, Vec<u8>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT t.txid, {BYTES} AS raw \
             FROM transactions t LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
             WHERE t.transaction_id IN (SELECT value FROM json_each(?)) \
               AND t.status <> 'failed' AND t.txid IS NOT NULL AND raw IS NOT NULL"
        )))
        .bind(serde_json::to_string(brought)?)
        .fetch_all(&mut *conn)
        .await?;
        for (txid, raw) in &rows {
            // `+`: found by its transaction, not among every offered coin.
            for (source, vout) in spends(txid, raw, |_| true) {
                sqlx::query(
                    "UPDATE outputs SET spendable = 0 \
                     WHERE transaction_id IN (SELECT transaction_id FROM transactions \
                                              WHERE txid = ? AND user_id = ?) \
                       AND vout = ? AND +spendable = 1",
                )
                .bind(source)
                .bind(user_id)
                .bind(i64::from(vout))
                .execute(&mut *conn)
                .await?;
            }
        }
    }
    if opened.is_empty() {
        return Ok(());
    }
    let mut coins: HashMap<_, Vec<i64>> = HashMap::new();
    for &(output, txid, vout) in opened {
        (coins.entry((txid.to_ascii_lowercase(), vout)).or_default()).push(output);
    }
    let pending: Vec<(String, Vec<u8>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT t.txid, {BYTES} AS raw \
         FROM transactions t LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
         WHERE t.status IN ('unprocessed', 'sending', 'unproven', 'unsigned', 'nosend', \
                            'nonfinal', 'unfail') \
           AND t.user_id = ? AND t.txid IS NOT NULL AND raw IS NOT NULL"
    )))
    .bind(user_id)
    .fetch_all(&mut *conn)
    .await?;
    let spent: Vec<i64> = (pending.iter())
        .flat_map(|(txid, raw)| spends(txid, raw, |outpoint| coins.contains_key(outpoint)))
        .flat_map(|outpoint| coins[&outpoint].iter().copied())
        .collect();
    if !spent.is_empty() {
        sqlx::query(
            "UPDATE outputs SET spendable = 0 \
             WHERE output_id IN (SELECT value FROM json_each(?))",
        )
        .bind(serde_json::to_string(&spent)?)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// The end of a run, every row of it in: each coin of the user with no
/// spender, or a `failed` one, that the bytes of a transaction held here
/// spend is spent by it, whichever chunk or sync brought the two; a
/// `completed` one ahead of the others, then the first stored. One pass over
/// the user's transactions.
pub(super) async fn settle_run(
    conn: &mut SqliteConnection,
    user_id: i64,
    waits: &mut Waits,
) -> Result<()> {
    const PAGE: i64 = 500;
    let coins: Vec<(String, u32, i64)> = sqlx::query_as(
        "SELECT t.txid, o.vout, o.output_id FROM outputs o \
         JOIN transactions t ON t.transaction_id = o.transaction_id \
         WHERE o.user_id = ? AND t.txid IS NOT NULL \
           AND (o.spent_by IS NULL OR o.spent_by IN \
                (SELECT transaction_id FROM transactions WHERE status = 'failed'))",
    )
    .bind(user_id)
    .fetch_all(&mut *conn)
    .await?;
    let mut unspent: HashMap<(String, u32), Vec<i64>> = HashMap::new();
    for (txid, vout, output) in coins {
        (unspent
            .entry((txid.to_ascii_lowercase(), vout))
            .or_default())
        .push(output);
    }
    // Each coin's spender, and whether that is completed.
    let mut spenders: HashMap<i64, (i64, bool)> = HashMap::new();
    let mut after = 0;
    while !unspent.is_empty() {
        type Row = (i64, String, bool, Option<Vec<u8>>);
        let page: Vec<Row> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT t.transaction_id, t.txid, t.status = 'completed', {BYTES} \
             FROM transactions t LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
             WHERE t.user_id = ? AND t.transaction_id > ? AND t.status <> 'failed' \
               AND t.txid IS NOT NULL \
             ORDER BY t.transaction_id LIMIT ?"
        )))
        .bind(user_id)
        .bind(after)
        .bind(PAGE)
        .fetch_all(&mut *conn)
        .await?;
        let Some((last, ..)) = page.last() else { break };
        after = *last;
        for (here, txid, completed, raw) in &page {
            let asked = |outpoint: &_| unspent.contains_key(outpoint);
            for outpoint in raw.iter().flat_map(|raw| spends(txid, raw, asked)) {
                for output in unspent.get(&outpoint).into_iter().flatten() {
                    let spender = spenders.entry(*output).or_insert((*here, *completed));
                    if *completed && !spender.1 {
                        *spender = (*here, true);
                    }
                }
            }
        }
    }
    for (output, (here, _)) in spenders {
        sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE output_id = ?")
            .bind(here)
            .bind(output)
            .execute(&mut *conn)
            .await?;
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
