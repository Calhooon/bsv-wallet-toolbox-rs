//! THE COINS TWO STANDING TRANSACTIONS SPEND, looked for once a store at its
//! opening, and again where the index is read in again
//! ([`StorageSqlx::record_shared_coins`]).
//!
//! This version records such a pair in the write in which the second comes to
//! stand (`contested_change`). An earlier one recorded those alone whose coin
//! the store holds a row of, or none, and counts and offers both. So the first
//! opening reads the index of inputs (`tx_inputs`) through for each coin that
//! more than one transaction names, and for each that an action not signed yet
//! holds by its row and another names, and records those of them that stand. A
//! mark says that this is done, and every later opening reads the mark alone.
//! It is a row of `monitor_events`, beside the records it speaks of: whatever
//! empties that table takes it too (an earlier version's `destroy` leaves
//! `monitor_state` and the index). Of the bytes an earlier version writes after that, an
//! opening records the pairs as it indexes them (`unread_bytes::end_note_on`).
//! Where the whole index is read in again the mark is taken away.
//!
//! NOT FOUND: a pair an earlier version made since the mark by bringing back a
//! payment that had failed, whose bytes were indexed before. The write that
//! brings it back is that version's, which leaves no record and moves nothing
//! an opening reads but the row's stamp. This version records it once either
//! of the two is written again, or where `StorageSqlx::index_inputs_again` is
//! called, which looks again itself.

use std::collections::{BTreeMap, BTreeSet};

use sqlx::SqliteConnection;

use super::super::contested_change;
use super::super::spends::{who_spends, Outpoint, Spender, NO_TRANSACTION};
use super::super::stored_rows::{fits, get, Unreadable};
use super::{commit, Result, StorageSqlx};

/// The `monitor_events` name of the row that is there once the index was read
/// through. Neither purge deletes it.
pub(in crate::storage::sqlx) const LOOKED_FOR: &str = "sharedCoinsRecorded";

/// Whether the index is still to be read through: it holds something, and no
/// mark says that it was.
const TO_LOOK_FOR: &str = "SELECT NOT EXISTS (SELECT 1 FROM monitor_events WHERE event = ?) \
    AND EXISTS (SELECT 1 FROM tx_inputs)";

/// The coins more than one transaction names, in the order of the index's own
/// key. A coinbase indexed by an earlier build names none.
const NAMED_TWICE: &str = "SELECT source_txid, source_vout FROM tx_inputs \
    WHERE vin IS NOT NULL AND source_txid NOT IN ('', ?) \
    GROUP BY source_txid, source_vout HAVING COUNT(*) > 1";

/// The actions with no bytes that stand and hold, by its row, a coin a
/// transaction names: each with its user and the coin. What such a one spends
/// is in no index.
const HELD_UNSIGNED: &str = "\
    SELECT DISTINCT t.transaction_id, t.user_id, i.source_txid, i.source_vout FROM transactions t \
      CROSS JOIN outputs o ON o.spent_by = t.transaction_id \
      CROSS JOIN transactions maker ON maker.transaction_id = o.transaction_id \
      CROSS JOIN tx_inputs i ON i.source_txid = lower(maker.txid) AND i.source_vout = o.vout \
    WHERE t.status IN ('unsigned', 'unprocessed') AND COALESCE(length(t.raw_tx), 0) = 0 \
      AND t.proven_tx_id IS NULL AND i.vin IS NOT NULL";

/// The index is to be read through again at this opening.
pub(in crate::storage::sqlx) async fn look_for_shared_coins_again_on(
    conn: &mut SqliteConnection,
) -> Result<()> {
    sqlx::query("DELETE FROM monitor_events WHERE event = ?")
        .bind(LOOKED_FOR)
        .execute(conn)
        .await?;
    Ok(())
}

impl StorageSqlx {
    /// At an opening: the records an earlier version did not write of two
    /// standing transactions that spend one coin. No payment ends, no coin
    /// moves and no service is asked.
    ///
    /// A HELP, NEVER A CONDITION OF OPENING, as the records of what stands on
    /// an ended payment are (`ended_roots`): it answers no error. A coin on
    /// whose way a row does not read is left, named in one warning, and the
    /// others go on; where the records cannot be written another warning says
    /// so. In either case the mark is not set, and the next opening looks
    /// again.
    pub(in crate::storage::sqlx) async fn record_shared_coins(&self) {
        let mut left = Unreadable::default();
        let recorded = self.record_the_shared(&mut left).await;
        if let Some((coins, why)) = left.told() {
            tracing::warn!(
                coins,
                why = %why,
                marker = "shared_coin_left_unread",
                "a coin that several payments spend is not looked into where a row does not read"
            );
        }
        if let Err(why) = recorded {
            tracing::warn!(
                error = %why,
                marker = "shared_coin_records_not_written",
                "the payments that spend one coin are not recorded at this opening: the next one does it"
            );
        }
    }

    async fn record_the_shared(&self, left: &mut Unreadable) -> Result<()> {
        let to_look_for: bool = sqlx::query_scalar(TO_LOOK_FOR)
            .bind(LOOKED_FOR)
            .fetch_one(self.pool())
            .await?;
        if !to_look_for {
            return Ok(());
        }
        let shared = shared_on(&mut *self.pool().acquire().await?, left).await?;
        let none = shared.is_empty();
        if none && !left.is_empty() {
            return Ok(());
        }
        // The mark alone waits for no other writer.
        match self.write_the_shared(left, !none).await {
            // With no pair nothing is withheld that should be: a store that
            // cannot be written now is read through again at the next opening.
            Err(why) if none => {
                tracing::debug!(error = %why, "that no two payments share a coin is not noted");
                Ok(())
            }
            written => written,
        }
    }

    /// The write: what is shared is read again under its lock.
    async fn write_the_shared(&self, left: &mut Unreadable, waits: bool) -> Result<()> {
        let mut writer = self.impatient_writer().await?;
        if !waits {
            sqlx::query("PRAGMA busy_timeout = 0")
                .execute(&mut *writer)
                .await?;
        }
        let mut write = self.begin_at_opening(&mut writer).await?;
        *left = Unreadable::default();
        let now = chrono::Utc::now();
        for (user_id, spending) in shared_on(&mut write, left).await? {
            contested_change::record_shared_on(&mut write, user_id, spending, now).await?;
        }
        if left.is_empty() {
            sqlx::query(
                "INSERT INTO monitor_events (event, created_at, updated_at) VALUES (?1, ?2, ?2)",
            )
            .bind(LOOKED_FOR)
            .bind(now)
            .execute(&mut *write)
            .await?;
        }
        commit(write).await
    }
}

/// Of each user, the coins two or more transactions that stand spend: each of
/// those with the coin. A coin that cannot be judged goes to `left`.
async fn shared_on(
    conn: &mut SqliteConnection,
    left: &mut Unreadable,
) -> Result<BTreeMap<i64, Vec<(i64, Outpoint)>>> {
    let rows = sqlx::query(NAMED_TWICE)
        .bind(NO_TRANSACTION)
        .fetch_all(&mut *conn)
        .await?;
    let mut coins: Vec<Outpoint> = Vec::new();
    for row in &rows {
        match coin_of(row) {
            Ok(coin) => coins.push(coin),
            Err(why) => left.leave(format!("a coin of the index of inputs is left: {why}")),
        }
    }
    let mut shared: BTreeMap<i64, Vec<(i64, Outpoint)>> = BTreeMap::new();
    let held = sqlx::query(HELD_UNSIGNED).fetch_all(&mut *conn).await?;
    let mut held_by: BTreeMap<(i64, Outpoint), i64> = BTreeMap::new();
    for row in &held {
        let read = |row| -> Result<(i64, Outpoint, i64)> {
            Ok((
                get(row, "user_id")?,
                coin_of(row)?,
                get(row, "transaction_id")?,
            ))
        };
        match read(row) {
            Ok((user_id, coin, by)) => {
                coins.push(coin.clone());
                held_by.insert((user_id, coin), by);
            }
            Err(why) => left.leave(format!("a coin an action holds is left: {why}")),
        }
    }
    if coins.is_empty() {
        return Ok(shared);
    }
    coins.sort_unstable();
    coins.dedup();
    let users: Vec<i64> = sqlx::query_scalar("SELECT user_id FROM users ORDER BY user_id")
        .fetch_all(&mut *conn)
        .await?;
    for user_id in users {
        let mut spending = Vec::new();
        match who_spends(conn, user_id, &coins, None).await {
            Ok(spenders) => {
                for (coin, spenders) in coins.iter().zip(spenders) {
                    let held = held_by.get(&(user_id, coin.clone()));
                    spending.extend(pairs(coin, &spenders, held));
                }
            }
            // One row on the way of one coin: the others are asked one by one.
            Err(_) => {
                for coin in &coins {
                    match who_spends(conn, user_id, std::slice::from_ref(coin), None).await {
                        Ok(mut spenders) => {
                            let held = held_by.get(&(user_id, coin.clone()));
                            spending.extend(pairs(coin, &spenders.remove(0), held));
                        }
                        Err(why) => {
                            let (txid, vout) = coin;
                            left.leave(format!("the coin {txid}.{vout} is left: {why}"));
                        }
                    }
                }
            }
        }
        if !spending.is_empty() {
            shared.insert(user_id, spending);
        }
    }
    Ok(shared)
}

fn coin_of(row: &sqlx::sqlite::SqliteRow) -> Result<Outpoint> {
    let txid: String = get(row, "source_txid")?;
    let vout = fits("tx_inputs", "source_vout", get(row, "source_vout")?)?;
    Ok((txid, vout))
}

/// Each of the `spenders` with the `coin`, and the action not signed that
/// holds it, where they are more than one.
fn pairs(coin: &Outpoint, spenders: &[Spender], held: Option<&i64>) -> Vec<(i64, Outpoint)> {
    let spenders = spenders.iter().map(|spender| spender.transaction_id);
    let all: BTreeSet<i64> = spenders.chain(held.copied()).collect();
    if all.len() < 2 {
        return Vec::new();
    }
    all.into_iter().map(|by| (by, coin.clone())).collect()
}

#[cfg(test)]
#[path = "shared_coins_tests.rs"]
mod tests;
