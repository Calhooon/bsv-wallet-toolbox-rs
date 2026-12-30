//! THE COINS TWO STANDING TRANSACTIONS SPEND, looked for once a store at its
//! opening ([`StorageSqlx::record_shared_coins`]).
//!
//! This version records such a pair in the write in which the second comes to
//! stand (`contested_change`). An earlier one recorded those alone whose coin
//! the store holds a row of, or none, and counts and offers both. So the first
//! opening reads the index of inputs (`tx_inputs`) through for each coin that
//! more than one transaction names, and records those of them that stand. A
//! mark (`monitor_state`) says that this is done, and every later opening
//! reads the mark alone. Of the bytes an earlier version writes after that, an
//! opening records the pairs as it indexes them (`unread_bytes::read_on`).
//! Where the whole index is read in again the mark is taken away.
//!
//! NOT FOUND: a pair an earlier version made since the mark by bringing back a
//! payment that had failed, whose bytes were indexed before.

use std::collections::BTreeMap;

use sqlx::SqliteConnection;

use super::super::spends::{who_spends, Outpoint, Spender, NO_TRANSACTION};
use super::super::stored_rows::{fits, get, Unreadable};
use super::super::{contested_change, whole_index};
use super::{commit, Result, StorageSqlx};

/// The `monitor_state` key that is there once the index was read through.
const LOOKED_FOR: &str = "shared_coins_recorded";

/// Whether the index is still to be read through: it holds something, and no
/// mark says that it was.
const TO_LOOK_FOR: &str = "SELECT NOT EXISTS (SELECT 1 FROM monitor_state WHERE key = ?) \
    AND EXISTS (SELECT 1 FROM tx_inputs)";

/// The coins more than one transaction names, in the order of the index's own
/// key. A coinbase indexed by an earlier build names none.
const NAMED_TWICE: &str = "SELECT source_txid, source_vout FROM tx_inputs \
    WHERE vin IS NOT NULL AND source_txid NOT IN ('', ?) \
    GROUP BY source_txid, source_vout HAVING COUNT(*) > 1";

/// The index is to be read through again at this opening.
pub(in crate::storage::sqlx) async fn look_for_shared_coins_again_on(
    conn: &mut SqliteConnection,
) -> Result<()> {
    sqlx::query("DELETE FROM monitor_state WHERE key = ?")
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
        match self.write_the_shared(left).await {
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
    async fn write_the_shared(&self, left: &mut Unreadable) -> Result<()> {
        let mut writer = self.impatient_writer().await?;
        let mut write = self.begin_at_opening(&mut writer).await?;
        *left = Unreadable::default();
        let now = chrono::Utc::now();
        for (user_id, spending) in shared_on(&mut write, left).await? {
            contested_change::record_shared_on(&mut write, user_id, spending, now).await?;
        }
        if left.is_empty() {
            whole_index::set_on(&mut write, LOOKED_FOR, 1).await?;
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
    let mut shared = BTreeMap::new();
    if coins.is_empty() {
        return Ok(shared);
    }
    let users: Vec<i64> = sqlx::query_scalar("SELECT user_id FROM users ORDER BY user_id")
        .fetch_all(&mut *conn)
        .await?;
    for user_id in users {
        let mut spending = Vec::new();
        match who_spends(conn, user_id, &coins, None).await {
            Ok(spenders) => {
                for (coin, spenders) in coins.iter().zip(spenders) {
                    spending.extend(pairs(coin, &spenders));
                }
            }
            // One row on the way of one coin: the others are asked one by one.
            Err(_) => {
                for coin in &coins {
                    match who_spends(conn, user_id, std::slice::from_ref(coin), None).await {
                        Ok(mut spenders) => spending.extend(pairs(coin, &spenders.remove(0))),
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

/// Each of the `spenders` with the `coin`, where it is more than one.
fn pairs(coin: &Outpoint, spenders: &[Spender]) -> Vec<(i64, Outpoint)> {
    let shared = spenders.iter().filter(|_| spenders.len() > 1);
    shared
        .map(|spender| (spender.transaction_id, coin.clone()))
        .collect()
}

#[cfg(test)]
#[path = "shared_coins_tests.rs"]
mod tests;
