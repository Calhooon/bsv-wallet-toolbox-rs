//! The change withheld from a user's picks and listings (`contested_change`),
//! kept between two reads. To read it costs time with the records and with
//! what is built on the transactions they name, and few writes change it.
//!
//! WHAT IS KEPT IS DROPPED ONLY BY A WRITE THAT CAN CHANGE IT. Every write of
//! this store is made on the writer's one connection, which tells of each row
//! as it is written ([`Changes`]); a read looks at the rows written since the
//! last one ([`ReadFrom::holds`]). A write of another connection, of this
//! process or another, tells no more than that there was one (SQLite's
//! `data_version`, on the same connection), and drops everything.
//!
//! The writer is asked between two writes, never during one: a read that
//! finds it at work for longer than [`PATIENCE`] reads the withheld change
//! anew and keeps nothing. A write reads it on its own connection, not here.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use sqlx::sqlite::{SqliteOperation, UpdateHookResult};
use sqlx::{Sqlite, SqliteConnection};

use super::list_outputs::READ;
use super::StorageSqlx;
use crate::error::Result;
use crate::storage::sqlx::amounts::IS_COIN;
use crate::storage::sqlx::contested_change::{
    said_on, withheld_from_on, Makers, ReadFrom, Written, ANY_RECORD,
};

/// How long a read waits for the writer. The tests say what is kept once the
/// writer is had, so theirs is no measure of the machine's load.
const PATIENCE: std::time::Duration =
    std::time::Duration::from_millis(if cfg!(test) { 1_000 } else { 2 });

/// The most rows written between two reads that are looked at one by one.
const LOOKED_AT: usize = 256;

/// The rows the writer's connections wrote last: its tables that the
/// withheld change is read from.
#[derive(Default)]
pub(super) struct Changes {
    /// How many writer connections were opened: one before this one may have
    /// written what it told nobody of.
    connection: u64,
    /// How many rows were ever told of; `last` are the last of them.
    told: u64,
    last: VecDeque<(Table, bool, i64)>,
}

#[derive(Clone, Copy)]
enum Table {
    Transactions,
    Outputs,
    MonitorEvents,
    ProvenTxs,
    ProvenTxReqs,
    ProofRootChecks,
    BroadcastSeen,
}

impl Changes {
    fn tell(&mut self, row: &UpdateHookResult<'_>) {
        let table = match row.table {
            "transactions" => Table::Transactions,
            "outputs" => Table::Outputs,
            "monitor_events" => Table::MonitorEvents,
            "proven_txs" => Table::ProvenTxs,
            "proven_tx_reqs" => Table::ProvenTxReqs,
            "proof_root_checks" => Table::ProofRootChecks,
            "broadcast_seen" => Table::BroadcastSeen,
            _ => return,
        };
        self.told = self.told.saturating_add(1);
        if self.last.len() == LOOKED_AT {
            self.last.pop_front();
        }
        let deleted = row.operation == SqliteOperation::Delete;
        self.last.push_back((table, deleted, row.rowid));
    }

    /// The rows told of after the first `told`; `None` where they are not all
    /// here, or one was deleted that can no longer be looked at.
    fn since(&self, told: u64) -> Option<Written> {
        let new = usize::try_from(self.told.checked_sub(told)?).ok()?;
        let mut written = Written::default();
        for (table, deleted, id) in self.last.range(self.last.len().checked_sub(new)?..) {
            if *deleted && !matches!(table, Table::Transactions) {
                return None;
            }
            match table {
                Table::Transactions => written.transactions.push(*id),
                Table::Outputs => written.outputs.push(*id),
                Table::MonitorEvents => written.monitor_events.push(*id),
                Table::ProvenTxs => written.proven_txs.push(*id),
                Table::ProvenTxReqs => written.proven_tx_reqs.push(*id),
                Table::ProofRootChecks => written.proof_root_checks.push(*id),
                Table::BroadcastSeen => written.broadcast_seen.push(*id),
            }
        }
        Some(written)
    }
}

fn open(changes: &Mutex<Changes>) -> std::sync::MutexGuard<'_, Changes> {
    // A count and a list, whole between two statements.
    changes.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Has `conn`, a new writer connection, tell `changes` of each row it writes.
pub(super) async fn tell_changes(
    conn: &mut SqliteConnection,
    changes: Arc<Mutex<Changes>>,
) -> std::result::Result<(), sqlx::Error> {
    {
        let mut changes = open(&changes);
        changes.connection = changes.connection.saturating_add(1);
    }
    let mut handle = conn.lock_handle().await?;
    handle.set_update_hook(move |row| open(&changes).tell(&row));
    Ok(())
}

/// What is withheld from one user at one moment of the store.
#[derive(Default)]
pub(in crate::storage::sqlx) struct Withheld {
    /// The outputs, by number.
    pub ids: Vec<i64>,
    /// The transactions, each with who holds the coin it lost.
    pub makers: Makers,
    /// How many of them a listing would count, by basket.
    counted: HashMap<Option<i64>, u32>,
    /// What it was read from; `None` where the store held no record.
    from: Option<ReadFrom>,
}

impl Withheld {
    async fn read_on(conn: &mut SqliteConnection, user_id: i64) -> Result<Self> {
        let Some(held_back) = withheld_from_on(conn, user_id).await? else {
            return Ok(Self::default());
        };
        let (ids, makers) = (held_back.coins, held_back.makers);
        let from = Some(held_back.from);
        if ids.is_empty() {
            return Ok(Self {
                makers,
                from,
                ..Self::default()
            });
        }
        let counted: Vec<(Option<i64>, u32)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT o.basket_id, COUNT(*) FROM json_each(?1) w \
             CROSS JOIN outputs o ON o.output_id = w.value \
             CROSS JOIN transactions t ON t.transaction_id = o.transaction_id \
             WHERE {READ} AND {IS_COIN} GROUP BY o.basket_id"
        )))
        .bind(serde_json::to_string(&ids)?)
        .fetch_all(&mut *conn)
        .await?;
        Ok(Self {
            ids,
            makers,
            counted: counted.into_iter().collect(),
            from,
        })
    }

    /// Whether one comes ahead of the output `last` in a listing by `order`
    /// (`ASC` or `DESC`), or is it.
    pub fn any_up_to(&self, last: i64, order: &str) -> bool {
        // In order, as they were read.
        match order {
            "DESC" => self.ids.last().is_some_and(|id| *id >= last),
            _ => self.ids.first().is_some_and(|id| *id <= last),
        }
    }

    /// How many a listing of `basket_id`, or of every basket, would count.
    pub fn counted(&self, basket_id: Option<i64>) -> u32 {
        match basket_id {
            Some(_) => self.counted.get(&basket_id).copied().unwrap_or_default(),
            None => self.counted.values().sum(),
        }
    }
}

/// A moment between two writes.
#[derive(Clone, Copy)]
struct Moment {
    connection: u64,
    /// `data_version`: what others wrote.
    others: i64,
    told: u64,
}

/// What was read, by user, and the moment up to which it holds.
pub(super) struct Kept {
    at: Moment,
    users: HashMap<i64, Arc<Withheld>>,
}

impl StorageSqlx {
    /// What is withheld from `user_id` now.
    pub(in crate::storage::sqlx) async fn withheld_change_of(
        &self,
        user_id: i64,
    ) -> Result<Arc<Withheld>> {
        let mut slot = self.withheld.lock().await;
        if slot.is_none() {
            let any: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {ANY_RECORD}")))
                .fetch_one(self.pool())
                .await?;
            if !any {
                return Ok(Arc::default());
            }
        }
        let now = match self.writer_between_writes().await {
            Some(mut writer) => Some(self.brought_up_to_date(&mut writer, &mut slot).await?),
            None => None,
        };
        if now.is_some() {
            if let Some(known) = slot.as_ref().and_then(|kept| kept.users.get(&user_id)) {
                return Ok(Arc::clone(known));
            }
        }
        // After the moment: a write between the two is looked at next time.
        let mut reader = self.pool().acquire().await?;
        let read = Arc::new(Withheld::read_on(&mut reader, user_id).await?);
        if let Some(at) = now {
            if read.from.is_none() {
                *slot = None;
            } else {
                let kept = slot.get_or_insert_with(|| Kept {
                    at,
                    users: HashMap::new(),
                });
                kept.users.insert(user_id, Arc::clone(&read));
            }
        }
        Ok(read)
    }

    async fn writer_between_writes(&self) -> Option<sqlx::pool::PoolConnection<Sqlite>> {
        let writer = tokio::time::timeout(PATIENCE, self.writer().acquire()).await;
        writer.ok()?.ok()
    }

    /// Drops what the writes since `slot`'s moment can have changed, and
    /// answers the moment it holds up to now.
    async fn brought_up_to_date(
        &self,
        writer: &mut SqliteConnection,
        slot: &mut Option<Kept>,
    ) -> Result<Moment> {
        let (connection, told, written) = {
            let changes = open(&self.changes);
            let same = slot
                .as_ref()
                .filter(|kept| kept.at.connection == changes.connection);
            let written = same.and_then(|kept| changes.since(kept.at.told));
            (changes.connection, changes.told, written)
        };
        let whole = written.is_some();
        // Taken out while it is looked at: an error, or a call given up half
        // way, drops it.
        let kept = slot.take();
        let (others, said) = said_on(writer, written.unwrap_or_default()).await?;
        let now = Moment {
            connection,
            others,
            told,
        };
        if let Some(mut kept) = kept.filter(|kept| whole && kept.at.others == others) {
            kept.at = now;
            kept.users
                .retain(|_, withheld| withheld.from.as_ref().is_some_and(|from| from.holds(&said)));
            *slot = Some(kept);
        }
        Ok(now)
    }
}

#[cfg(test)]
#[path = "withheld_tests.rs"]
mod tests;
