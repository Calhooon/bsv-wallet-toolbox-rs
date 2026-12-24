//! THE INDEX OF INPUTS IS WHOLE BEFORE THE STORE IS USED.
//!
//! `tx_inputs` (migration 010) says what each transaction spends, written in
//! the write that stores its bytes. A version from before 010 wrote none, so
//! the store's opening (`make_available`, `migrate`) reads into the index the
//! bytes of every row it holds, once, before any call is served
//! ([`StorageSqlx::make_index_whole`]). From then on each question of `spends`
//! is answered from the index alone.
//!
//! IN BATCHES, each a write of its own with the writer let go between two, so
//! another process waits for one batch at the most. A MARK for each table
//! (`monitor_state`) says the last row read and moves in the batch's write:
//! an opening that is stopped is gone on with by the next. A last mark says
//! the index is whole; an opening that finds it reads nothing else and writes
//! nothing.
//!
//! What it cannot see: rows that a version from before 010, which does not
//! read the writer floor, writes to the store after that.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use sqlx::SqliteConnection;

use super::recovery_records::{input_rows, write_inputs_on, InputRow};
use super::storage_sqlx::StorageSqlx;
use crate::error::Result;

/// The tables that hold a transaction's bytes, each with its row number.
/// `transactions` is first: a copy it holds is not read again from another.
const HOLDERS: [(&str, &str); 3] = [
    ("transactions", "transaction_id"),
    ("proven_txs", "proven_tx_id"),
    ("proven_tx_reqs", "proven_tx_req_id"),
];

/// The `monitor_state` key that says the index is whole.
const WHOLE: &str = "tx_inputs_whole";

/// The rows of one table one write reads, and the inputs it stops at. A coin's
/// txid is random, so a write touches pages all over the index and the next
/// one the same pages again: a few large writes take a third of the time of
/// many small ones. No transaction's bytes are kept past their reading.
const BATCH: i64 = if cfg!(test) { 1_000 } else { 10_000 };
const BATCH_INPUTS: usize = 100_000;

/// SQLite's page cache of the writer while the index is made whole (KiB, as
/// `PRAGMA cache_size` takes it).
const CACHE: i64 = -65_536;

/// How often a long reading says how far it is.
const TELL_EVERY: Duration = Duration::from_secs(5);

/// The `monitor_state` key of a table's mark.
fn mark(table: &str) -> String {
    format!("tx_inputs_read_to:{table}")
}

/// The next `?1` rows of the table past its mark, in their order: a row's
/// number, its txid and its bytes, NULL where `transactions` holds them too.
fn next_sql(table: &str, id: &str) -> String {
    let bytes = match table {
        "transactions" => "raw_tx".to_string(),
        _ => "CASE WHEN NOT EXISTS (SELECT 1 FROM transactions t \
                WHERE t.txid = h.txid AND length(t.raw_tx) > 0) THEN raw_tx END"
            .to_string(),
    };
    format!(
        "SELECT {id}, COALESCE(txid, ''), {bytes} FROM {table} h \
         WHERE {id} > COALESCE((SELECT value FROM monitor_state WHERE key = '{}'), 0) \
         ORDER BY {id} LIMIT ?1",
        mark(table)
    )
}

async fn set_on(conn: &mut SqliteConnection, key: &str, value: i64) -> Result<()> {
    sqlx::query(
        "INSERT INTO monitor_state (key, value) VALUES (?, ?) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
    )
    .bind(key)
    .bind(value)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

impl StorageSqlx {
    /// Reads the bytes of every row the store holds into the index, unless it
    /// is whole (see the module). Its error is the opening's.
    pub(crate) async fn make_index_whole(&self) -> Result<()> {
        let whole: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM monitor_state WHERE key = ?)")
                .bind(WHOLE)
                .fetch_one(self.pool())
                .await?;
        if whole {
            return Ok(());
        }
        let was = self.set_cache(CACHE).await?;
        let read = self.read_all_in().await;
        self.set_cache(was).await?;
        read
    }

    /// Sets the writer's page cache; answers what it was.
    async fn set_cache(&self, to: i64) -> Result<i64> {
        let mut conn = self.writer_conn().await?;
        let was = sqlx::query_scalar("PRAGMA cache_size")
            .fetch_one(&mut *conn)
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!("PRAGMA cache_size = {to}")))
            .execute(&mut *conn)
            .await?;
        Ok(was)
    }

    async fn read_all_in(&self) -> Result<()> {
        let began = Instant::now();
        let mut told = Instant::now();
        let mut read: u64 = 0;
        for (table, id) in HOLDERS {
            let last: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT COALESCE(MAX({id}), 0) FROM {table}"
            )))
            .fetch_one(self.pool())
            .await?;
            while let Some((rows, to)) = self.index_a_batch(table, id).await? {
                read += rows;
                if told.elapsed() >= TELL_EVERY {
                    told = Instant::now();
                    tracing::info!(
                        table,
                        row = to,
                        of = last,
                        rows_read = read,
                        "indexing what the stored transactions spend, once a store: the wallet opens when it is done"
                    );
                }
            }
        }
        // Rows another process wrote meanwhile are its own to index, or, by
        // a version from before 010, past the marks: read here, in the write
        // that says the index is whole. Then what could not be read is looked
        // for in the store's other copies.
        let mut write = self.write_tx().await?;
        for (table, id) in HOLDERS {
            while index_on(&mut write, table, id).await?.is_some() {}
        }
        super::unread_bytes::settle_on(&mut write).await?;
        set_on(&mut write, WHOLE, 1).await?;
        super::storage_sqlx::commit(write).await?;
        if read > 0 {
            tracing::info!(
                rows_read = read,
                seconds = began.elapsed().as_secs_f64(),
                "what the stored transactions spend is indexed"
            );
        }
        Ok(())
    }

    /// One batch of `table` in a write of its own; see [`index_on`].
    async fn index_a_batch(&self, table: &str, id: &str) -> Result<Option<(u64, i64)>> {
        let mut write = self.write_tx().await?;
        let read = index_on(&mut write, table, id).await?;
        super::storage_sqlx::commit(write).await?;
        Ok(read)
    }
}

/// Reads the next batch of `table` into the index and moves its mark: how
/// many rows it read and the last one's number, `None` with none left.
async fn index_on(
    conn: &mut SqliteConnection,
    table: &str,
    id: &str,
) -> Result<Option<(u64, i64)>> {
    let sql = next_sql(table, id);
    let mut rows = sqlx::query_as::<_, (i64, String, Option<Vec<u8>>)>(sqlx::AssertSqlSafe(sql))
        .bind(BATCH)
        .fetch(&mut *conn);
    let (mut read, mut to) = (0, 0);
    // In the index's own order, so that the write passes over it once.
    let mut inputs: BTreeSet<InputRow> = BTreeSet::new();
    let mut unread = BTreeSet::new();
    while inputs.len() < BATCH_INPUTS {
        let Some((row, txid, raw)) = rows.try_next().await? else {
            break;
        };
        (read, to) = (read + 1, row);
        let txid = txid.to_ascii_lowercase();
        let Some(raw) = raw.filter(|raw| !raw.is_empty() && !txid.is_empty()) else {
            continue;
        };
        match input_rows(&txid, &raw) {
            Some(rows) => inputs.extend(rows),
            None => {
                unread.insert(txid);
            }
        }
    }
    drop(rows);
    if read == 0 {
        return Ok(None);
    }
    let inputs: Vec<InputRow> = inputs.into_iter().collect();
    write_inputs_on(conn, &inputs).await?;
    for txid in &unread {
        super::unread_bytes::note_on(conn, txid).await?;
    }
    set_on(conn, &mark(table), to).await?;
    Ok(Some((read, to)))
}

#[cfg(test)]
#[path = "whole_index_tests.rs"]
pub(super) mod tests;
