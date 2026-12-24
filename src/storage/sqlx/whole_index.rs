//! THE INDEX OF INPUTS IS WHOLE AT EVERY OPENING.
//!
//! `tx_inputs` (migration 010) says what each transaction spends, written in
//! the write that stores its bytes. A version from before 010 writes none, and
//! may have the store before this one does and again after it. So
//! `make_available` and `migrate` end with every byte the store holds read into
//! the index, before any call is served ([`StorageSqlx::make_index_whole`]),
//! and each question of `spends` is answered from the index alone.
//!
//! WHO WROTE SINCE IS TOLD BY THE STORE. Triggers on the three tables that
//! hold bytes ([`triggers`]) note the txid of a row whose bytes or txid are
//! new or changed, in the write that does it and whichever version makes it:
//! SQLite runs them, not this crate. A door of this version indexes the bytes
//! and takes the note back in the same write (`recovery_records`), so what an
//! opening finds noted is another's, and it is read then: one seek where there
//! is none. No clock is asked. `updated_at` would not do: an older version's
//! sync stores the stamp another host sent, and in one place adds bytes to a
//! row and leaves its stamp alone.
//!
//! WHAT WAS THERE BEFORE THE TRIGGERS is read once, from the first row, after
//! they are made; a store found without them (never opened by this version, or
//! made again by an older one) starts there. IN BATCHES, each a write of its
//! own with the writer let go between two, so another process waits for one
//! batch at the most. A MARK for each table (`monitor_state`) says the last row
//! read and moves in the batch's write: an opening that is stopped is gone on
//! with by the next. A last mark says that this reading is over.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use sqlx::SqliteConnection;

use super::recovery_records::{input_rows, write_inputs_on, InputRow};
use super::storage_sqlx::StorageSqlx;
use super::unread_bytes::{read_written_on, WRITTEN};
use crate::error::Result;

/// The tables that hold a transaction's bytes, each with its row number.
/// `transactions` is first: a copy it holds is not read again from another.
const HOLDERS: [(&str, &str); 3] = [
    ("transactions", "transaction_id"),
    ("proven_txs", "proven_tx_id"),
    ("proven_tx_reqs", "proven_tx_req_id"),
];

/// The `monitor_state` key that says the rows from before the triggers are read.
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

/// The noted transactions one write reads.
const NOTED: i64 = 1_000;

/// How often a long reading says how far it is.
const TELL_EVERY: Duration = Duration::from_secs(5);

/// The `monitor_state` key of a table's mark.
fn mark(table: &str) -> String {
    format!("tx_inputs_read_to:{table}")
}

/// The triggers that note the txid of bytes written (`unread_bytes::WRITTEN`),
/// each with its name: for each table that holds them, on a new row and on one
/// whose bytes or txid change. Bytes a row of `transactions` holds too are that
/// row's to note.
fn triggers() -> Vec<(String, String)> {
    let mut made = Vec::new();
    for (table, _) in HOLDERS {
        let held = match table {
            "transactions" => "",
            _ => {
                "AND NOT EXISTS (SELECT 1 FROM transactions t \
                   WHERE t.txid = NEW.txid AND t.raw_tx = NEW.raw_tx) "
            }
        };
        for (on, event, changed) in [
            ("new", "INSERT", ""),
            (
                "changed",
                "UPDATE OF raw_tx, txid",
                "AND (NEW.raw_tx IS NOT OLD.raw_tx OR NEW.txid IS NOT OLD.txid) ",
            ),
        ] {
            let name = format!("tx_inputs_{on}_{table}");
            let sql = format!(
                "CREATE TRIGGER {name} AFTER {event} ON {table} \
                 WHEN length(NEW.raw_tx) > 0 AND length(NEW.txid) > 0 {changed}{held}\
                 BEGIN INSERT INTO tx_inputs (source_txid, source_vout, txid) \
                   SELECT '', {WRITTEN}, lower(NEW.txid) WHERE NOT EXISTS \
                     (SELECT 1 FROM tx_inputs WHERE source_txid = '' \
                        AND source_vout = {WRITTEN} AND txid = lower(NEW.txid)); END"
            );
            made.push((name, sql));
        }
    }
    made
}

/// Whether the store has every one of [`triggers`] as this version makes it.
async fn has_triggers(conn: &mut SqliteConnection) -> Result<bool> {
    let held: Vec<(String, String)> =
        sqlx::query_as("SELECT name, sql FROM sqlite_master WHERE type = 'trigger'")
            .fetch_all(&mut *conn)
            .await?;
    Ok(triggers().iter().all(|trigger| held.contains(trigger)))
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
    /// Reads into the index the bytes of every row the store holds that are
    /// not in it (see the module). Its error is the opening's.
    pub(crate) async fn make_index_whole(&self) -> Result<()> {
        let (told, whole, noted) = {
            let mut reader = self.pool().acquire().await?;
            let (whole, noted): (bool, bool) = sqlx::query_as(
                "SELECT EXISTS (SELECT 1 FROM monitor_state WHERE key = ?), \
                   EXISTS (SELECT 1 FROM tx_inputs WHERE source_txid = '' AND source_vout = ?)",
            )
            .bind(WHOLE)
            .bind(WRITTEN)
            .fetch_one(&mut *reader)
            .await?;
            (has_triggers(&mut reader).await?, whole, noted)
        };
        if told && whole && !noted {
            return Ok(());
        }
        if !told {
            self.make_triggers().await?;
        }
        if !(told && whole) {
            let was = self.set_cache(CACHE).await?;
            let read = self.read_all_in().await;
            self.set_cache(was).await?;
            read?;
        }
        if self.is_read_only().await? {
            // It opens no coin: it is read as it is, as one above this
            // version's floor.
            tracing::warn!("the store is read-only and an earlier version wrote to it: what that spends is not indexed");
            return Ok(());
        }
        self.read_noted_in().await
    }

    /// Whether the store was opened read-only: a write that writes nothing
    /// is refused.
    async fn is_read_only(&self) -> Result<bool> {
        const SQLITE_READONLY: &str = "8";
        let mut conn = self.writer_conn().await?;
        let asked = sqlx::query("DELETE FROM tx_inputs WHERE 0").execute(&mut *conn);
        match asked.await {
            Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some(SQLITE_READONLY) => {
                Ok(true)
            }
            asked => Ok(asked.map(|_| false)?),
        }
    }

    /// Makes the triggers; what the store holds is read from its first row.
    async fn make_triggers(&self) -> Result<()> {
        let mut write = self.write_tx().await?;
        for (name, sql) in triggers() {
            for statement in [format!("DROP TRIGGER IF EXISTS {name}"), sql] {
                sqlx::query(sqlx::AssertSqlSafe(statement))
                    .execute(&mut *write)
                    .await?;
            }
        }
        let marks = HOLDERS.map(|(table, _)| mark(table));
        for key in marks.iter().map(String::as_str).chain([WHOLE]) {
            sqlx::query("DELETE FROM monitor_state WHERE key = ?")
                .bind(key)
                .execute(&mut *write)
                .await?;
        }
        super::storage_sqlx::commit(write).await
    }

    /// Reads what is noted as written and not read.
    async fn read_noted_in(&self) -> Result<()> {
        let mut read = 0;
        loop {
            let mut write = self.write_tx().await?;
            let now = read_written_on(&mut write, NOTED).await?;
            if now == 0 {
                // What could not be read is looked for in the bundles.
                super::unread_bytes::settle_on(&mut write).await?;
            }
            super::storage_sqlx::commit(write).await?;
            if now == 0 {
                break;
            }
            read += now;
        }
        if read > 0 {
            tracing::info!(
                transactions = read,
                "transactions an earlier version wrote, or whose bytes could not be read, were looked at"
            );
        }
        Ok(())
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
        // Rows another process wrote meanwhile are noted by the triggers.
        let mut write = self.write_tx().await?;
        // An earlier version may have left a coin open that a payment which
        // stands spends.
        let named: Vec<i64> = sqlx::query_scalar(
            "SELECT o.output_id FROM outputs o \
               CROSS JOIN transactions m ON m.transaction_id = o.transaction_id \
             WHERE o.spendable = 1 AND EXISTS (SELECT 1 FROM tx_inputs i \
               WHERE i.source_txid = lower(COALESCE(NULLIF(o.txid, ''), m.txid)) \
                 AND i.source_vout = o.vout AND i.vin IS NOT NULL)",
        )
        .fetch_all(&mut *write)
        .await?;
        super::stored_spenders::close_if_spent_here(&mut write, &named, None).await?;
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
        // Another table may hold them whole.
        super::unread_bytes::note_written_on(conn, txid).await?;
    }
    set_on(conn, &mark(table), to).await?;
    Ok(Some((read, to)))
}

#[cfg(test)]
#[path = "whole_index_tests.rs"]
pub(super) mod tests;
