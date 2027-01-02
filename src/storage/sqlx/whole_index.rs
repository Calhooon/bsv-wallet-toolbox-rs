//! THE INDEX OF INPUTS IS WHOLE AT EVERY OPENING.
//!
//! `tx_inputs` (migration 010) says what each transaction spends. This version
//! indexes every row it writes, in the write that stores the bytes. A version
//! from before 010 indexes none, and may have the store before this one does
//! and again after it. So `make_available` and `migrate` read what such a
//! version may have left, before any call is served
//! ([`StorageSqlx::make_index_whole`]), and each question of `spends` is
//! answered from the index alone.
//!
//! THE FIRST OPENING reads every row of the three tables that hold bytes, IN
//! BATCHES, each a write of its own with the writer let go between two, so
//! another process waits for one batch at the most. A MARK for each table
//! (`monitor_state`) says the last row read and moves in the batch's write: an
//! opening that is stopped is gone on with by the next. A last mark says that
//! this reading is over.
//!
//! A LATER ONE reads what every version leaves behind ([`Since`]): the rows
//! past each table's mark, and the rows of `transactions` stamped
//! (`updated_at`) since the opening that set the marks. One seek each, where
//! there are none. What this version wrote is among them and is found indexed:
//! nothing is written for it, but the marks once [`RE_READ`] rows were read.
//! Only `transactions` is asked for its stamps: the two other tables have no
//! index on them, and a version puts bytes in a row of theirs for the txid the
//! row was made with, so a new row is what tells of new bytes there. Whole bytes
//! put where unreadable ones were noted are read too, whichever row has them.
//!
//! EVERY ONE LOOKS AT THE OPEN COINS, whatever it read
//! ([`StorageSqlx::close_the_spent`]): an older version opens a coin and leaves
//! no bytes that tell of it.
//!
//! WHAT NEITHER SHOWS: bytes an older version's sync puts in a row of
//! `transactions` this store already had, under the stamp the other store gave
//! them, where that is from before the marks. The same bytes come as a new
//! request or a new proof, and are read there, unless the other store holds
//! neither any more. [`StorageSqlx::index_inputs_again`] reads all.
//!
//! AN OUTPUT'S ROW NAMES ITS TRANSACTION'S TXID, the other thing an opening
//! makes whole (#1001). A row is made with none while its action is not
//! signed, and the signing writes it; a sync that brings the action signed
//! gives it to the rows that are here ([`name_outputs_on`]). A store may hold
//! rows from before that, so one opening reads every output once, and a mark
//! of its own says that it did. Every read of an outpoint asks the row alone.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use sqlx::{Row, SqliteConnection};

use super::recovery_records::{input_rows, write_inputs_on, InputRow};
use super::spends::{who_spends, Outpoint};
use super::storage_sqlx::StorageSqlx;
use super::unread_bytes::{read_written_on, WRITTEN};
use crate::error::{Error, Result};

/// The tables that hold a transaction's bytes, each with its row number.
/// `transactions` is first: a copy it holds is not read again from another.
const HOLDERS: [(&str, &str); 3] = [
    ("transactions", "transaction_id"),
    ("proven_txs", "proven_tx_id"),
    ("proven_tx_reqs", "proven_tx_req_id"),
];

/// The `monitor_state` key whose value is 1 once the first reading is over, and
/// whose `updated_at` is when the opening that set the marks began: what is
/// stamped later was not read by it.
const WHOLE: &str = "tx_inputs_whole";

/// The `monitor_state` key that is there once every output was looked at for a
/// txid its row does not name.
const NAMED: &str = "outputs_named";

/// Of a row `o` of `outputs`: it names no txid, and its transaction has one.
macro_rules! unnamed {
    () => {
        "COALESCE(o.txid, '') = '' AND EXISTS (SELECT 1 FROM transactions t \
           WHERE t.transaction_id = o.transaction_id AND t.txid <> '')"
    };
}

/// The transactions with such an output. Reads every output.
const WITH_UNNAMED: &str = concat!(
    "SELECT DISTINCT o.transaction_id FROM outputs o WHERE ",
    unnamed!()
);

/// Gives such outputs of the transactions `?1` their txid, and nothing else:
/// the row's stamp stays, and a row that names a txid is not written.
const NAME: &str = concat!(
    "UPDATE outputs AS o SET txid = \
       (SELECT t.txid FROM transactions t WHERE t.transaction_id = o.transaction_id) \
     WHERE o.transaction_id IN (SELECT value FROM json_each(?1)) AND ",
    unnamed!()
);

/// The rows a later opening finds indexed before it moves the marks past them:
/// fewer are read again by the next, and the opening writes nothing.
const RE_READ: usize = 1_000;

/// The rows of one table one write reads, and the inputs it stops at. A coin's
/// txid is random, so a write touches pages all over the index and the next
/// one the same pages again: a few large writes take a third of the time of
/// many small ones. No transaction's bytes are kept past their reading.
const BATCH: i64 = if cfg!(test) { 1_000 } else { 10_000 };
const BATCH_INPUTS: usize = 100_000;

/// SQLite's page cache of the writer while the index is made whole (KiB, as
/// `PRAGMA cache_size` takes it).
const CACHE: i64 = -65_536;

/// The rows of `transactions` up to `?1` stamped since a time, on the index of
/// the stamps (`?2` to `?4`: `rows_since_on`).
const STAMPED: &str = "\
    SELECT transaction_id FROM transactions WHERE +transaction_id <= ?1 AND updated_at >= ?2 \
    UNION ALL SELECT transaction_id FROM transactions \
    WHERE +transaction_id <= ?1 AND updated_at >= ?3 AND updated_at < ?4";

/// The open coins an input in the index names: the output, its user, and the
/// coin. One seek of the index's key for each open coin.
const OPEN_AND_NAMED: &str = "\
    SELECT o.output_id, o.user_id, \
           lower(COALESCE(NULLIF(o.txid, ''), \
             (SELECT m.txid FROM transactions m WHERE m.transaction_id = o.transaction_id))) AS source, \
           o.vout \
    FROM outputs o \
    WHERE o.spendable = 1 AND EXISTS (SELECT 1 FROM tx_inputs i \
      WHERE i.source_txid = source AND i.source_vout = o.vout AND i.vin IS NOT NULL)";

/// The rows a later opening reads at a time.
const READ_ROWS: usize = 1_000;

/// The noted transactions one write reads.
const NOTED: i64 = 1_000;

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

/// What a later opening read: the marks it can set, how many rows, and the
/// txids of the bytes the index holds no answer for.
struct Since {
    began: DateTime<Utc>,
    marks: Vec<(String, i64)>,
    rows: usize,
    missing: BTreeSet<String>,
}

/// When the opening that set the marks began, as SQLite spells it
/// (`2026-01-02 03:04:05`).
async fn began_at(conn: &mut SqliteConnection) -> Result<Option<String>> {
    Ok(
        sqlx::query_scalar("SELECT updated_at || '' FROM monitor_state WHERE key = ?")
            .bind(WHOLE)
            .fetch_optional(conn)
            .await?,
    )
}

async fn began_on(conn: &mut SqliteConnection, began: DateTime<Utc>) -> Result<()> {
    sqlx::query(
        "INSERT INTO monitor_state (key, value, updated_at) VALUES (?, 0, ?) \
         ON CONFLICT(key) DO UPDATE SET updated_at = excluded.updated_at",
    )
    .bind(WHOLE)
    .bind(began.format("%Y-%m-%d %H:%M:%S").to_string())
    .execute(conn)
    .await?;
    Ok(())
}

/// Gives every output of `transactions` whose row names no txid its
/// transaction's, where that has one; how many rows it wrote.
pub(super) async fn name_outputs_on(
    conn: &mut SqliteConnection,
    transactions: &BTreeSet<i64>,
) -> Result<u64> {
    let named = sqlx::query(NAME)
        .bind(serde_json::to_string(transactions)?)
        .execute(conn)
        .await?;
    Ok(named.rows_affected())
}

impl StorageSqlx {
    /// Reads into the index the bytes of every row the store holds that are
    /// not in it, and once a store names the outputs whose rows name no txid
    /// (see the module). Its error is the opening's.
    pub(crate) async fn make_index_whole(&self) -> Result<()> {
        // A store with no output has none to look at, and is not marked.
        let (whole, noted, named): (bool, bool, bool) = sqlx::query_as(
            "SELECT EXISTS (SELECT 1 FROM monitor_state WHERE key = ? AND value = 1), \
               EXISTS (SELECT 1 FROM tx_inputs WHERE source_txid = '' AND source_vout = ?), \
               EXISTS (SELECT 1 FROM monitor_state WHERE key = ?) \
                 OR NOT EXISTS (SELECT 1 FROM outputs)",
        )
        .bind(WHOLE)
        .bind(WRITTEN)
        .bind(NAMED)
        .fetch_one(self.pool())
        .await?;
        self.index_what_is_missing(whole, noted).await?;
        if named {
            return Ok(());
        }
        self.name_outputs().await
    }

    /// The outputs of the whole store, once: a read, then, where a row is to
    /// be named, the rows and the mark in one write. With none the mark alone
    /// is written, and only where the writer is free at once: an opening that
    /// needs nothing waits for nobody, and the next one looks again.
    async fn name_outputs(&self) -> Result<()> {
        let unnamed: Vec<i64> = sqlx::query_scalar(WITH_UNNAMED)
            .fetch_all(self.pool())
            .await?;
        if unnamed.is_empty() {
            if let Err(e) = self.mark_named_if_free().await {
                tracing::debug!(error = %e, "that every output names its txid is not noted: the next opening looks again");
            }
            return Ok(());
        }
        if self.is_read_only().await? {
            tracing::warn!(
                transactions = unnamed.len(),
                "the store is read-only and holds outputs whose rows name no txid"
            );
            return Ok(());
        }
        let mut write = self.write_tx().await?;
        let outputs = name_outputs_on(&mut write, &unnamed.into_iter().collect()).await?;
        set_on(&mut write, NAMED, 1).await?;
        super::storage_sqlx::commit(write).await?;
        tracing::info!(
            outputs,
            "outputs whose rows named no txid were given their transaction's"
        );
        Ok(())
    }

    async fn mark_named_if_free(&self) -> Result<()> {
        let mut writer = self.impatient_writer().await?;
        sqlx::query("PRAGMA busy_timeout = 0")
            .execute(&mut *writer)
            .await?;
        let mut write = self.begin_at_opening(&mut writer).await?;
        set_on(&mut write, NAMED, 1).await?;
        super::storage_sqlx::commit(write).await
    }

    async fn index_what_is_missing(&self, whole: bool, noted: bool) -> Result<()> {
        if !whole {
            let was = self.set_cache(CACHE).await?;
            let read = self.read_all_in().await;
            self.set_cache(was).await?;
            read?;
        }
        let since = self.read_since().await?;
        if whole && !noted && since.missing.is_empty() {
            if since.rows > RE_READ {
                if let Err(e) = self.move_marks(&since).await {
                    tracing::debug!(error = %e, "the rows read are indexed, and are read again by the next opening");
                }
            }
        } else if whole && self.is_read_only().await? {
            // It opens no coin: it is read as it is, as one above this
            // version's floor.
            tracing::warn!("the store is read-only and an earlier version wrote to it: what that spends is not indexed");
            return Ok(());
        } else {
            self.move_marks(&since).await?;
            self.read_noted_in().await?;
        }
        self.close_the_spent(whole).await
    }

    /// Reads the index in again from every row the store holds, as the first
    /// opening by this version does, closes each open coin that a payment
    /// which stands spends, records the standing payments that spend one coin,
    /// and names the outputs whose rows name no txid.
    ///
    /// For a store that an older version (0.13) wrote to after this one had
    /// opened it: every opening finds the rows such a version adds, but not
    /// bytes its sync put in a row that was there and stamped with a time from
    /// before. Safe at any time and more than once; it takes as long as the
    /// first opening did, and one that is stopped is gone on with by the next
    /// opening.
    pub async fn index_inputs_again(&self) -> Result<()> {
        let mut write = self.write_tx().await?;
        let marks = HOLDERS.map(|(table, _)| mark(table));
        for key in marks.iter().map(String::as_str).chain([WHOLE, NAMED]) {
            sqlx::query("DELETE FROM monitor_state WHERE key = ?")
                .bind(key)
                .execute(&mut *write)
                .await?;
        }
        super::storage_sqlx::commit(write).await?;
        self.make_index_whole().await?;
        self.record_shared_coins().await;
        Ok(())
    }

    /// Reads the rows an older version may have written since the marks were
    /// set, on a reader.
    async fn read_since(&self) -> Result<Since> {
        let mut conn = self.pool().acquire().await?;
        let mut since = Since {
            began: Utc::now(),
            marks: Vec::new(),
            rows: 0,
            missing: BTreeSet::new(),
        };
        let mut read = HashSet::new();
        for (table, id) in HOLDERS {
            let (rows, last) = rows_since_on(&mut conn, table, id).await?;
            since.rows = since.rows.saturating_add(rows.len());
            since.marks.extend(last.map(|last| (mark(table), last)));
            for rows in rows.chunks(READ_ROWS) {
                let missing = not_indexed_on(&mut conn, table, id, rows, &mut read).await?;
                since.missing.extend(missing);
            }
        }
        // Whole bytes put where damaged ones were (a sync's proof).
        let mended = super::unread_bytes::noted_and_held_on(&mut conn).await?;
        since.missing.extend(mended);
        Ok(since)
    }

    /// Notes what is missing and moves the marks, in one write: an opening
    /// that is stopped after it finds the notes.
    async fn move_marks(&self, since: &Since) -> Result<()> {
        let mut write = self.write_tx().await?;
        for txid in &since.missing {
            super::unread_bytes::note_written_on(&mut write, txid).await?;
        }
        for (key, value) in &since.marks {
            if *value > 0 {
                set_on(&mut write, key, *value).await?;
            } else {
                // The table is empty: its mark is none.
                sqlx::query("DELETE FROM monitor_state WHERE key = ?")
                    .bind(key)
                    .execute(&mut *write)
                    .await?;
            }
        }
        began_on(&mut write, since.began).await?;
        super::storage_sqlx::commit(write).await
    }

    /// Closes each coin an earlier version left open that a payment which
    /// stands spends, and says that the first reading is over. Looked for at
    /// every opening, on a reader, whatever was read into the index: such a
    /// version opens a coin and stores no bytes with it. Where the first
    /// reading was over (`whole`) and there is none, nothing is written.
    async fn close_the_spent(&self, whole: bool) -> Result<()> {
        let spent = open_and_spent_on(&mut *self.pool().acquire().await?).await?;
        if whole && spent.is_empty() {
            return Ok(());
        }
        if whole && self.is_read_only().await? {
            tracing::warn!(outputs = ?spent, "the store is read-only and holds open coins that payments which stand spend");
            return Ok(());
        }
        let mut write = self.write_tx().await?;
        super::stored_spenders::close_if_spent_here(&mut write, &spent, None).await?;
        sqlx::query("UPDATE monitor_state SET value = 1 WHERE key = ?")
            .bind(WHOLE)
            .execute(&mut *write)
            .await?;
        super::storage_sqlx::commit(write).await
    }

    /// Whether the store was opened read-only: a write that writes nothing
    /// is refused.
    pub(super) async fn is_read_only(&self) -> Result<bool> {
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

    /// Reads what is noted as written and not read.
    async fn read_noted_in(&self) -> Result<()> {
        let mut read = 0usize;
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
            read = read.saturating_add(now);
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
        // One that was stopped began earlier: its time is kept.
        if began_at(&mut *self.pool().acquire().await?)
            .await?
            .is_none()
        {
            let mut write = self.write_tx().await?;
            began_on(&mut write, Utc::now()).await?;
            super::storage_sqlx::look_for_shared_coins_again_on(&mut write).await?;
            super::storage_sqlx::commit(write).await?;
        }
        for (table, id) in HOLDERS {
            let last: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT COALESCE(MAX({id}), 0) FROM {table}"
            )))
            .fetch_one(self.pool())
            .await?;
            while let Some((rows, to)) = self.index_a_batch(table, id).await? {
                read = read.saturating_add(rows);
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

/// The open coins a transaction that stands spends, as the index has it.
async fn open_and_spent_on(conn: &mut SqliteConnection) -> Result<Vec<i64>> {
    let named: Vec<(i64, i64, String, u32)> =
        sqlx::query_as(OPEN_AND_NAMED).fetch_all(&mut *conn).await?;
    let mut by_user: BTreeMap<i64, (Vec<i64>, Vec<Outpoint>)> = BTreeMap::new();
    for (output, user, txid, vout) in named {
        let (outputs, coins) = by_user.entry(user).or_default();
        outputs.push(output);
        coins.push((txid, vout));
    }
    let mut spent = Vec::new();
    for (user, (outputs, coins)) in by_user {
        // One an ended payment alone names is open by right.
        let spenders = who_spends(conn, user, &coins, None).await?;
        let of = outputs.into_iter().zip(spenders);
        spent.extend(of.filter(|(_, by)| !by.is_empty()).map(|(id, _)| id));
    }
    Ok(spent)
}

/// The numbers of the rows of `table` past its mark, and of `transactions`
/// those stamped since it was set too; and the mark to set, where it moves: the
/// last row past it, or 0 for an empty table, whose next rows are numbered from
/// 1 and would lie before an old mark.
///
/// A mark says nothing of a table made anew since, whose rows are numbered from
/// 1 again (0.13's `destroy()`, which leaves the marks, then a sync): the store
/// was made after the marks were set, or the mark is past the last row. That
/// table is read from the start.
async fn rows_since_on(
    conn: &mut SqliteConnection,
    table: &str,
    id: &str,
) -> Result<(Vec<i64>, Option<i64>)> {
    let to: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT value FROM monitor_state WHERE key = ?1 \
           AND value <= (SELECT MAX({id}) FROM {table}) \
           AND NOT EXISTS (SELECT 1 FROM settings s CROSS JOIN monitor_state w \
             WHERE w.key = ?2 AND unixepoch(s.created_at) >= unixepoch(w.updated_at))"
    )))
    .bind(mark(table))
    .bind(WHOLE)
    .fetch_optional(&mut *conn)
    .await?;
    let to = to.unwrap_or(0);
    let mut rows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT {id} FROM {table} WHERE {id} > ? ORDER BY {id}"
    )))
    .bind(to)
    .fetch_all(&mut *conn)
    .await?;
    // With no row past 0 the table is empty.
    let last = rows.last().copied().or((to == 0).then_some(0));
    if table == "transactions" {
        let since = began_at(conn).await?;
        let since = since.unwrap_or_else(|| "1970-01-01 00:00:00".to_string());
        // A stamp is text, bound by this crate (`2026-01-02T03:04:05.6+00:00`)
        // or SQLite's own (`2026-01-02 03:04:05`), which sorts ahead of every
        // bound one of its day.
        let stamped: Vec<i64> = sqlx::query_scalar(STAMPED)
            .bind(to)
            .bind(since.replace(' ', "T"))
            .bind(&since)
            .bind(format!("{}T", &since[..10]))
            .fetch_all(&mut *conn)
            .await?;
        rows.extend(stamped);
    }
    Ok((rows, last))
}

/// Of the `rows` of `table`, the txids of those whose bytes the index neither
/// holds every input of nor notes as not to be read. `read` is of the txids
/// whose own bytes were read, from whichever table: their other copies are not.
async fn not_indexed_on(
    conn: &mut SqliteConnection,
    table: &str,
    id: &str,
    rows: &[i64],
    read: &mut HashSet<String>,
) -> Result<Vec<String>> {
    let sql = format!(
        "SELECT lower(txid), raw_tx FROM json_each(?) asked \
           CROSS JOIN {table} h ON h.{id} = asked.value \
         WHERE length(txid) > 0 AND length(raw_tx) > 0"
    );
    let mut held = sqlx::query_as::<_, (String, Vec<u8>)>(sqlx::AssertSqlSafe(sql))
        .bind(serde_json::to_string(rows)?)
        .fetch(&mut *conn);
    let (mut inputs, mut unread): (Vec<InputRow>, Vec<String>) = Default::default();
    while let Some((txid, raw)) = held.try_next().await? {
        if read.contains(&txid) {
            continue;
        }
        match input_rows(&txid, &raw) {
            Some(held) => {
                inputs.extend(held.inputs);
                read.insert(txid);
            }
            None => unread.push(txid),
        }
    }
    drop(held);
    // In the index's own order, so that the read passes over it once.
    inputs.sort_unstable();
    let mut missing: Vec<String> = sqlx::query_scalar(
        "WITH asked (source, vout, txid) AS MATERIALIZED \
           (SELECT value ->> 0, value ->> 1, value ->> 2 FROM json_each(?)) \
         SELECT DISTINCT txid FROM asked \
         WHERE NOT EXISTS (SELECT 1 FROM tx_inputs i WHERE i.source_txid = asked.source \
           AND i.source_vout = asked.vout AND i.txid = asked.txid AND i.vin IS NOT NULL)",
    )
    .bind(serde_json::to_string(&inputs)?)
    .fetch_all(&mut *conn)
    .await?;
    let not_noted: Vec<String> = sqlx::query_scalar(
        "SELECT asked.value FROM json_each(?) asked \
         WHERE NOT EXISTS (SELECT 1 FROM tx_inputs i WHERE i.source_txid = '' \
           AND i.source_vout IN (0, 1) AND i.txid = asked.value)",
    )
    .bind(serde_json::to_string(&unread)?)
    .fetch_all(&mut *conn)
    .await?;
    missing.extend(not_noted);
    Ok(missing)
}

/// The error `e` of reading the txid of a row of `table`, naming the row and,
/// where there are several such, how many.
async fn not_text_on(
    conn: &mut SqliteConnection,
    e: sqlx::Error,
    table: &str,
    id: &str,
    row: i64,
) -> Error {
    let tables = HOLDERS.map(|(table, _)| table);
    let such = tables.map(|t| format!("(SELECT COUNT(*) FROM {t} WHERE typeof(txid) = 'blob')"));
    let all: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {}", such.join(" + "))))
        .fetch_one(conn)
        .await
        // The row is named without it.
        .unwrap_or(0);
    let mut words = format!("{e}: the txid of {table} row {row} ({id}) is not text");
    if all > 1 {
        let [first, second, third] = tables;
        words += &format!("; {all} rows of {first}, {second} and {third} have such a txid");
    }
    Error::SqlxError(words)
}

/// Reads the next batch of `table` into the index and moves its mark: how
/// many rows it read and the last one's number, `None` with none left.
async fn index_on(
    conn: &mut SqliteConnection,
    table: &str,
    id: &str,
) -> Result<Option<(u64, i64)>> {
    let sql = next_sql(table, id);
    let mut rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(BATCH)
        .fetch(&mut *conn);
    let (mut read, mut to) = (0u64, 0);
    // In the index's own order, so that the write passes over it once.
    let mut inputs: BTreeSet<InputRow> = BTreeSet::new();
    let (mut unread, mut confiscations) = (BTreeSet::new(), BTreeSet::new());
    while inputs.len() < BATCH_INPUTS {
        let Some(held) = rows.try_next().await? else {
            break;
        };
        let row: i64 = held.try_get(0)?;
        let txid = match held.try_get::<String, _>(1) {
            Ok(txid) => txid.to_ascii_lowercase(),
            Err(e) => {
                drop(rows);
                return Err(not_text_on(conn, e, table, id, row).await);
            }
        };
        let raw: Option<Vec<u8>> = held.try_get(2)?;
        (read, to) = (read.saturating_add(1), row);
        let Some(raw) = raw.filter(|raw| !raw.is_empty() && !txid.is_empty()) else {
            continue;
        };
        match input_rows(&txid, &raw) {
            Some(read) => {
                if read.confiscation {
                    confiscations.insert(txid);
                }
                inputs.extend(read.inputs);
            }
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
    for txid in &confiscations {
        super::held_receipts::note_confiscation_on(conn, txid).await?;
    }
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
