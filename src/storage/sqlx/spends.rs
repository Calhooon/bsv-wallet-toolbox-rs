//! WHO SPENDS A COIN, and WHAT IS BUILT ON A TRANSACTION, read from what the
//! transactions' bytes say.
//!
//! `outputs.spent_by` is a coin row's own word of who holds it: one pointer,
//! where the bytes of several transactions of the wallet can name one coin.
//! It is asked here only beside the bytes, for a holder with none yet (an
//! action not signed).
//!
//! THE INDEX is `tx_inputs` (migration 010): what each transaction spends,
//! written with its bytes. A version from before 010 wrote none, so THREE
//! MARKS (`monitor_state`, one for each table that holds bytes) say the last
//! row whose inputs are known to be in it. A question is answered from the
//! index, and from the bytes of every row past the marks: right whatever the
//! marks say, and quick once they have reached the end.
//!
//! THE CATCH-UP moves them: beside the Monitor's proof pass, in batches with the
//! writer let go between two and a bounded time a pass
//! ([`StorageSqlx::catch_up_inputs`]); a door that stores bytes moves them
//! over its own rows ([`index_on`]); and a write that asks a question reads
//! in what it finds past them, where that is more than a [`HANDFUL`] and no
//! more than [`FEW`].
//!
//! What it cannot see: bytes a version from before 010 writes, on a store
//! this one has read, into a row that was there already.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

use futures::TryStreamExt;
use sqlx::{Row, SqliteConnection};

use super::storage_sqlx::StorageSqlx;
use crate::error::Result;

/// The tables that hold a transaction's bytes, each with its row number.
const HOLDERS: [(&str, &str); 3] = [
    ("transactions", "transaction_id"),
    ("proven_txs", "proven_tx_id"),
    ("proven_tx_reqs", "proven_tx_req_id"),
];

/// The most rows of one table a write that asks a question reads into the
/// index on its way: what a sync's chunk brings (1,000 rows), and what a
/// wallet gathers between two passes of the Monitor.
const FEW: i64 = 2_000;

/// The most rows a write that asks a question parses and leaves where they
/// are: to read in the one or two of a payment just made costs it two more
/// writes, and parsing them costs less than one.
const HANDFUL: usize = 16;

/// The rows of each table one write of the catch-up reads.
const BATCH: i64 = 500;

/// A coin: its transaction's txid in lower case, and its output's number.
pub(crate) type Outpoint = (String, u32);

/// The `monitor_state` key of a table's mark.
fn mark(table: &str) -> String {
    format!("tx_inputs_read_to:{table}")
}

/// Up to `?1` rows of each table past its mark, in their order (the `+`: see
/// [`line_sql`]).
fn past_the_marks_sql() -> String {
    HOLDERS
        .iter()
        .enumerate()
        .map(|(at, (table, id))| {
            format!(
                "SELECT * FROM (SELECT {at} AS holder, {id} AS id, txid, raw_tx FROM {table} \
                 WHERE {id} > COALESCE((SELECT value FROM monitor_state WHERE key = '{}'), 0) \
                 ORDER BY {id} LIMIT +?1)",
                mark(table)
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ")
}

/// A row that may hold bytes.
struct Held {
    holder: i64,
    id: i64,
    txid: Option<String>,
    raw_tx: Option<Vec<u8>>,
}

/// The `holder` of the one row that is none: it is there where the store
/// holds a record of a coin two transactions want (`contested_change`).
const RECORDS: i64 = HOLDERS.len() as i64;

/// The `holder` of the one row that is there where the index holds a note of
/// bytes that could not be read (`unread_bytes`).
const NOTES: i64 = RECORDS + 1;

impl sqlx::FromRow<'_, sqlx::sqlite::SqliteRow> for Held {
    fn from_row(row: &sqlx::sqlite::SqliteRow) -> sqlx::Result<Self> {
        Ok(Self {
            holder: row.try_get("holder")?,
            id: row.try_get("id")?,
            txid: row.try_get("txid")?,
            raw_tx: row.try_get("raw_tx")?,
        })
    }
}

impl Held {
    /// Its transaction and the bytes, where it holds both.
    fn bytes(&self) -> Option<(&str, &[u8])> {
        let txid = self.txid.as_deref().filter(|t| !t.is_empty())?;
        let raw = self.raw_tx.as_deref().filter(|raw| !raw.is_empty())?;
        Some((txid, raw))
    }
}

/// Puts the inputs of `rows` in the index and moves the marks past them.
async fn read_in(conn: &mut SqliteConnection, rows: &[Held]) -> Result<()> {
    // Two tables often hold the same bytes.
    let mut read: HashMap<&str, &[u8]> = HashMap::new();
    let mut to = [None; HOLDERS.len()];
    for row in rows {
        to[row.holder as usize] = Some(row.id);
        let Some((txid, raw)) = row.bytes() else {
            continue;
        };
        if read.insert(txid, raw) != Some(raw) {
            super::recovery_records::record_inputs_on(&mut *conn, txid, raw).await?;
        }
    }
    let marks: Vec<(String, i64)> = HOLDERS
        .iter()
        .zip(to)
        .filter_map(|((table, _), id)| Some((mark(table), id?)))
        .collect();
    if !marks.is_empty() {
        let mut upsert =
            sqlx::QueryBuilder::<sqlx::Sqlite>::new("INSERT INTO monitor_state (key, value) ");
        upsert.push_values(marks, |mut row, (key, id)| {
            row.push_bind(key).push_bind(id);
        });
        upsert.push(
            " ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
        );
        upsert.build().execute(&mut *conn).await?;
    }
    Ok(())
}

/// Puts what `raw_tx`, the bytes `txid`'s rows hold from this write on,
/// spends in the index, and moves each mark over its rows: to the end where
/// no other row with bytes stands past it, else to the first of those.
/// Called by each door that stores bytes, after the last row that takes them.
pub(crate) async fn index_on(conn: &mut SqliteConnection, txid: &str, raw_tx: &[u8]) -> Result<()> {
    super::recovery_records::record_inputs_on(&mut *conn, txid, raw_tx).await?;
    let to = HOLDERS.iter().map(|(table, id)| {
        let key = mark(table);
        let read = format!("COALESCE((SELECT value FROM monitor_state WHERE key = '{key}'), 0)");
        format!(
            "SELECT '{key}' AS key, {read} AS read, COALESCE( \
               (SELECT {id} - 1 FROM {table} WHERE {id} > {read} AND length(raw_tx) > 0 \
                  AND lower(txid) <> ?1 ORDER BY {id} LIMIT 1), \
               (SELECT MAX({id}) FROM {table})) AS past"
        )
    });
    let sql = format!(
        "INSERT INTO monitor_state (key, value) \
         SELECT key, past FROM ({}) WHERE past > read \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
        to.collect::<Vec<_>>().join(" UNION ALL ")
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(txid.to_ascii_lowercase())
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// How long one pass of the Monitor goes on beginning batches of the
/// catch-up: its other tasks wait that long and one batch, and the next pass
/// goes on from the marks.
const SHARE: std::time::Duration = std::time::Duration::from_secs(5);

impl StorageSqlx {
    /// THE CATCH-UP, one pass's share ([`SHARE`]): the rows past the marks
    /// are read into the index, a batch a write, so a door waits for one
    /// batch and no longer. The next pass, or one after a stop half way, goes
    /// on from the marks. Nothing past them, nothing is written.
    pub(crate) async fn catch_up_inputs(&self) -> Result<()> {
        let sql = past_the_marks_sql();
        let any: Option<Held> = sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(1_i64)
            .fetch_optional(self.pool())
            .await?;
        let mut more = any.is_some();
        let began = std::time::Instant::now();
        while more && began.elapsed() < SHARE {
            let mut write = self.write_tx().await?;
            let rows: Vec<Held> = sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(BATCH)
                .fetch_all(&mut *write)
                .await?;
            read_in(&mut write, &rows).await?;
            super::storage_sqlx::commit(write).await?;
            more = !rows.is_empty();
        }
        Ok(())
    }
}

/// What a question is answered from beside the index: the coins the bytes of
/// the rows past the marks spend, by the coin's txid.
#[derive(Default)]
pub(crate) struct Spends {
    past: HashMap<String, BTreeSet<(u32, String)>>,
    /// Whether the store may hold a record of `contested_change`.
    pub recorded: bool,
    /// The txids of the payments that stand and whose bytes could not be
    /// read, for a write that opens a coin (`unread_bytes`).
    pub unread: Vec<String>,
}

/// A transaction of a [`Line`].
#[derive(Debug, Clone)]
pub(crate) struct Member {
    pub txid: Option<String>,
    pub status: String,
    /// `completed` on a proof this store checked.
    pub proven: bool,
}

/// Some transactions and what is built on them.
#[derive(Debug, Default)]
pub(crate) struct Line {
    pub members: HashMap<i64, Member>,
    /// `(maker, vout, spender)`, in order.
    pub spends: BTreeSet<(i64, u32, i64)>,
}

impl Line {
    /// The transactions built on `id` itself.
    pub fn children(&self, id: i64) -> impl Iterator<Item = (u32, i64)> + '_ {
        self.spends
            .range((id, 0, i64::MIN)..=(id, u32::MAX, i64::MAX))
            .map(|(_, vout, spender)| (*vout, *spender))
    }

    /// Those of the line that are in the chain: proven, or with one built on
    /// it that is.
    pub fn shown(&self) -> HashSet<i64> {
        let makers = self.spends.iter().map(|(maker, _, by)| (*by, *maker));
        let proven = self.members.iter().filter(|(_, m)| m.proven);
        reach(proven.map(|(id, _)| *id), makers, |_| true)
    }

    /// Whether a transaction built on `id` shows it in the chain: its own
    /// proof is no such thing. `shown` is [`Self::shown`].
    pub fn shown_by_another(&self, id: i64, shown: &HashSet<i64>) -> bool {
        self.children(id).any(|(_, by)| shown.contains(&by))
    }

    /// Whether `id` spends what its bytes name: it is not `failed`, or the
    /// chain shows it (`mined`).
    pub fn stands(&self, id: i64, mined: &HashSet<i64>) -> bool {
        let word = self.members.get(&id).map(|m| m.status.as_str());
        mined.contains(&id) || word.is_some_and(|word| word != "failed")
    }

    /// Those in the chain or `completed`.
    pub fn mined(&self) -> HashSet<i64> {
        let mut mined = self.shown();
        let completed = self.members.iter().filter(|(_, m)| m.status == "completed");
        mined.extend(completed.map(|(id, _)| *id));
        mined
    }

    /// `from` and what is built on it, but nothing past one `within` refuses.
    pub fn built_on(
        &self,
        from: impl Iterator<Item = i64>,
        within: impl Fn(i64) -> bool,
    ) -> HashSet<i64> {
        let spenders = self.spends.iter().map(|(maker, _, by)| (*maker, *by));
        reach(from, spenders, within)
    }

    /// What is built on `roots`, each with how far, the nearest first.
    pub fn walk(&self, roots: &[i64]) -> Vec<(i64, u32)> {
        let mut seen: HashSet<i64> = roots.iter().copied().collect();
        let mut next: VecDeque<(i64, u32)> = roots.iter().map(|id| (*id, 0)).collect();
        let mut walked = Vec::new();
        while let Some((id, depth)) = next.pop_front() {
            let children: BTreeSet<i64> = self.children(id).map(|(_, by)| by).collect();
            for child in children {
                if seen.insert(child) {
                    walked.push((child, depth + 1));
                    next.push_back((child, depth + 1));
                }
            }
        }
        walked
    }
}

/// `from` and all that `steps` lead to, through what `within` accepts.
fn reach(
    from: impl Iterator<Item = i64>,
    steps: impl Iterator<Item = (i64, i64)>,
    within: impl Fn(i64) -> bool,
) -> HashSet<i64> {
    let mut to: HashMap<i64, Vec<i64>> = HashMap::new();
    for (a, b) in steps {
        to.entry(a).or_default().push(b);
    }
    let mut reached: HashSet<i64> = from.collect();
    let mut next: Vec<i64> = reached.iter().copied().collect();
    while let Some(id) = next.pop() {
        for step in to.get(&id).into_iter().flatten() {
            if within(*step) && reached.insert(*step) {
                next.push(*step);
            }
        }
    }
    reached
}

/// A transaction that stands and spends a coin asked of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Spender {
    pub transaction_id: i64,
    /// In the chain: `completed`, or shown by one built on it.
    pub mined: bool,
}

/// The transactions of the user `?1` the index names at the coins `?2`
/// (`[txid, vout]` each), by the coin's place, and those of `?3`
/// (`[place, txid]`): but for one that is `failed` and that nothing was built
/// on, by the index, a coin's row or `?4` (txids), which spends nothing.
const AT_COINS_SQL: &str = "\
    WITH named(at, txid) AS ( \
      SELECT c.key, i.txid FROM json_each(?2) c \
        CROSS JOIN tx_inputs i ON i.source_txid = c.value ->> 0 AND i.source_vout = c.value ->> 1 \
        WHERE i.vin IS NOT NULL \
      UNION SELECT value ->> 0, value ->> 1 FROM json_each(?3)) \
    SELECT named.at, t.transaction_id FROM named \
      CROSS JOIN transactions t ON t.txid IN (named.txid, upper(named.txid)) \
      WHERE +t.user_id = ?1 \
        AND (t.status <> 'failed' \
             OR EXISTS (SELECT 1 FROM tx_inputs i WHERE i.source_txid = lower(t.txid)) \
             OR EXISTS (SELECT 1 FROM outputs o \
                        WHERE o.transaction_id = t.transaction_id AND +o.spent_by IS NOT NULL) \
             OR lower(t.txid) IN (SELECT value FROM json_each(?4))) \
      ORDER BY named.at, t.transaction_id";

/// The transactions `?1`, every row of the txid `?3` where one is given, and
/// all that is built on them, by the index and by the coins' own rows:
/// `(maker, vout, transaction)`, the first two NULL for one asked of. No
/// further than a `completed` one, but from one asked of where `?2`. The `+`
/// at a parameter keeps the planner from looking at its value: one it looks
/// at has the statement prepared again at every call.
fn line_sql() -> String {
    let proven = super::held_receipts::checked_proof_condition("t.txid");
    let opened = "JOIN transactions m ON m.transaction_id = line.id \
                  AND (+m.status <> 'completed' OR (?2 AND line.maker IS NULL))";
    format!(
        "WITH RECURSIVE line(maker, vout, id) AS ( \
           SELECT NULL, NULL, value FROM json_each(?1) \
           UNION SELECT NULL, NULL, transaction_id FROM transactions WHERE txid = +?3 \
           UNION SELECT m.transaction_id, i.source_vout, by.transaction_id FROM line \
             CROSS {opened} \
             CROSS JOIN tx_inputs i ON i.source_txid = lower(m.txid) AND i.vin IS NOT NULL \
             CROSS JOIN transactions by ON by.txid IN (i.txid, upper(i.txid)) \
             WHERE +by.user_id = m.user_id \
           UNION SELECT m.transaction_id, o.vout, o.spent_by FROM line \
             CROSS {opened} \
             CROSS JOIN outputs o ON o.transaction_id = m.transaction_id \
             WHERE +o.spent_by IS NOT NULL) \
         SELECT line.maker, line.vout, t.transaction_id AS id, t.txid, t.status, \
                t.status = 'completed' AND {proven} AS proven \
         FROM line CROSS JOIN transactions t ON t.transaction_id = line.id"
    )
}

/// The transactions `?1` (`[maker, vout, txid]` each) of the maker's user.
const NAMED_SQL: &str = "\
    SELECT m.transaction_id, n.value ->> 1, t.transaction_id FROM json_each(?1) n \
      CROSS JOIN transactions m ON m.transaction_id = n.value ->> 0 \
      CROSS JOIN transactions t ON t.txid IN (n.value ->> 2, upper(n.value ->> 2)) \
      WHERE +t.user_id = m.user_id";

/// The transactions the index, `?2` or a coin's row names at the outputs of
/// the transaction `?1`. `outputs` has no index of its txid, so the last read
/// passes over every spent coin: asked only of a root the store holds no row
/// of.
const SPENDERS_OF_SQL: &str = "\
    WITH named(txid) AS ( \
      SELECT txid FROM tx_inputs WHERE source_txid = ?1 AND vin IS NOT NULL \
      UNION SELECT value FROM json_each(?2)) \
    SELECT t.transaction_id FROM named \
      CROSS JOIN transactions t ON t.txid IN (named.txid, upper(named.txid)) \
    UNION SELECT spent_by FROM outputs WHERE txid IN (?1, upper(?1)) AND spent_by IS NOT NULL";

/// Whether anything is to be looked into at the coins `?1` ([`coins_of`])
/// that the transaction `?2` (lower case) spends: another transaction the
/// index names at one, bytes past the marks that hold the txid of one, a
/// maker not `completed`, or a row that names another spender. An expression
/// of SQL. A yes may be more than there is; a no is the whole truth of these
/// coins, whatever the marks say. The `+`: see [`line_sql`].
pub(crate) fn touched() -> String {
    // The last row of another first: with none past the mark no row is looked at, also
    // where a host's old statistics call the table small and it is passed
    // over whole.
    let past = HOLDERS.iter().map(|(table, id)| {
        let mark = format!(
            "COALESCE((SELECT value FROM monitor_state WHERE key = '{}'), 0)",
            mark(table)
        );
        format!(
            " OR ((SELECT MAX({id}) FROM {table} WHERE lower(txid) <> +?2) > {mark} \
               AND EXISTS (SELECT 1 FROM {table} p CROSS JOIN json_each(?1) c \
                 WHERE p.{id} > {mark} \
                   AND lower(p.txid) <> +?2 AND instr(p.raw_tx, unhex(c.value ->> 2)) > 0))"
        )
    });
    format!(
        "(EXISTS (SELECT 1 FROM json_each(?1) c \
           CROSS JOIN transactions maker \
             ON maker.txid IN (c.value ->> 0, upper(c.value ->> 0)) \
           CROSS JOIN outputs o \
             ON o.transaction_id = maker.transaction_id AND o.vout = c.value ->> 1 \
           LEFT JOIN transactions by ON by.transaction_id = o.spent_by \
           WHERE +maker.status <> 'completed' \
              OR (o.spent_by IS NOT NULL AND lower(by.txid) IS NOT +?2)) \
         OR EXISTS (SELECT 1 FROM json_each(?1) c \
           CROSS JOIN tx_inputs i \
             ON i.source_txid = c.value ->> 0 AND i.source_vout = c.value ->> 1 \
           CROSS JOIN transactions t ON t.txid IN (i.txid, upper(i.txid)) \
           WHERE i.vin IS NOT NULL AND i.txid <> +?2){})",
        past.collect::<String>()
    )
}

/// The coins `tx` spends, for [`touched`]: `[txid, vout, the txid as bytes
/// have it]` each. `None` where one names no source.
pub(crate) fn coins_of(tx: &bsv_rs::transaction::Transaction) -> Result<Option<String>> {
    let mut coins = Vec::new();
    for coin in super::competitor_proof::inputs_of(tx) {
        let Some(bytes) = super::competitor_proof::outpoint_bytes(&coin) else {
            return Ok(None);
        };
        coins.push((coin.0, coin.1, hex::encode(&bytes[..32])));
    }
    Ok((coins.len() == tx.inputs().len())
        .then(|| serde_json::to_string(&coins))
        .transpose()?)
}

impl Spends {
    /// For a question asked in a write: a handful of rows past the marks is
    /// parsed, and a few more are read into the index first.
    pub async fn on_write(conn: &mut SqliteConnection) -> Result<Self> {
        Self::on_write_past(conn, HANDFUL).await
    }

    /// [`Self::on_write`] in a write that has stored rows of its own and put
    /// their inputs in the index: the marks go over them.
    pub async fn on_own_write(conn: &mut SqliteConnection) -> Result<Self> {
        Self::on_write_past(conn, 0).await
    }

    async fn on_write_past(conn: &mut SqliteConnection, handful: usize) -> Result<Self> {
        let sql = format!(
            "{} UNION ALL SELECT {RECORDS}, 0, NULL, NULL WHERE {} \
             UNION ALL SELECT {NOTES}, 0, NULL, NULL WHERE {}",
            past_the_marks_sql(),
            super::contested_change::ANY_RECORD,
            super::unread_bytes::ANY_NOTE,
        );
        let mut rows: Vec<Held> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(FEW + 1)
            .fetch_all(&mut *conn)
            .await?;
        let mut spends = Self {
            recorded: rows.iter().any(|row| row.holder == RECORDS),
            ..Self::default()
        };
        let mut noted = rows.iter().any(|row| row.holder == NOTES);
        rows.retain(|row| row.holder < RECORDS);
        let many =
            (0..RECORDS).any(|at| rows.iter().filter(|r| r.holder == at).count() as i64 > FEW);
        if many {
            spends = Self::on_read(conn).await?;
            for txid in &spends.unread {
                super::unread_bytes::note_on(conn, txid).await?;
            }
            noted |= !spends.unread.is_empty();
        } else if rows.len() > handful || !rows.iter().all(|row| spends.pass(row)) {
            spends.past.clear();
            read_in(conn, &rows).await?;
            noted = true;
        }
        if noted {
            spends.unread = super::unread_bytes::settle_on(conn).await?;
        }
        Ok(spends)
    }

    /// Takes in what the bytes of `row`, one past the marks, spend; `false`
    /// where it holds some and they cannot be read.
    fn pass(&mut self, row: &Held) -> bool {
        let Some((txid, raw)) = row.bytes() else {
            return true;
        };
        let Some(tx) = super::abort_recovery::transaction_of(txid, raw) else {
            return false;
        };
        for (source, vout) in super::competitor_proof::inputs_of(&tx) {
            let at = self.past.entry(source).or_default();
            at.insert((vout, txid.to_ascii_lowercase()));
        }
        true
    }

    /// For a question asked on a reader: every row past the marks is parsed.
    pub async fn on_read(conn: &mut SqliteConnection) -> Result<Self> {
        let sql = past_the_marks_sql();
        let mut rows = sqlx::query_as::<_, Held>(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(-1_i64)
            .fetch(&mut *conn);
        let mut spends = Self {
            recorded: true,
            ..Self::default()
        };
        while let Some(row) = rows.try_next().await? {
            if !spends.pass(&row) {
                spends
                    .unread
                    .extend(row.txid.map(|t| t.to_ascii_lowercase()));
            }
        }
        Ok(spends)
    }

    /// Every transaction of `user_id` whose bytes name each of `coins`, by the
    /// coin's place in `coins`: those that stand, and of the ended ones those
    /// something was built on, which the chain may show.
    pub async fn named_at(
        &self,
        conn: &mut SqliteConnection,
        user_id: i64,
        coins: &[Outpoint],
    ) -> Result<Vec<Vec<i64>>> {
        let mut found = vec![Vec::new(); coins.len()];
        if coins.is_empty() {
            return Ok(found);
        }
        let mut past = Vec::new();
        for (at, (source, vout)) in coins.iter().enumerate() {
            let by = self.past.get(source).into_iter().flatten();
            past.extend(by.filter(|(v, _)| v == vout).map(|(_, txid)| (at, txid)));
        }
        let rows: Vec<(i64, i64)> = sqlx::query_as(AT_COINS_SQL)
            .bind(user_id)
            .bind(serde_json::to_string(coins)?)
            .bind(serde_json::to_string(&past)?)
            .bind(serde_json::to_string(
                &self.past.keys().collect::<Vec<_>>(),
            )?)
            .fetch_all(&mut *conn)
            .await?;
        for (at, id) in rows {
            found[at as usize].push(id);
        }
        Ok(found)
    }

    /// Every transaction, of any user, whose bytes spend an output of `txid`,
    /// a transaction the store may hold no row of, or that a row of such an
    /// output names.
    pub async fn spenders_of(&self, conn: &mut SqliteConnection, txid: &str) -> Result<Vec<i64>> {
        let source = txid.to_ascii_lowercase();
        let by = self.past.get(&source).into_iter().flatten();
        let past: BTreeSet<&String> = by.map(|(_, txid)| txid).collect();
        Ok(sqlx::query_scalar(SPENDERS_OF_SQL)
            .bind(source)
            .bind(serde_json::to_string(&past)?)
            .fetch_all(&mut *conn)
            .await?)
    }

    /// WHO SPENDS EACH OF THESE COINS: every transaction of `user_id`, but
    /// `except`, that stands and whose bytes name it, a mined one first. One
    /// the wallet ended stands where the chain shows it.
    pub async fn who_spends(
        &self,
        conn: &mut SqliteConnection,
        user_id: i64,
        coins: &[Outpoint],
        except: Option<i64>,
    ) -> Result<Vec<Vec<Spender>>> {
        let mut named = self.named_at(conn, user_id, coins).await?;
        for at in &mut named {
            at.retain(|id| Some(*id) != except);
        }
        let ids: BTreeSet<i64> = named.iter().flatten().copied().collect();
        let line = self.line_from(conn, &ids).await?;
        let mined = line.mined();
        let spenders = named.into_iter().map(|at| {
            let standing = at.into_iter().filter(|id| line.stands(*id, &mined));
            let mut at: Vec<Spender> = standing
                .map(|transaction_id| Spender {
                    transaction_id,
                    mined: mined.contains(&transaction_id),
                })
                .collect();
            at.sort_by_key(|s| (!s.mined, s.transaction_id));
            at
        });
        Ok(spenders.collect())
    }

    /// WHAT IS BUILT ON THESE TRANSACTIONS: every transaction of the same
    /// user that spends an output of one, to any depth, no further than a
    /// `completed` one.
    pub async fn built_on(&self, conn: &mut SqliteConnection, ids: &[i64]) -> Result<Line> {
        self.line_of(conn, &ids.iter().copied().collect(), None, true)
            .await
    }

    /// [`Self::built_on`] of the transaction `id` and of every other row of
    /// its txid, any user's.
    pub async fn built_on_rows_of(
        &self,
        conn: &mut SqliteConnection,
        id: i64,
        txid: Option<&str>,
    ) -> Result<Line> {
        let txid = txid.filter(|txid| !txid.is_empty());
        self.line_of(conn, &BTreeSet::from([id]), txid, true).await
    }

    /// `ids` and what is built on them, on none that is `completed`.
    pub async fn line_from(
        &self,
        conn: &mut SqliteConnection,
        ids: &BTreeSet<i64>,
    ) -> Result<Line> {
        self.line_of(conn, ids, None, false).await
    }

    /// `ids`, every row of `txid`, and what is built on them; on a
    /// `completed` one of them too where `past_completed`.
    async fn line_of(
        &self,
        conn: &mut SqliteConnection,
        ids: &BTreeSet<i64>,
        mut txid: Option<&str>,
        past_completed: bool,
    ) -> Result<Line> {
        let mut line = Line::default();
        let mut next: BTreeSet<i64> = ids.clone();
        let sql = line_sql();
        let mut asked = past_completed;
        while !next.is_empty() {
            let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(serde_json::to_string(&next)?)
                .bind(asked)
                .bind(txid.take())
                .fetch_all(&mut *conn)
                .await?;
            let mut opened = Vec::new();
            for row in &rows {
                let id: i64 = row.get("id");
                if let Some(maker) = row.get("maker") {
                    line.spends.insert((maker, row.get("vout"), id));
                }
                let member = Member {
                    txid: row.get("txid"),
                    status: row.get("status"),
                    proven: row.get("proven"),
                };
                let root = row.get::<Option<i64>, _>("maker").is_none();
                let opens = member.status != "completed" || (asked && root);
                if line.members.insert(id, member).is_none() && opens {
                    opened.push(id);
                }
            }
            next = self.past_spends_of(conn, &mut line, &opened).await?;
            asked = false;
        }
        Ok(line)
    }

    /// The spends of `makers` that only rows past the marks tell of, put in
    /// `line`; the spenders it does not hold yet.
    async fn past_spends_of(
        &self,
        conn: &mut SqliteConnection,
        line: &mut Line,
        makers: &[i64],
    ) -> Result<BTreeSet<i64>> {
        let mut named = Vec::new();
        for maker in makers {
            let txid = line.members[maker].txid.as_deref().unwrap_or_default();
            let by = self.past.get(&txid.to_ascii_lowercase());
            named.extend(by.into_iter().flatten().map(|(vout, by)| (maker, vout, by)));
        }
        if named.is_empty() {
            return Ok(BTreeSet::new());
        }
        let found: Vec<(i64, u32, i64)> = sqlx::query_as(NAMED_SQL)
            .bind(serde_json::to_string(&named)?)
            .fetch_all(&mut *conn)
            .await?;
        line.spends.extend(found.iter().copied());
        let ids = found.into_iter().map(|(_, _, id)| id);
        Ok(ids.filter(|id| !line.members.contains_key(id)).collect())
    }
}

#[cfg(test)]
#[path = "spends_tests.rs"]
pub(super) mod tests;
