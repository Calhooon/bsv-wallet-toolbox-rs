//! A ROW WHOSE `txid` IS STORED AS BYTES, not text (#1116), in one of the three
//! tables that hold a transaction's bytes. It is left as it is.
//!
//! No seek by a txid finds it, and the index of inputs is joined by the text. So
//! A ROW OF `transactions` THAT STANDS SO IS HELD AS A PAYMENT THE STORE CANNOT
//! READ:
//!
//! 1. While it stands, nothing beside it is given back by the store's own
//!    evidence: every question of `unread_bytes` asks for it beside the notes
//!    (`stands!`, one seek of the index on the txids).
//! 2. WHAT ITS BYTES SPEND STAYS SPENT BY IT. Each opening records the coins
//!    they name by the number of its row, where a record has the coins of an
//!    action not signed yet (`spends::named_unsigned`), so each question of who
//!    spends a coin, or what is built on a payment, finds it; and closes those
//!    of them that are open (`whole_index`). Bytes that are no transaction say
//!    nothing, and the first rule stands alone.
//!
//! EVERY OPENING LOOKS AT EVERY SUCH ROW of `transactions`, and at each of the two
//! other tables that an opening met so, wherever the marks stand, and names them
//! in its one warning. (A row of those two that came to hold bytes below the
//! marks is not met: what it spends was indexed while it was text.) It notes them
//! in `tx_inputs`, with no source, [`LEFT`] and the table and number of the row; so
//! the next opening knows one that reads as text since, and has its bytes read as
//! those of any row are (`unread_bytes::note_written_on`). A store that holds none
//! runs no statement for it: [`ANY`] is asked in the opening's first read, and the
//! notes come with the other notes.

use std::collections::BTreeSet;

use bsv_rs::transaction::Transaction;
use futures::TryStreamExt;
use sqlx::sqlite::SqliteRow;
use sqlx::SqliteConnection;

use super::competitor_proof::{inputs_of, names_every_source};
use super::spends::{not_recorded_on, record_named_on};
use super::stored_rows::{get, is_bytes, Unreadable};
use super::whole_index::HOLDERS;
use crate::error::Result;

/// `tx_inputs.source_vout` of the note of such a row; its `txid` is
/// [`note_of`]. The other notes: `unread_bytes`.
pub(crate) const LEFT: i64 = 3;

/// Whether a row of `transactions` is one, an expression of SQL: a value that is
/// bytes sorts after every text, so it is one seek of the index on the txids.
pub(super) const ANY: &str = "EXISTS (SELECT 1 FROM transactions WHERE txid >= X'')";

/// Those of `transactions` that stand: the rest of a query, with the same seek.
macro_rules! stands {
    () => {
        "FROM transactions WHERE txid >= X'' AND status <> 'failed'"
    };
}
pub(super) use stands;

/// Those rows, each with the bytes it holds, its own or its proof's.
const THEIR_BYTES: &str = "\
    SELECT t.transaction_id, CASE WHEN typeof(t.raw_tx) = 'blob' AND length(t.raw_tx) > 0 THEN t.raw_tx \
      WHEN typeof(p.raw_tx) = 'blob' THEN p.raw_tx END AS raw_tx \
    FROM transactions t LEFT JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id \
    WHERE t.txid >= X'' AND t.status <> 'failed'";

/// The rows whose txid a reading of the tables could not read.
#[derive(Default)]
pub(super) struct Left {
    /// What the opening's one warning names.
    pub named: Unreadable,
    /// Those stored as bytes ([`note_of`]), which [`look_on`] names.
    rows: BTreeSet<String>,
}

impl Left {
    /// The txid of a row of `table`, in lower case; `None` where it cannot be
    /// read.
    pub fn text_of(
        &mut self,
        row: &SqliteRow,
        (table, id): (&str, &str),
    ) -> Result<Option<String>> {
        let read = get::<&str>(row, "txid");
        if read.is_err() && is_bytes(row, "txid") {
            self.rows.insert(note_of(table, get(row, id)?));
            return Ok(None);
        }
        Ok(self.named.or_left(read)?.map(str::to_ascii_lowercase))
    }
}

fn note_of(table: &str, id: i64) -> String {
    format!("{table} {id}")
}

/// What an opening found of such rows.
#[derive(Default)]
pub(super) struct Found {
    /// Those of `transactions` that stand.
    pub standing: Vec<i64>,
    /// The txids of those an earlier opening left that are text now.
    pub read_since: BTreeSet<String>,
    /// The notes to write, and those of rows that are none any more.
    notes: Vec<String>,
    over: Vec<String>,
    /// The coins the bytes of `standing` spend that no record has.
    spends: Vec<(i64, String, u32)>,
}

/// Looks at each on a reader: those of `transactions` where there is `any`,
/// those this opening met (`left`, which names them), and the `noted` ones of an
/// earlier opening.
pub(super) async fn look_on(
    conn: &mut SqliteConnection,
    any: bool,
    noted: BTreeSet<String>,
    left: &mut Left,
) -> Result<Found> {
    let mut found = Found::default();
    let mut rows = std::mem::take(&mut left.rows);
    if any {
        let held = "SELECT transaction_id FROM transactions WHERE txid >= X''";
        let held: Vec<i64> = sqlx::query_scalar(held).fetch_all(&mut *conn).await?;
        rows.extend(held.into_iter().map(|id| note_of("transactions", id)));
        found.spends = spends_on(conn, &mut found.standing).await?;
        found.spends = not_recorded_on(conn, &found.spends).await?;
    }
    rows.extend(noted.iter().cloned());
    for note in rows {
        let (table, number) = note.split_once(' ').unwrap_or_default();
        let holder = HOLDERS.into_iter().find(|(held, _)| *held == table);
        let (Some((table, id)), Ok(number)) = (holder, number.parse::<i64>()) else {
            continue;
        };
        let sql = format!("SELECT {id}, txid FROM {table} WHERE {id} = ?");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(number);
        let row = row.fetch_optional(&mut *conn).await?;
        if let Some(row) = &row {
            let read = left.named.or_left(get::<Option<&str>>(row, "txid"))?;
            if is_bytes(row, "txid") {
                if !noted.contains(&note) {
                    found.notes.push(note);
                }
                continue;
            }
            let txid = read.flatten().filter(|txid| !txid.is_empty());
            found.read_since.extend(txid.map(str::to_ascii_lowercase));
        }
        if noted.contains(&note) {
            found.over.push(note);
        }
    }
    Ok(found)
}

/// The coins the bytes of each row that stands spend; the rows go to
/// `standing`, those too whose bytes are no transaction.
async fn spends_on(
    conn: &mut SqliteConnection,
    standing: &mut Vec<i64>,
) -> Result<Vec<(i64, String, u32)>> {
    let mut rows = sqlx::query(THEIR_BYTES).fetch(&mut *conn);
    let mut spends = Vec::new();
    while let Some(row) = rows.try_next().await? {
        let id: i64 = get(&row, "transaction_id")?;
        standing.push(id);
        let raw: Option<&[u8]> = get(&row, "raw_tx")?;
        let tx = raw.and_then(|raw| Transaction::from_binary(raw).ok());
        if let Some(tx) = tx.filter(names_every_source) {
            let coins = inputs_of(&tx).into_iter();
            spends.extend(coins.map(|(txid, vout)| (id, txid, vout)));
        }
    }
    Ok(spends)
}

impl Found {
    /// Whether the store says all of it already: an opening writes nothing.
    pub fn is_recorded(&self) -> bool {
        self.notes.is_empty() && self.over.is_empty() && self.spends.is_empty()
    }

    /// Writes the notes and the coins, on the write that moves the marks.
    pub async fn record_on(&self, conn: &mut SqliteConnection) -> Result<()> {
        for note in &self.over {
            sqlx::query(
                "DELETE FROM tx_inputs WHERE source_txid = '' AND source_vout = ? AND txid = ?",
            )
            .bind(LEFT)
            .bind(note)
            .execute(&mut *conn)
            .await?;
        }
        for note in &self.notes {
            sqlx::query(
                "INSERT OR IGNORE INTO tx_inputs (source_txid, source_vout, txid) VALUES ('', ?, ?)",
            )
            .bind(LEFT)
            .bind(note)
            .execute(&mut *conn)
            .await?;
        }
        for (id, txid, vout) in &self.spends {
            record_named_on(conn, *id, txid, *vout).await?;
        }
        Ok(())
    }
}
