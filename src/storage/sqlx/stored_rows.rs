//! Reading a stored row whose columns may hold what their types do not. SQLite
//! holds any value in any column, so one that its field cannot hold is an
//! error that names the row ([`get`], [`read_row`]), never a panic and never
//! another number in its place. A counter ends at the top of its type
//! ([`one_more_attempt!`], [`one_more`]) and is read held to it, and a
//! basket's figure that is not one reads as a new basket's ([`basket`]).

use sqlx::sqlite::SqliteRow;
use sqlx::{Column, Decode, Row, Sqlite, Type};

use super::amounts;
use super::sync::entity_names as entity;
use crate::error::{Error, Result};
use crate::storage::entities::{TableCommission, TableOutputBasket, TableProvenTxReq};

/// `read` of the row of `entity` whose id is in `id`; where it cannot be read,
/// an error that names the row.
pub(super) fn read_row<T>(
    row: &SqliteRow,
    entity: &str,
    id: &str,
    read: impl FnOnce(&SqliteRow) -> std::result::Result<T, sqlx::Error>,
) -> Result<T> {
    read(row).map_err(|unreadable| {
        let id = row.try_get::<i64, _>(id).unwrap_or_default();
        Error::StorageError(format!(
            "the row of {entity} {id} cannot be read: {unreadable}"
        ))
    })
}

/// [`read_row`] of each of `rows`.
pub(super) fn read_rows<T>(
    rows: &[SqliteRow],
    entity: &str,
    id: &str,
    read: impl Fn(&SqliteRow) -> std::result::Result<T, sqlx::Error>,
) -> Result<Vec<T>> {
    rows.iter()
        .map(|row| read_row(row, entity, id, &read))
        .collect()
}

/// `read` of each of `rows`, for a pass or a listing that is about no one row:
/// one it cannot read is left out and stays in the store as it is, named in
/// the one warning the call gives. A fault that is not a row's ends the call.
pub(super) fn readable<T>(
    rows: &[SqliteRow],
    read: impl Fn(&SqliteRow) -> Result<T>,
) -> Result<Vec<T>> {
    let mut left = Unreadable::default();
    let held = left.each(rows, read)?;
    left.warn();
    Ok(held)
}

/// The rows a pass leaves as they are, for its one warning ([`Self::warn`]).
#[derive(Default)]
pub(super) struct Unreadable {
    rows: usize,
    first: Vec<String>,
}

impl Unreadable {
    /// The most rows one warning names; it says how many there are.
    const NAMED: usize = 10;

    /// `read` of each of `rows` but those it leaves.
    pub(super) fn each<T>(
        &mut self,
        rows: &[SqliteRow],
        read: impl Fn(&SqliteRow) -> Result<T>,
    ) -> Result<Vec<T>> {
        let mut held = Vec::with_capacity(rows.len());
        for row in rows {
            held.extend(self.or_left(read(row))?);
        }
        Ok(held)
    }

    /// What was read; `None`, noted, where the error is about a row's own
    /// words, and any other error as it is.
    pub(super) fn or_left<T>(&mut self, read: Result<T>) -> Result<Option<T>> {
        match read {
            Ok(held) => Ok(Some(held)),
            Err(Error::StorageError(said) | Error::ValidationError(said)) => {
                self.leave(said);
                Ok(None)
            }
            Err(fault) => Err(fault),
        }
    }

    /// Whether none was left.
    pub(super) fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Notes one that is left, and what was said of it.
    pub(super) fn leave(&mut self, said: String) {
        self.rows = self.rows.saturating_add(1);
        if self.first.len() < Self::NAMED {
            self.first.push(said);
        }
    }

    /// How many were left and what was said of the first of them; `None`
    /// where none was.
    pub(super) fn told(self) -> Option<(usize, String)> {
        (self.rows > 0).then(|| (self.rows, self.first.join("; ")))
    }

    /// The one warning, where a row was left.
    pub(super) fn warn(self) {
        if let Some((left, rows)) = self.told() {
            tracing::warn!(
                left,
                rows = %rows,
                "stored rows that cannot be read are left as they are, and the others go on"
            );
        }
    }
}

/// The number columns that say which row one is, a row's own ahead of the
/// ones it refers to.
const NUMBERS: [&str; 10] = [
    "output_id",
    "commission_id",
    "certificate_id",
    "proven_tx_req_id",
    "transaction_id",
    "proven_tx_id",
    "basket_id",
    "sync_state_id",
    "event_id",
    "user_id",
];

/// The column `column` of `row` as its field holds it; else an error that
/// names the row, by the first of its numbers that it carries, by its txid or
/// key, or by its columns.
pub(super) fn get<'r, T>(row: &'r SqliteRow, column: &str) -> Result<T>
where
    T: Decode<'r, Sqlite> + Type<Sqlite>,
{
    row.try_get(column).map_err(|unreadable| {
        Error::StorageError(format!(
            "the row of {} cannot be read: {unreadable}",
            name(row)
        ))
    })
}

fn name(row: &SqliteRow) -> String {
    let numbered = NUMBERS.iter().find_map(|column| {
        let id = row.try_get::<i64, _>(column).ok()?;
        Some(format!("{} {id}", entity_of(column)))
    });
    let worded = || {
        let of = |column| Some(format!("{column} {}", row.try_get::<&str, _>(column).ok()?));
        of("txid").or_else(|| of("key"))
    };
    numbered.or_else(worded).unwrap_or_else(|| {
        let columns = row.columns().iter().map(|column| column.name());
        columns.collect::<Vec<_>>().join(", ")
    })
}

/// The entity whose number a column holds.
fn entity_of(column: &str) -> &str {
    match column {
        "output_id" => entity::OUTPUT,
        "commission_id" => entity::COMMISSION,
        "certificate_id" => entity::CERTIFICATE,
        "proven_tx_req_id" => entity::PROVEN_TX_REQ,
        "transaction_id" => entity::TRANSACTION,
        "proven_tx_id" => entity::PROVEN_TX,
        "basket_id" => entity::OUTPUT_BASKET,
        column => column.trim_end_matches("_id"),
    }
}

/// The whole number a column holds; `None` where it holds anything else.
pub(super) fn whole(
    row: &SqliteRow,
    column: &str,
) -> std::result::Result<Option<i64>, sqlx::Error> {
    match row.try_get(column) {
        Ok(number) => Ok(Some(number)),
        Err(sqlx::Error::ColumnDecode { .. }) => Ok(None),
        Err(absent) => Err(absent),
    }
}

/// A yes or no of a row; one that is no whole number is no, as the SQL that
/// asks for a yes (`= 1`) reads it.
pub(super) fn flag(row: &SqliteRow, column: &str) -> std::result::Result<bool, sqlx::Error> {
    Ok(whole(row, column)?.is_some_and(|held| held != 0))
}

/// Where a script stands in its transaction's bytes, or how long it is; 0, as
/// one not set, where it is none. No reader finds a script by it.
pub(super) fn script_figure(
    row: &SqliteRow,
    column: &str,
) -> std::result::Result<i32, sqlx::Error> {
    let held = whole(row, column)?;
    Ok(held.and_then(|held| i32::try_from(held).ok()).unwrap_or(0))
}

/// What a column holds, for a text about it.
pub(super) fn shown(row: &SqliteRow, column: &str) -> String {
    let number = row.try_get::<i64, _>(column).map(|n| n.to_string());
    let fraction = |_| row.try_get::<f64, _>(column).map(|n| n.to_string());
    let text = |_| row.try_get::<&str, _>(column).map(|t| format!("{t:?}"));
    let shown = number.or_else(fraction).or_else(text);
    shown.unwrap_or_else(|_| "no number".to_string())
}

/// `stored`, the figure `column` of the row `row` names, as `T`; else an error
/// that names both.
pub(super) fn fits<T: TryFrom<i64>>(
    row: impl std::fmt::Display,
    column: &str,
    stored: i64,
) -> Result<T> {
    T::try_from(stored).map_err(|_| {
        Error::StorageError(format!(
            "the row of {row} cannot be read: it holds {stored} as {column}"
        ))
    })
}

/// How many rows a statement counted or changed, held to the most a `u32`
/// says.
pub(super) fn counted(rows: impl TryInto<u32>) -> u32 {
    rows.try_into().unwrap_or(u32::MAX)
}

/// The index of an output: 0 to the most the field of one holds.
pub(super) fn index(stored: i64) -> Option<u32> {
    u32::try_from(i32::try_from(stored).ok()?).ok()
}

/// The column `vout` of a row of `outputs`; where it holds no index, an error
/// that names the row.
pub(super) fn vout(row: &SqliteRow) -> Result<u32> {
    let stored = get(row, "vout")?;
    index(stored).ok_or_else(|| {
        let output = format!("output {}", get(row, "output_id").unwrap_or(0i64));
        Error::StorageError(format!(
            "the row of {output} cannot be read: it holds {stored} as vout"
        ))
    })
}

/// The txid of an output's row `o`, in SQL: its own, or its transaction's where
/// it has none, as a row that a sync brought ahead of its action's signing may
/// have (#1001); NULL or empty while neither is signed. Every read of an
/// output's outpoint asks it. The transaction is read for a row with no txid
/// alone.
macro_rules! output_txid {
    () => {
        "IIF(o.txid <> '', o.txid, \
             (SELECT made.txid FROM transactions made WHERE made.transaction_id = o.transaction_id))"
    };
}
pub(super) use output_txid;

/// [`output_txid!`], for a statement that is formatted.
pub(super) const OUTPUT_TXID: &str = output_txid!();

/// The SQL that counts one more attempt of a request. It ends at `i32::MAX`,
/// the most its field holds, and a count that is below 0 or no number is none.
macro_rules! one_more_attempt {
    () => {
        "attempts = MIN(MAX(CAST(attempts AS INTEGER), 0), 2147483646) + 1"
    };
}
pub(super) use one_more_attempt;

/// A stored count of attempts as its field holds it.
pub(super) fn attempts(stored: i64) -> i32 {
    i32::try_from(stored.max(0)).unwrap_or(i32::MAX)
}

/// The column `attempts` of a row, as [`attempts`]; 0 where it holds no whole
/// number.
pub(super) fn attempts_of(row: &SqliteRow) -> Result<i32> {
    Ok(attempts(whole(row, "attempts")?.unwrap_or(0)))
}

/// One more than a stored count of attempts, ended as [`one_more_attempt!`].
pub(super) fn one_more(stored: i64) -> i32 {
    attempts(stored).saturating_add(1)
}

pub(super) fn request(row: &SqliteRow) -> Result<TableProvenTxReq> {
    let attempts = attempts_of(row)?;
    read_row(row, entity::PROVEN_TX_REQ, "proven_tx_req_id", |row| {
        Ok(TableProvenTxReq {
            proven_tx_req_id: row.try_get("proven_tx_req_id")?,
            txid: row.try_get("txid")?,
            status: super::request_words::read(row.try_get("status")?),
            attempts,
            history: row.try_get("history")?,
            notified: row.try_get::<i64, _>("notified")? != 0,
            notify: row.try_get("notify").unwrap_or_default(),
            raw_tx: row.try_get("raw_tx").ok().flatten(),
            input_beef: row.try_get("input_beef").ok().flatten(),
            proven_tx_id: row.try_get("proven_tx_id")?,
            batch: row.try_get("batch").ok(),
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
        })
    })
}

/// How many coins of change a new basket asks for, and the least satoshis of
/// one.
pub(super) const DESIRED_UTXOS: i32 = 6;
pub(super) const LEAST_UTXO: i64 = 10_000;

/// A basket. A figure of its two that is none, below 0, past what its field
/// holds or not a whole number, reads as a new basket's
/// ([`DESIRED_UTXOS`], [`LEAST_UTXO`]); a 0 is what its owner asked.
pub(super) fn basket(row: &SqliteRow) -> Result<TableOutputBasket> {
    let desired = whole(row, "number_of_desired_utxos")?
        .and_then(|desired| i32::try_from(desired).ok())
        .filter(|desired| *desired >= 0);
    let least =
        whole(row, "minimum_desired_utxo_value")?.filter(|least| amounts::held(*least).is_some());
    read_row(row, entity::OUTPUT_BASKET, "basket_id", |row| {
        Ok(TableOutputBasket {
            basket_id: row.try_get("basket_id")?,
            user_id: row.try_get("user_id")?,
            name: row.try_get("name")?,
            number_of_desired_utxos: desired.unwrap_or(DESIRED_UTXOS),
            minimum_desired_utxo_value: least.unwrap_or(LEAST_UTXO),
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
        })
    })
}

pub(super) fn commission(row: &SqliteRow) -> Result<TableCommission> {
    read_row(row, entity::COMMISSION, "commission_id", |row| {
        Ok(TableCommission {
            commission_id: row.try_get("commission_id")?,
            user_id: row.try_get("user_id")?,
            transaction_id: row.try_get("transaction_id")?,
            satoshis: row.try_get("satoshis")?,
            payer_locking_script: row.try_get("locking_script")?,
            key_offset: row.try_get("key_offset")?,
            is_redeemed: row.try_get("is_redeemed")?,
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
        })
    })
}
