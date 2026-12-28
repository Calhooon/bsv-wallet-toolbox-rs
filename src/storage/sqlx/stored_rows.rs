//! Reading a stored row whose columns may hold what their types do not. SQLite
//! holds any 64-bit number in any integer column, so a value past its field's
//! type is an error that names the row ([`read_row`]), never a panic. A counter
//! ends at the top of its type ([`one_more_attempt!`], [`one_more`]) and is
//! read held to it, and a basket's figure that is not one reads as 0.

use sqlx::sqlite::SqliteRow;
use sqlx::Row;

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

/// The column `vout` of a row of `outputs` that carries its `output_id`.
pub(super) fn vout(row: &SqliteRow) -> Result<i32> {
    read_row(row, entity::OUTPUT, "output_id", |row| row.try_get("vout"))
}

/// The SQL that counts one more attempt of a request. It ends at `i32::MAX`,
/// the most its field holds, and a count below 0 is none.
macro_rules! one_more_attempt {
    () => {
        "attempts = MIN(MAX(attempts, 0), 2147483646) + 1"
    };
}
pub(super) use one_more_attempt;

/// A stored count of attempts as its field holds it.
pub(super) fn attempts(stored: i64) -> i32 {
    i32::try_from(stored.max(0)).unwrap_or(i32::MAX)
}

/// One more than a stored count of attempts, ended as [`one_more_attempt!`].
pub(super) fn one_more(stored: i64) -> i32 {
    attempts(stored).saturating_add(1)
}

pub(super) fn request(row: &SqliteRow) -> Result<TableProvenTxReq> {
    read_row(row, entity::PROVEN_TX_REQ, "proven_tx_req_id", |row| {
        Ok(TableProvenTxReq {
            proven_tx_req_id: row.try_get("proven_tx_req_id")?,
            txid: row.try_get("txid")?,
            status: super::request_words::read(row.try_get("status")?),
            attempts: attempts(row.try_get("attempts")?),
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

/// A basket that asks for fewer coins than none asks for none, and one whose
/// least coin is no amount asks nothing of it.
pub(super) fn basket(row: &SqliteRow) -> Result<TableOutputBasket> {
    read_row(row, entity::OUTPUT_BASKET, "basket_id", |row| {
        let least: i64 = row.try_get("minimum_desired_utxo_value")?;
        Ok(TableOutputBasket {
            basket_id: row.try_get("basket_id")?,
            user_id: row.try_get("user_id")?,
            name: row.try_get("name")?,
            number_of_desired_utxos: row.try_get::<i32, _>("number_of_desired_utxos")?.max(0),
            minimum_desired_utxo_value: amounts::held(least).map_or(0, |_| least),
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
