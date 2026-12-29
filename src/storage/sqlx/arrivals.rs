//! HOW A RECEIVED PAYMENT ARRIVED: over a parent its bundle carried with no
//! proof, or over proven ones alone. Kept in `action_records.over_unproven`
//! (migration 010) and asked by `received_rule.rs`: no record is "not known",
//! and such a payment waits for its proof as one over an unproven parent does.
//!
//! The receive door writes it with a row that waits for its proof. One an
//! earlier version or a sync wrote, or whose proof was taken away, has none:
//! it is read from the bundle the row keeps (`transactions.input_beef`), at the
//! opening of the store, in the sync's write or in the write that takes the
//! proof.

use std::collections::HashSet;

use bsv_rs::transaction::beef_stream::{Element, Hash32};
use bsv_rs::transaction::BeefStream;
use sqlx::SqliteConnection;

use super::stored_rows::{get, Unreadable};
use super::StorageSqlx;
use crate::storage::beef_verification::over_unproven;
use crate::Result;

/// The received rows that wait for a proof, hold their bundle and have no
/// record of how they arrived. The status index is the seek.
const UNREAD: &str = "\
    SELECT t.transaction_id FROM transactions t \
    LEFT JOIN action_records a ON a.transaction_id = t.transaction_id \
    WHERE t.status IN ('unproven', 'sending') AND t.is_outgoing = 0 \
      AND a.over_unproven IS NULL AND length(t.input_beef) > 0";

/// Did `txid` arrive in the bundle `beef` over a parent with no proof
/// ([`over_unproven`])? `None` where the bundle cannot be read, or does not
/// carry `txid` whole.
fn read_bundle(beef: &[u8], txid: &str) -> Option<bool> {
    let mut subject: Hash32 = hex::decode(txid).ok()?.try_into().ok()?;
    subject.reverse();
    let mut proven = HashSet::new();
    let mut held = None;
    let mut stream = BeefStream::new(beef);
    while let Some(element) = stream.next_element().ok()? {
        if let Element::Tx {
            txid,
            bump_index,
            body,
            ..
        } = element
        {
            if bump_index.is_some() {
                proven.insert(txid);
            }
            if txid == subject {
                held = Some((bump_index, body));
            }
        }
    }
    held.map(|(bump, body)| over_unproven(bump, &body, &proven))
}

/// Writes how the received row `transaction_id` of `txid` arrived.
pub(super) async fn record_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    txid: &str,
    over_unproven: bool,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO action_records (transaction_id, txid, over_unproven) VALUES (?, lower(?), ?) \
         ON CONFLICT(transaction_id) DO UPDATE \
         SET txid = excluded.txid, over_unproven = excluded.over_unproven",
    )
    .bind(transaction_id)
    .bind(txid)
    .bind(over_unproven)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// What the bundle of each row with no record tells, read one at a time. One
/// that cannot be read is left out, and keeps no record.
async fn unread_on(conn: &mut SqliteConnection) -> Result<Vec<(i64, String, bool)>> {
    let rows: Vec<i64> = sqlx::query_scalar(UNREAD).fetch_all(&mut *conn).await?;
    let mut read = Vec::new();
    let mut left = Unreadable::default();
    for id in rows {
        let row = sqlx::query(
            "SELECT transaction_id, txid, input_beef FROM transactions WHERE transaction_id = ?",
        )
        .bind(id)
        .fetch_one(&mut *conn)
        .await?;
        let held = get::<Option<String>>(&row, "txid")
            .and_then(|txid| Ok((txid.unwrap_or_default(), get::<&[u8]>(&row, "input_beef")?)));
        if let Some((txid, beef)) = left.or_left(held)? {
            if let Some(over) = read_bundle(beef, &txid) {
                read.push((id, txid, over));
            }
        }
    }
    left.warn();
    Ok(read)
}

/// In the caller's write: the rows a sync brought, or whose proof was taken
/// away.
pub(super) async fn read_unread_on(conn: &mut SqliteConnection) -> Result<()> {
    for (id, txid, over) in unread_on(conn).await? {
        record_on(conn, id, &txid, over).await?;
    }
    Ok(())
}

impl StorageSqlx {
    /// At an opening: the rows an earlier version left. Where there is none
    /// nothing is written, nor to a store opened read-only.
    pub(super) async fn read_arrivals(&self) -> Result<()> {
        let read = unread_on(&mut *self.pool().acquire().await?).await?;
        if read.is_empty() || self.is_read_only().await? {
            return Ok(());
        }
        let mut tx = self.write_tx().await?;
        for (id, txid, over) in read {
            record_on(&mut tx, id, &txid, over).await?;
        }
        super::storage_sqlx::commit(tx).await
    }
}
