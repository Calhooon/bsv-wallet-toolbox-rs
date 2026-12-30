//! HOW A RECEIVED PAYMENT ARRIVED: over a parent its bundle carried with no
//! proof, or over proven ones alone. Kept in `action_records.over_unproven`
//! (migration 010) and asked by `received_rule.rs`: no record is "not known",
//! and such a payment is held as one over an unproven parent is: before its
//! proof its coin is spent only by an action that names the rule
//! for it.
//!
//! The receive door writes it with a row that waits for its proof. One an
//! earlier version or a sync wrote, or whose proof was taken away, has none:
//! it is read once from the bundle the row keeps (`transactions.input_beef`),
//! at the opening of a store that can be written, in the sync's write or in the
//! write that takes the proof. A bundle that cannot be read is recorded as over
//! a parent with no proof.

use std::collections::HashSet;

use bsv_rs::transaction::beef_stream::{Element, Hash32};
use bsv_rs::transaction::BeefStream;
use sqlx::SqliteConnection;

use super::stored_rows::get;
use super::StorageSqlx;
use crate::storage::beef_verification::over_unproven;
use crate::Result;

/// The received rows that wait for a proof, hold their bundle and have no
/// record of how they arrived. A row with a record is told by the status index
/// and the record alone, its own page not read: every opening asks this.
const UNREAD: &str = "\
    SELECT t.transaction_id FROM ( \
        SELECT w.transaction_id FROM transactions w \
        WHERE w.status IN ('unproven', 'sending') \
          AND NOT EXISTS (SELECT 1 FROM action_records a \
                          WHERE a.transaction_id = w.transaction_id \
                            AND a.over_unproven IS NOT NULL) \
    ) waits CROSS JOIN transactions t ON t.transaction_id = waits.transaction_id \
    WHERE t.is_outgoing = 0 AND length(t.input_beef) > 0";

/// Did `txid` arrive in the bundle `beef` over a parent with no proof
/// ([`over_unproven`])? `None` where the bundle cannot be read, or does not
/// carry `txid` whole.
pub(crate) fn read_bundle(beef: &[u8], txid: &str) -> Option<bool> {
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
    txid: Option<&str>,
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
/// that cannot be read, or does not carry the payment, is told as over a parent
/// with no proof: the payment waits for its proof, and the bundle is not read
/// again.
async fn unread_on(conn: &mut SqliteConnection) -> Result<Vec<(i64, Option<String>, bool)>> {
    let rows: Vec<i64> = sqlx::query_scalar(UNREAD).fetch_all(&mut *conn).await?;
    let mut read = Vec::with_capacity(rows.len());
    for id in rows {
        let row = sqlx::query(
            "SELECT transaction_id, txid, input_beef FROM transactions WHERE transaction_id = ?",
        )
        .bind(id)
        .fetch_one(&mut *conn)
        .await?;
        let txid = get::<Option<String>>(&row, "txid").ok().flatten();
        let beef = get::<&[u8]>(&row, "input_beef").ok();
        let told = txid.as_deref().zip(beef);
        let over = told.and_then(|(txid, beef)| read_bundle(beef, txid));
        read.push((id, txid, over.unwrap_or(true)));
    }
    Ok(read)
}

/// In the caller's write: the rows a sync brought, or whose proof was taken
/// away.
pub(super) async fn read_unread_on(conn: &mut SqliteConnection) -> Result<()> {
    for (id, txid, over) in unread_on(conn).await? {
        record_on(conn, id, txid.as_deref(), over).await?;
    }
    Ok(())
}

impl StorageSqlx {
    /// At an opening: the rows an earlier version left. Where there is none
    /// nothing is written. A store opened read-only could not record what a
    /// bundle tells, so none is read there, and the arrival stays not known.
    /// Answers how many bundles were read.
    pub(super) async fn read_arrivals(&self) -> Result<usize> {
        let sql = format!("SELECT EXISTS ({UNREAD})");
        let waits: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_one(self.pool())
            .await?;
        if !waits || self.is_read_only().await? {
            return Ok(0);
        }
        let read = unread_on(&mut *self.pool().acquire().await?).await?;
        let bundles = read.len();
        let mut tx = self.write_tx().await?;
        for (id, txid, over) in read {
            record_on(&mut tx, id, txid.as_deref(), over).await?;
        }
        super::storage_sqlx::commit(tx).await?;
        Ok(bundles)
    }
}

#[cfg(test)]
mod tests {
    use crate::{StorageSqlx, WalletStorageWriter};

    /// Four received payments with no record of how they arrived, each beside
    /// a bundle that cannot be read: bytes that are no bundle, a cut one, a
    /// text, and one beside no txid.
    async fn seed(store: &StorageSqlx) {
        store.migrate("arrivals", &"0".repeat(64)).await.unwrap();
        store.make_available().await.unwrap();
        let (user, _) = store.find_or_insert_user(&"a".repeat(66)).await.unwrap();
        for (n, (txid, beef)) in [
            ("'11'", "X'DEADBEEF'"),
            ("printf('%064d', 1)", "X'0100BEEF00'"),
            ("printf('%064d', 2)", "'a text'"),
            ("NULL", "X'0100BEEF0000'"),
        ]
        .into_iter()
        .enumerate()
        {
            let sql = format!(
                "INSERT INTO transactions (user_id, status, reference, is_outgoing, description, \
                 txid, input_beef) VALUES (?, 'unproven', 'r{n}', 0, 'a payment', {txid}, {beef})"
            );
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(user.user_id)
                .execute(store.writer())
                .await
                .unwrap();
        }
    }

    /// How many payments are recorded as over a parent with no proof.
    async fn recorded(store: &StorageSqlx) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM action_records WHERE over_unproven = 1")
            .fetch_one(store.pool())
            .await
            .unwrap()
    }

    /// A bundle that cannot be read is read at the first opening alone, and
    /// its payment is recorded as one that waits for its proof.
    #[tokio::test]
    async fn a_bundle_that_cannot_be_read_is_read_once() {
        let store = StorageSqlx::in_memory().await.unwrap();
        seed(&store).await;
        assert_eq!(store.read_arrivals().await.unwrap(), 4);
        assert_eq!(store.read_arrivals().await.unwrap(), 0, "read again");
        assert_eq!(recorded(&store).await, 4);
    }

    /// A store opened read-only cannot record what a bundle tells, so no
    /// opening of it reads one. The next that can write reads each once.
    #[tokio::test]
    async fn a_store_opened_read_only_reads_no_bundle() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wallet.db").display().to_string();
        let store = StorageSqlx::open(&path).await.unwrap();
        seed(&store).await;
        drop(store);
        for opening in 1..=2 {
            let url = format!("sqlite:{path}?mode=ro");
            let store = StorageSqlx::new(&url).await.unwrap();
            store.make_available().await.unwrap();
            let read = store.read_arrivals().await.unwrap();
            assert_eq!(read, 0, "bundles read, opening {opening}");
            assert_eq!(recorded(&store).await, 0);
        }
        let store = StorageSqlx::open(&path).await.unwrap();
        assert_eq!(store.read_arrivals().await.unwrap(), 4);
        assert_eq!(store.read_arrivals().await.unwrap(), 0, "read again");
        assert_eq!(recorded(&store).await, 4);
    }
}
