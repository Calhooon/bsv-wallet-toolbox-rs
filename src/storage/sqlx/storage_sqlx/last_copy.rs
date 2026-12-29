//! WHAT A PURGE MAY REMOVE OF A TRANSACTION, one rule for the Monitor's and
//! the user's (#1000): a copy of its bytes, and a bundle that ends at it, only
//! where its proof row holds bytes that hash to its txid. A proof ends the
//! bundle, so the two are then all a reader needs; without them the copy, or
//! the bundle, is the last and stays, however old. SQLite has no such hash, so
//! each copy is read and hashed here, in the write that removes the other.

use futures::TryStreamExt;
use sqlx::SqliteConnection;

use super::unfail::asked_about_by_unfail;
use super::{commit, Result, StorageSqlx};
use crate::proof_leaf::hashes_to;
use crate::storage::sqlx::stored_rows::counted;

/// The rows one write reads and changes: other writers have their turn
/// between two.
const PER_WRITE: i64 = 500;

/// A row a purge may remove or clear: its id, its transaction's txid, the
/// bytes of the proof row, then of a request its own bytes and whether it
/// holds a bundle.
type Candidate = (i64, String, Option<Vec<u8>>, Option<Vec<u8>>, bool);

/// Old `completed` payments that hold bytes or a bundle beside the proof they
/// name, `?3`'s or, where it is null, every user's.
const COMPLETED_PAYMENTS: Purge = Purge {
    read: "SELECT t.transaction_id, t.txid, p.raw_tx, NULL, 1 \
        FROM transactions t \
        JOIN proven_txs p ON p.proven_tx_id = t.proven_tx_id AND p.txid = t.txid \
        WHERE t.transaction_id > ?1 AND t.status = 'completed' AND t.updated_at < ?2 \
          AND (t.raw_tx IS NOT NULL OR t.input_beef IS NOT NULL) \
          AND (?3 IS NULL OR t.user_id = ?3) \
        ORDER BY t.transaction_id LIMIT ?4",
    write: "UPDATE transactions SET raw_tx = NULL, input_beef = NULL, updated_at = ?2 \
        WHERE transaction_id IN (SELECT value FROM json_each(?1))",
};

/// Old ended requests. Left, whatever holds the bytes, is one with a row of
/// its transaction that is not `completed`: of a payment that stands, whose
/// proof or end is judged beside it later, and of one that ended, whose bundle
/// and whose every word it holds. Left too is every request the unfail pass
/// asks about (`unfail::asked_about_by_unfail`), a `doubleSpend` one beside
/// any row or none: it alone finds a failed payment that was mined after all.
/// That is asked first: the rows it keeps are read again by every purge.
const ENDED_REQUESTS: Purge = Purge {
    read: concat!(
        "SELECT r.proven_tx_req_id, r.txid, p.raw_tx, r.raw_tx, r.input_beef IS NOT NULL \
        FROM proven_tx_reqs r LEFT JOIN proven_txs p ON p.txid = r.txid \
        WHERE r.proven_tx_req_id > ?1 \
          AND r.status IN ('failed', 'invalid', 'doubleSpend') AND r.updated_at < ?2 \
          AND NOT ",
        asked_about_by_unfail!(),
        " AND NOT EXISTS (SELECT 1 FROM transactions t \
            WHERE t.txid = r.txid AND t.status <> 'completed') \
        ORDER BY r.proven_tx_req_id LIMIT ?4",
    ),
    write: DELETE_REQUESTS,
};

/// Old requests that reached their proof, but beside a payment that ended.
const COMPLETED_REQUESTS: Purge = Purge {
    read: "SELECT r.proven_tx_req_id, r.txid, p.raw_tx, r.raw_tx, r.input_beef IS NOT NULL \
        FROM proven_tx_reqs r LEFT JOIN proven_txs p ON p.txid = r.txid \
        WHERE r.proven_tx_req_id > ?1 \
          AND r.status = 'completed' AND r.proven_tx_id IS NOT NULL AND r.updated_at < ?2 \
          AND NOT EXISTS (SELECT 1 FROM transactions t \
            WHERE t.txid = r.txid AND t.status = 'failed') \
        ORDER BY r.proven_tx_req_id LIMIT ?4",
    write: DELETE_REQUESTS,
};

const DELETE_REQUESTS: &str = "DELETE FROM proven_tx_reqs \
    WHERE proven_tx_req_id IN (SELECT value FROM json_each(?1))";

/// One removal: what may go by its word and its age (`read`: the last id read,
/// the age, the user where it asks, how many), and the statement that removes those of it
/// the rule lets go (`write`: their ids, the time where it asks).
struct Purge {
    read: &'static str,
    write: &'static str,
}

/// Whether the store goes on holding all it needs of the transaction with the
/// candidate gone.
fn may_go((_, txid, proof, own, bundle): &Candidate) -> bool {
    let holds = |copy: &Option<Vec<u8>>| copy.as_deref().is_some_and(|raw| hashes_to(raw, txid));
    // Bytes that are not the transaction's, with no bundle, are nothing to keep.
    holds(proof) || (!bundle && !holds(own))
}

/// The candidates past `after`: the last one's id, and the ids of those that
/// may go. One row's bytes are held at a time.
async fn read_on(
    conn: &mut SqliteConnection,
    purge: &Purge,
    after: i64,
    cutoff: chrono::DateTime<chrono::Utc>,
    user: Option<i64>,
) -> Result<(Option<i64>, Vec<i64>)> {
    let mut rows = sqlx::query_as::<_, Candidate>(purge.read)
        .bind(after)
        .bind(cutoff)
        .bind(user)
        .bind(PER_WRITE)
        .fetch(conn);
    let (mut last, mut gone) = (None, Vec::new());
    while let Some(row) = rows.try_next().await? {
        last = Some(row.0);
        if may_go(&row) {
            gone.push(row.0);
        }
    }
    Ok((last, gone))
}

impl StorageSqlx {
    async fn purge_by(
        &self,
        purge: &Purge,
        cutoff: chrono::DateTime<chrono::Utc>,
        user: Option<i64>,
    ) -> Result<u32> {
        let (mut after, mut count) = (0, 0u32);
        loop {
            let mut tx = self.write_tx().await?;
            let (last, gone) = read_on(&mut tx, purge, after, cutoff, user).await?;
            if !gone.is_empty() {
                let done = sqlx::query(purge.write)
                    .bind(serde_json::Value::from(gone).to_string())
                    .bind(chrono::Utc::now())
                    .execute(&mut *tx)
                    .await?;
                count = count.saturating_add(counted(done.rows_affected()));
            }
            commit(tx).await?;
            let Some(last) = last else {
                return Ok(count);
            };
            after = last;
        }
    }

    /// Clears the bytes and the bundle of `completed` payments older than
    /// `cutoff`, of `user` or of everyone. Returns how many.
    pub(super) async fn clear_completed_payments(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
        user: Option<i64>,
    ) -> Result<u32> {
        self.purge_by(&COMPLETED_PAYMENTS, cutoff, user).await
    }

    /// Deletes ended requests older than `cutoff`. Returns how many.
    pub(super) async fn delete_ended_requests(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u32> {
        self.purge_by(&ENDED_REQUESTS, cutoff, None).await
    }

    /// Deletes requests that reached their proof, older than `cutoff`.
    /// Returns how many.
    pub(super) async fn delete_completed_requests(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
    ) -> Result<u32> {
        self.purge_by(&COMPLETED_REQUESTS, cutoff, None).await
    }
}
