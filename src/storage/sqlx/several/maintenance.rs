//! The passes over a store of several users.

use chrono::{DateTime, Utc};
use sqlx::sqlite::SqliteQueryResult;
use sqlx::SqliteConnection;

use super::{holds_several_users_on, several_users};
use crate::storage::sqlx::poisoned_chain::PoisonedTx;
use crate::storage::sqlx::storage_sqlx::hashing_copy_on;
use crate::storage::sqlx::StorageSqlx;
use crate::storage::traits::PurgeParams;
use crate::Result;

/// What is built on `row`, a row of `txid` that is ended, and on each of
/// `also`, rows of the txid ended with it. In a store of several users the
/// walk starts from the rows themselves: `spent_by` names a row of the coin's
/// own user, so it stays in the rows of the users whose rows it starts from.
/// In a store of one it is the txid's, from its first row.
pub(in crate::storage::sqlx) async fn descendants_of_ended(
    storage: &StorageSqlx,
    (txid, row): (&str, i64),
    also: &[i64],
) -> Result<Vec<PoisonedTx>> {
    let row = several_users(storage).await?.then_some(row);
    storage.poisoned_descendants_with(txid, row, also).await
}

/// `rows` of the pass that ages out old actions, each `(transaction_id,
/// user_id, reference)`, without a signed one whose request the send task
/// still sends: it is not abandoned, it waits to be posted, and ending it
/// would give up a payment its user made (the reference leaves its signed
/// pending rows too, `isSignedPending`, ts-stack@7adb87465
/// storage/methods/pendingSubmission.ts).
pub(in crate::storage::sqlx) async fn without_waiting_sends(
    storage: &StorageSqlx,
    mut rows: Vec<(i64, i64, String)>,
) -> Result<Vec<(i64, i64, String)>> {
    let mut conn = storage.pool().acquire().await?;
    if rows.is_empty() || !holds_several_users_on(&mut conn).await? {
        return Ok(rows);
    }
    let ids: Vec<i64> = rows.iter().map(|(id, ..)| *id).collect();
    let waiting: Vec<i64> = sqlx::query_scalar(
        "SELECT t.transaction_id FROM json_each(?) j \
         CROSS JOIN transactions t ON t.transaction_id = j.value \
         JOIN proven_tx_reqs r ON r.txid = t.txid AND r.status IN ('unsent', 'sending')",
    )
    .bind(serde_json::to_string(&ids)?)
    .fetch_all(&mut *conn)
    .await?;
    rows.retain(|(id, ..)| !waiting.contains(id));
    Ok(rows)
}

/// The bytes a request's input BEEF is pruned by: a copy that hashes to the
/// request's txid; with none held, none, and the BEEF keeps every entry. In a
/// store of one user, the request's own.
pub(in crate::storage::sqlx) async fn bytes_to_compact(
    storage: &StorageSqlx,
    request_id: i64,
    raw_tx: &Option<Vec<u8>>,
) -> Result<Option<Vec<u8>>> {
    let mut conn = storage.pool().acquire().await?;
    if !holds_several_users_on(&mut conn).await? {
        return Ok(raw_tx.clone());
    }
    let txid: Option<String> =
        sqlx::query_scalar("SELECT txid FROM proven_tx_reqs WHERE proven_tx_req_id = ?")
            .bind(request_id)
            .fetch_optional(&mut *conn)
            .await?;
    let Some(txid) = txid else {
        return Ok(None);
    };
    let copy = hashing_copy_on(&mut conn, &txid, raw_tx.as_deref()).await?;
    Ok(copy.map(|copy| copy.raw_tx))
}

/// The user's purge of failed requests: the ones this user's rows alone name.
/// One another user's row names, or none, is the monitor's purge's to delete.
/// A `failed` row of another user's counts here, where `request_need_on`
/// leaves it out: that one says whose word a request keeps, this deletes the
/// record, and a failed row's request is what the unfail task and a later take
/// read.
pub(in crate::storage::sqlx) async fn purge_failed_requests_of(
    conn: &mut SqliteConnection,
    user_id: i64,
    cutoff: DateTime<Utc>,
) -> Result<SqliteQueryResult> {
    Ok(sqlx::query(
        r#"
        DELETE FROM proven_tx_reqs
        WHERE status IN ('failed', 'invalid', 'doubleSpend')
          AND updated_at < ?1
          AND EXISTS (SELECT 1 FROM transactions t
                      WHERE t.txid = proven_tx_reqs.txid AND t.user_id = ?2)
          AND NOT EXISTS (SELECT 1 FROM transactions t
                          WHERE t.txid = proven_tx_reqs.txid AND t.user_id <> ?2)
        "#,
    )
    .bind(cutoff)
    .bind(user_id)
    .execute(conn)
    .await?)
}

/// The monitor's events are the store's, no user's: the monitor's purge
/// deletes them, but for the outputs the unfail task has still to try again.
/// In a store of one user, that user's purge does.
pub(in crate::storage::sqlx) async fn purge_monitor_events(
    storage: &StorageSqlx,
    params: &PurgeParams,
    count: &mut u32,
    log: &mut String,
) -> Result<()> {
    if !(params.purge_completed || params.purge_failed) || !several_users(storage).await? {
        return Ok(());
    }
    let age = std::time::Duration::from_secs(u64::from(params.max_age_days) * 86_400);
    let deleted = storage.cleanup_monitor_events(age).await? as u32;
    *count += deleted;
    if deleted > 0 {
        log.push_str(&format!("Deleted {deleted} old monitor events\n"));
    }
    Ok(())
}
