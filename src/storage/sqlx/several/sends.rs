//! The monitor's sends and the notes on them, where users share a request.

use chrono::{DateTime, Utc};
use sqlx::SqliteConnection;

use super::{holds_several_users_on, UnminedCause};
use crate::services::broadcast_memory::{BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN};
use crate::storage::sqlx::abort_recovery::note_request_on;
use crate::storage::sqlx::held_receipts::record_take_on;
use crate::storage::sqlx::storage_sqlx::{append_req_history_note, hashing_copy_on, OFFERS_KEY};
use crate::storage::sqlx::StorageSqlx;
use crate::Result;

/// The bytes that send `txid`: a copy the store holds that hashes to the txid;
/// with none, the request's own (`asked`), where they are any.
pub(in crate::storage::sqlx) async fn bytes_to_send(
    storage: &StorageSqlx,
    txid: &str,
    asked: &Option<Vec<u8>>,
) -> Result<Option<Vec<u8>>> {
    let asked = asked.as_ref().filter(|raw| !raw.is_empty());
    if let Some(raw) = asked.filter(|raw| crate::proof_leaf::hashes_to(raw, txid)) {
        return Ok(Some(raw.clone()));
    }
    let mut conn = storage.pool().acquire().await?;
    let copy = hashing_copy_on(&mut conn, txid, None).await?;
    Ok(copy.map(|copy| copy.raw_tx).or(asked.cloned()))
}

/// The bytes that announce `txid` again: only a copy that hashes to it. In a
/// store of one user, those `read` of its request, else its row.
pub(in crate::storage::sqlx) async fn bytes_to_announce(
    storage: &StorageSqlx,
    txid: &str,
    read: Option<(Vec<u8>,)>,
) -> Result<Option<(Vec<u8>,)>> {
    let mut conn = storage.pool().acquire().await?;
    if !holds_several_users_on(&mut conn).await? {
        return Ok(read);
    }
    let copy = hashing_copy_on(&mut conn, txid, None).await?;
    Ok(copy.map(|copy| (copy.raw_tx,)))
}

/// The word of one user's post on a request another user's row waits on: a
/// note there. The request keeps its word, its attempts and its clock, which
/// is the other user's payment's.
pub(in crate::storage::sqlx) async fn note_word_beside_on(
    conn: &mut SqliteConnection,
    txid: &str,
    outcome: &str,
    words: serde_json::Value,
) -> Result<()> {
    let (attempts, history): (i64, String) =
        sqlx::query_as("SELECT attempts, history FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_one(&mut *conn)
            .await?;
    let history = append_req_history_note(
        &history,
        serde_json::json!({
            "when": Utc::now().to_rfc3339(),
            "what": "immediateBroadcastHint",
            "outcome": outcome,
            "attempts": attempts,
            "words": words,
            "nextReaskMinutes": null,
        }),
    );
    sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
        .bind(history)
        .bind(txid)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Does another user's row of the received payment `txid`, whose hold ends,
/// read `unproven` on that user's own word (a success that named no taker)?
pub(in crate::storage::sqlx) async fn kept_by_another_on(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM transactions k JOIN transactions e \
         ON e.txid = k.txid AND e.user_id <> k.user_id \
         WHERE k.txid = ? AND k.status = 'unproven' AND e.status = 'sending')",
    )
    .bind(txid)
    .fetch_one(conn)
    .await?)
}

/// The request of a payment whose hold ended beside such a row
/// ([`kept_by_another_on`]): as that word alone would have left it, asked for
/// its proof, off the schedule of offers.
pub(in crate::storage::sqlx) async fn keep_asking_on(
    conn: &mut SqliteConnection,
    txid: &str,
    now: DateTime<Utc>,
) -> Result<()> {
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'unmined', \
           history = json_remove(history, '$.' || ?) WHERE txid = ?",
    )
    .bind(OFFERS_KEY)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    let cause = UnminedCause::RowRead("unproven".to_string());
    note_request_on(conn, txid, cause.note(now)).await
}

/// A transaction a provider served and this write stored a request for
/// (`made`, the rows it wrote): the network's hold of it is on record, what
/// its `unmined` rests on.
pub(in crate::storage::sqlx) async fn record_held_on(
    conn: &mut SqliteConnection,
    txid: &str,
    made: u64,
) -> Result<()> {
    if made > 0 && holds_several_users_on(&mut *conn).await? {
        let (provider, word) = (BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN);
        record_take_on(conn, txid, provider, word).await?;
    }
    Ok(())
}
