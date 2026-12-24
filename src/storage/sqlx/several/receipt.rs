//! A receipt in a store of several users: what says it was taken.

use chrono::Utc;
use sqlx::SqliteConnection;

use super::serve_request_on;
use crate::services::broadcast_memory::{
    BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_MINED, BROADCAST_STATUS_SEEN,
};
use crate::storage::sqlx::competitor_proof::{apply_take_on, CompetitorCheck, TakeRows};
use crate::storage::sqlx::held_receipts::{record_take_on, was_taken};
use crate::storage::sqlx::internalize_action::create_proven_tx_req;
use crate::storage::sqlx::process_action::reconcile_tx_status_via_services;
use crate::storage::sqlx::storage_sqlx::commit;
use crate::storage::sqlx::StorageSqlx;
use crate::storage::traits::WalletStorageReader;
use crate::Result;

/// A receipt merged into the caller's own `nosend` transaction says that it
/// was sent, by some other road: the status sources are asked once, nothing
/// is posted, and one that holds it is the take, on record, in the write
/// that makes the request (of `bytes`, the transaction and its BEEF) where
/// there is none. Otherwise the transaction stays `nosend`, its user's to
/// send or give up.
pub(in crate::storage::sqlx) async fn take_what_the_network_holds(
    storage: &StorageSqlx,
    check: &CompetitorCheck,
    (raw_tx, beef): (&[u8], &[u8]),
    user: i64,
) {
    let taken = take_if_held(storage, check, (raw_tx, beef), user).await;
    if let Err(e) = taken {
        crate::storage::broadcast::post_broadcast_status_write_failed(check.txid(), &e);
    }
}

async fn take_if_held(
    storage: &StorageSqlx,
    check: &CompetitorCheck,
    (raw_tx, beef): (&[u8], &[u8]),
    user: i64,
) -> Result<()> {
    let Ok(services) = storage.get_services() else {
        return Ok(());
    };
    let answer = reconcile_tx_status_via_services(&*services, check.txid()).await;
    if answer.is_alive() {
        let takers = [(BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN)];
        let mut tx = storage.write_tx().await?;
        create_proven_tx_req(&mut tx, check.txid(), raw_tx, beef, "nosend").await?;
        let rows = TakeRows::HeldOf(user);
        apply_take_on(&mut tx, check, &takers, rows, Utc::now()).await?;
        commit(tx).await?;
    }
    Ok(())
}

/// The take of a transaction whose BUMP the tracker confirmed and whose
/// proof row the LAG gate deferred: the chain holds it.
async fn record_mined_claim(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    record_take_on(conn, txid, BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_MINED).await
}

/// A receipt merged into the caller's own `nosend` transaction, with no proof
/// stored of it. With a take on record, or a BUMP the tracker confirmed whose
/// row the LAG gate deferred (recorded as the chain's), the transaction is
/// `unproven` and its request `unmined`, made of `bytes` where there is none.
/// With neither, the caller's word is no take: nothing moves, and the answer
/// is `false`. The reference promotes on the caller's word alone.
pub(in crate::storage::sqlx) async fn merge_nosend_on(
    conn: &mut SqliteConnection,
    transaction_id: i64,
    txid: &str,
    (raw_tx, beef): (&[u8], &[u8]),
    has_proof: bool,
    now: chrono::DateTime<Utc>,
) -> Result<bool> {
    if !has_proof && !was_taken(&mut *conn, txid).await? {
        return Ok(false);
    }
    if has_proof {
        record_mined_claim(&mut *conn, txid).await?;
    }
    sqlx::query(
        "UPDATE transactions SET status = 'unproven', updated_at = ? WHERE transaction_id = ?",
    )
    .bind(now)
    .bind(transaction_id)
    .execute(&mut *conn)
    .await?;
    if !create_proven_tx_req(&mut *conn, txid, raw_tx, beef, "unmined").await? {
        serve_request_on(&mut *conn, txid, Some(beef), now).await?;
    }
    Ok(true)
}

/// The request of a new receipt, which this call `made` or found: a proof it
/// carries is the chain's take, and a request another user's act wrote serves
/// this user's transaction too. Whether it counts from this call.
pub(in crate::storage::sqlx) async fn serve_receipt_on(
    conn: &mut SqliteConnection,
    txid: &str,
    beef: &[u8],
    has_proof: bool,
    made: bool,
) -> Result<bool> {
    if has_proof {
        record_mined_claim(&mut *conn, txid).await?;
    }
    if made {
        return Ok(true);
    }
    serve_request_on(&mut *conn, txid, Some(beef), Utc::now()).await
}

/// Marks the caller's coins consumed by an internalized transaction's
/// inputs as spent by it. Runs inside the ambient SQL transaction.
///
/// `markUserInputsSpent` of the reference (wallet-toolbox
/// storage/methods/internalizeAction.ts:73-97) looks the outpoints up without
/// a user (:39-56) and closes every user's row at them. Here a call moves its
/// caller's rows alone: another user's coin at the outpoint is closed for
/// that user on evidence, never on this user's word.
///
/// A row is marked only while it is `spendable` and its `spent_by` is NULL or
/// already this transaction (the merge path marks again). One claimed by a
/// competing transaction is left as it is.
///
/// `spending_description` is never written (TS parity: `markUserInputsSpent`
/// writes none, unlike createAction's spend path, create_action.rs
/// `update_output_spent`).
///
/// Answers the `output_id` of each row it marked.
pub(in crate::storage::sqlx) async fn mark_callers_inputs_spent(
    conn: &mut SqliteConnection,
    (user_id, transaction_id): (i64, i64),
    input_outpoints: &[(String, u32)],
) -> Result<Vec<i64>> {
    let mut marked = Vec::new();
    let now = Utc::now();
    for (source_txid, vout) in input_outpoints {
        let rows: Vec<i64> = sqlx::query_scalar(
            "UPDATE outputs SET spendable = 0, spent_by = ?1, updated_at = ?2 \
             WHERE user_id = ?3 AND txid = ?4 AND vout = ?5 AND spendable = 1 \
               AND (spent_by IS NULL OR spent_by = ?1) \
             RETURNING output_id",
        )
        .bind(transaction_id)
        .bind(now)
        .bind(user_id)
        .bind(source_txid)
        .bind(*vout as i32)
        .fetch_all(&mut *conn)
        .await?;
        marked.extend(rows);
    }
    Ok(marked)
}
