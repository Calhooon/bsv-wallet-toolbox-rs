//! A receipt in a store of several users: what says it was taken.

use chrono::Utc;
use sqlx::SqliteConnection;

use crate::services::broadcast_memory::{
    BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_MINED, BROADCAST_STATUS_SEEN,
};
use crate::storage::sqlx::competitor_proof::{apply_take_on, CompetitorCheck, TakeRows};
use crate::storage::sqlx::held_receipts::record_take_on;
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
pub(in crate::storage::sqlx) async fn record_mined_claim(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<()> {
    record_take_on(conn, txid, BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_MINED).await
}
