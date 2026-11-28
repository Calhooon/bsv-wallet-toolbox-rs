//! Fixture support: a transaction whose bytes hash to its txid.
//!
//! The proof funnel stores a proof row only for a transaction the store
//! holds such bytes of, so a fixture that proves a txid seeds its rows
//! with these bytes instead of a placeholder.

#![allow(dead_code)]

#[cfg(feature = "sqlite")]
use bsv_wallet_toolbox_rs::storage::StorageSqlx;

/// A parsing transaction of 100 bytes, one a `tag`: one input with an
/// empty unlocking script, one output.
pub fn raw(tag: u8) -> Vec<u8> {
    let mut raw = Vec::with_capacity(100);
    raw.extend_from_slice(&1u32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&[tag; 32]);
    raw.extend_from_slice(&0u32.to_le_bytes());
    raw.push(0);
    raw.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&1u64.to_le_bytes());
    raw.push(40);
    raw.extend_from_slice(&[0x51; 40]);
    raw.extend_from_slice(&0u32.to_le_bytes());
    raw
}

/// The txid of [`raw`]`(tag)`.
pub fn txid(tag: u8) -> String {
    let mut hash = bsv_rs::primitives::hash::sha256d(&raw(tag));
    hash.reverse();
    hex::encode(hash)
}

/// Write [`raw`]`(tag)` into every row the store holds of its txid (the
/// request's, the transaction rows', a proof row's), after a fixture
/// seeded them with a placeholder.
#[cfg(feature = "sqlite")]
pub async fn hold(storage: &StorageSqlx, tag: u8) {
    let (raw, txid) = (raw(tag), txid(tag));
    for table in ["proven_tx_reqs", "transactions", "proven_txs"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET raw_tx = ? WHERE txid = ?"
        )))
        .bind(&raw)
        .bind(&txid)
        .execute(storage.writer())
        .await
        .unwrap();
    }
}

/// [`hold`] for the tag whose txid `of` is; a txid of no tag is left as
/// seeded.
#[cfg(feature = "sqlite")]
pub async fn hold_txid(storage: &StorageSqlx, of: &str) {
    if let Some(tag) = (0..=u8::MAX).find(|tag| txid(*tag) == of) {
        hold(storage, tag).await;
    }
}
