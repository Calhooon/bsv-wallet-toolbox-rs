//! Test support for the witnesses of the rule of proof (BRC-237: a
//! transaction that serializes to exactly 64 bytes is never taken as proven
//! by a merkle path): transactions of a chosen length, a store holding one,
//! and what the store then holds of it.

#![allow(dead_code)]

use std::sync::Arc;

use bsv_rs::transaction::{MerklePath, MockChainTracker};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, WalletStorageProvider, WalletStorageWriter,
};

/// The height every witness's path proves at.
pub const HEIGHT: u32 = 850_000;

/// A transaction that parses, of exactly `len` bytes (60 to 312): one input
/// with an empty unlocking script and one output whose script fills the
/// rest (four bytes at 64).
pub fn tx_of_len(len: usize, salt: u8) -> Vec<u8> {
    assert!((60..=60 + 0xfc).contains(&len));
    let script = len - 60;
    let mut raw = Vec::with_capacity(len);
    raw.extend_from_slice(&1u32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&[salt; 32]);
    raw.extend_from_slice(&0u32.to_le_bytes());
    raw.push(0);
    raw.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
    raw.push(1);
    raw.extend_from_slice(&1u64.to_le_bytes());
    raw.push(script as u8);
    raw.extend(std::iter::repeat_n(0x51, script));
    raw.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(raw.len(), len);
    raw
}

/// A txid's text as the library's type.
pub fn tid(text: &str) -> bsv_rs::Txid {
    bsv_rs::Txid::from_hex(text).unwrap()
}

/// The txid of `raw`.
pub fn txid_of(raw: &[u8]) -> String {
    bsv_rs::transaction::Transaction::from_binary(raw)
        .unwrap()
        .id()
}

/// The one-transaction path of `txid` at [`HEIGHT`] and its root (the
/// txid).
pub fn path_of(txid: &str) -> (MerklePath, String) {
    let path = MerklePath::from_coinbase_txid(tid(txid), HEIGHT);
    let root = path.compute_root(Some(tid(txid))).unwrap().to_string();
    (path, root)
}

/// A store with one user (id 1), `services` installed, a tracker of its
/// own confirming every root and the proof gate open.
pub async fn store(services: Arc<MockWalletServices>) -> Arc<StorageSqlx> {
    let s = Arc::new(StorageSqlx::in_memory().await.unwrap());
    s.migrate("sixty-four", &"0".repeat(64)).await.unwrap();
    s.make_available().await.unwrap();
    s.find_or_insert_user(&"02".repeat(33)).await.unwrap();
    s.set_services(services);
    s.set_chain_tracker(Arc::new(MockChainTracker::always_valid(1_000_000)))
        .await;
    s.set_max_acceptable_proof_height(u32::MAX).await.unwrap();
    s
}

pub async fn exec(s: &StorageSqlx, sql: &str) -> i64 {
    sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
        .execute(s.writer())
        .await
        .unwrap()
        .last_insert_rowid()
}

/// User 1's transaction row of `raw` reading `status`; returns its id.
pub async fn transaction_row(s: &StorageSqlx, raw: &[u8], status: &str) -> i64 {
    let txid = txid_of(raw);
    exec(
        s,
        &format!(
            "INSERT INTO transactions (user_id,status,reference,is_outgoing,satoshis,version,lock_time,description,txid,raw_tx,created_at,updated_at) \
             VALUES (1,'{status}','ref-{txid}',1,-1000,1,0,'a witness','{txid}',X'{}',datetime('now'),datetime('now'))",
            hex::encode(raw)
        ),
    )
    .await
}

/// A request of `raw` reading `status`.
pub async fn request_row(s: &StorageSqlx, raw: &[u8], status: &str) -> i64 {
    let txid = txid_of(raw);
    exec(
        s,
        &format!(
            "INSERT INTO proven_tx_reqs (txid,status,attempts,history,notified,notify,raw_tx,created_at,updated_at) \
             VALUES ('{txid}','{status}',0,'{{}}',0,'{{}}',X'{}',datetime('now'),datetime('now'))",
            hex::encode(raw)
        ),
    )
    .await
}

/// A proof row of `raw` at [`HEIGHT`] with no root-check record; returns
/// its id.
pub async fn proof_row(s: &StorageSqlx, raw: &[u8]) -> i64 {
    let txid = txid_of(raw);
    let (path, root) = path_of(&txid);
    exec(
        s,
        &format!(
            "INSERT INTO proven_txs (txid,height,idx,block_hash,merkle_root,merkle_path,raw_tx,created_at,updated_at) \
             VALUES ('{txid}',{HEIGHT},0,'{h}','{root}',X'{p}',X'{r}',datetime('now'),datetime('now'))",
            h = "e".repeat(64),
            p = hex::encode(path.to_binary().unwrap()),
            r = hex::encode(raw)
        ),
    )
    .await
}

pub async fn count(s: &StorageSqlx, sql: &str, txid: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_string()))
        .bind(txid)
        .fetch_one(s.writer())
        .await
        .unwrap()
}

/// What `s` holds of `txid`: proof rows, root-check records, the
/// transaction's status, the request's status and its history.
pub async fn held(
    s: &StorageSqlx,
    txid: &str,
) -> (i64, i64, Option<String>, Option<String>, String) {
    let proofs = count(s, "SELECT COUNT(*) FROM proven_txs WHERE txid = ?", txid).await;
    let checks = count(
        s,
        "SELECT COUNT(*) FROM proof_root_checks WHERE txid = ?",
        txid,
    )
    .await;
    let tx: Option<String> = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_optional(s.writer())
        .await
        .unwrap();
    let req: Option<(String, String)> =
        sqlx::query_as("SELECT status, history FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(s.writer())
            .await
            .unwrap();
    let (req, history) = match req {
        Some((s, h)) => (Some(s), h),
        None => (None, String::new()),
    };
    (proofs, checks, tx, req, history)
}
