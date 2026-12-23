//! A store file written before the move to sqlx 0.9 opens after it, reads
//! back and takes writes.
//!
//! `stores/sqlx_0_8_6.bin` was written at 1d909fbf by this crate on sqlx
//! 0.8.6 (SQLite 3.46.0): the wallet of private key 7 internalized
//! `common::proven_beef_paying`, a payment of 4500 satoshis with its merkle
//! path, from private key 9. That same SQLite then rebuilt the file at the
//! 512-byte page, for its size alone, and set WAL again.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/insertion.rs"]
mod insertion;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::MerklePath;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet, WalletStorageWriter};

const STORE: &[u8] = include_bytes!("stores/sqlx_0_8_6.bin");

fn key(n: u8) -> PrivateKey {
    PrivateKey::from_hex(&format!("{n:064x}")).unwrap()
}

#[tokio::test]
async fn a_store_written_on_sqlx_0_8_opens_reads_back_and_takes_a_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wallet.db");
    std::fs::write(&path, STORE).unwrap();

    let root = key(7);
    let sender = key(9).public_key();
    let derived = common::derived_key(&root, &sender, "cHJlZml4", "c3VmZml4");
    let lock = LockingScript::from_binary(&common::p2pkh_bytes(&derived)).unwrap();
    let (beef, txid) = common::proven_beef_paying(lock.clone());

    let storage = StorageSqlx::open(path.to_str().unwrap()).await.unwrap();
    storage.make_available().await.unwrap();

    // The transaction, its output and its proof, as they were written.
    let (status, satoshis): (String, i64) =
        sqlx::query_as("SELECT status, satoshis FROM transactions WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
    assert_eq!((status.as_str(), satoshis), ("completed", 4500));
    let (satoshis, script): (i64, Vec<u8>) =
        sqlx::query_as("SELECT satoshis, locking_script FROM outputs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
    assert_eq!((satoshis, script), (4500, lock.to_binary()));
    let (path, height): (Vec<u8>, i64) =
        sqlx::query_as("SELECT merkle_path, height FROM proven_txs WHERE txid = ?")
            .bind(&txid)
            .fetch_one(storage.pool())
            .await
            .unwrap();
    let path = MerklePath::from_binary(&path).unwrap();
    assert_eq!(i64::from(path.block_height), height);
    assert!(path.contains(bsv_rs::Txid::from_hex(&txid).unwrap()));

    // Through the wallet: the coin is counted, then spent.
    let services = MockWalletServices::builder().build();
    let wallet = Wallet::new(Some(root), storage.clone(), services)
        .await
        .unwrap();
    assert_eq!(insertion::balance(&wallet).await, 4500);
    insertion::made(&wallet, &beef, None).await;
    let spent: Option<i64> = sqlx::query_scalar("SELECT spent_by FROM outputs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(storage.pool())
        .await
        .unwrap();
    assert!(spent.is_some());
    let integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(storage.pool())
        .await
        .unwrap();
    assert_eq!(integrity, "ok");
}
