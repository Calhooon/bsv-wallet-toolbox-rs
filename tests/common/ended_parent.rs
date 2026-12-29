//! The stores the published 0.13.10 left with a payment built on an ended one
//! (`fixtures/data/older_version/README.md`, `ended_parent_*.sql`), each in a
//! file of its own, and what a test opens, reads and pays there: P reads
//! `failed`, C spends P's change, and G is a good coin beside them.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::{CreateActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, Wallet, WalletStorageProvider, WalletStorageWriter,
};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, SqliteConnection};

use super::standing::*;

pub const PROVEN: &str = include_str!("../fixtures/data/older_version/ended_parent_proven.sql");
pub const WAITING: &str = include_str!("../fixtures/data/older_version/ended_parent_waiting.sql");

/// A store in a file of its own.
pub struct File {
    pub path: String,
    _dir: tempfile::TempDir,
}

impl File {
    pub fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wallet.db").display().to_string();
        Self { path, _dir: dir }
    }

    /// As 0.13.10 left it: `dump`.
    pub async fn left_as(dump: &'static str) -> Self {
        let file = Self::new();
        let mut raw = file.raw().await;
        sqlx::raw_sql(dump).execute(&mut raw).await.unwrap();
        raw.close().await.unwrap();
        file
    }

    pub async fn raw(&self) -> SqliteConnection {
        let options = SqliteConnectOptions::from_str(&format!("sqlite:{}", self.path)).unwrap();
        let options = options.create_if_missing(true).foreign_keys(false);
        options.connect().await.unwrap()
    }

    /// The next process's opening.
    pub async fn opened(&self) -> StorageSqlx {
        let store = StorageSqlx::open(&self.path).await.unwrap();
        make_available_asking_nobody(&store).await;
        store
    }

    /// An opening while another process holds the file's write lock: it is
    /// answered only where it writes nothing.
    pub async fn opened_beside_a_writer(&self) -> StorageSqlx {
        let mut other = self.raw().await;
        let begin = sqlx::query("BEGIN IMMEDIATE").execute(&mut other).await;
        begin.unwrap();
        let store = self.opened().await;
        sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();
        other.close().await.unwrap();
        store
    }
}

pub async fn close(store: StorageSqlx) {
    store.writer().close().await;
    store.pool().close().await;
}

/// The opening, with services to ask: not one call is made of them.
pub async fn make_available_asking_nobody(store: &StorageSqlx) {
    let services = Arc::new(MockWalletServices::new());
    WalletStorageProvider::set_services(store, services.clone());
    store.make_available().await.unwrap();
    assert_eq!(services.total_calls(), 0, "{:?}", services.call_history());
}

/// Every row of every table, by its table.
pub async fn rows(store: &StorageSqlx) -> BTreeMap<String, Vec<String>> {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    let mut rows = BTreeMap::new();
    for table in tables {
        let columns: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info(?)")
            .bind(&table)
            .fetch_all(store.pool())
            .await
            .unwrap();
        let columns: Vec<String> = columns.iter().map(|c| format!("quote({c})")).collect();
        let sql = format!(
            "SELECT {} FROM {table} ORDER BY 1",
            columns.join(" || '|' || ")
        );
        let read = sqlx::query_scalar(sqlx::AssertSqlSafe(sql)).fetch_all(store.pool());
        rows.insert(table, read.await.unwrap());
    }
    rows
}

/// The coins recorded as a standing payment's though their maker ended.
pub async fn records(store: &StorageSqlx) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT details FROM monitor_events WHERE event = 'inputHeldByAnother' ORDER BY details",
    )
    .fetch_all(store.pool())
    .await
    .unwrap()
}

/// The txids of FUND, P, C and G, in the order they were stored.
pub async fn names(store: &StorageSqlx) -> [String; 4] {
    let txids: Vec<String> =
        sqlx::query_scalar("SELECT txid FROM transactions ORDER BY transaction_id")
            .fetch_all(store.pool())
            .await
            .unwrap();
    txids.try_into().unwrap()
}

pub fn at_once(satoshis: u64) -> CreateActionArgs {
    let mut args = payment_of(satoshis, false, true);
    args.labels = None;
    args.options.as_mut().unwrap().accept_delayed_broadcast = Some(false);
    args
}

/// An action of 1,000 at once, which is posted: the transactions it takes from.
pub async fn pays_from(store: &StorageSqlx) -> Vec<String> {
    let root = PrivateKey::from_hex(&"11".repeat(32)).unwrap();
    let w: W = Wallet::new(Some(root), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    MonitorStorage::set_max_acceptable_proof_height(store, u32::MAX)
        .await
        .unwrap();
    let paid = w.create_action(at_once(1_000), APP).await.unwrap();
    assert_eq!(w.services().call_count("post_beef"), 1);
    let txid = paid.txid.unwrap().to_string();
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let paid = Transaction::from_binary(&raw).unwrap();
    let from = paid.inputs().iter().map(|i| i.get_source_txid().unwrap());
    from.map(|txid| txid.to_string()).collect()
}
