//! A STORE AN OLDER VERSION LEFT WITH A PAYMENT BUILT ON AN ENDED ONE, from
//! this version's first call: P reads `failed`, C, which a broadcaster took,
//! spends P's change, and G is a good coin beside them. The stores are those
//! the published 0.13.10 wrote (`fixtures/data/older_version/README.md`,
//! `ended_parent_*.sql`). The opening alone withholds C's change; no monitor
//! pass is run here.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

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
use standing::*;

const PROVEN: &str = include_str!("fixtures/data/older_version/ended_parent_proven.sql");
const WAITING: &str = include_str!("fixtures/data/older_version/ended_parent_waiting.sql");

/// A store in a file of its own.
struct File {
    path: String,
    _dir: tempfile::TempDir,
}

impl File {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wallet.db").display().to_string();
        Self { path, _dir: dir }
    }

    /// As 0.13.10 left it: `dump`.
    async fn left_as(dump: &'static str) -> Self {
        let file = Self::new();
        let mut raw = file.raw().await;
        sqlx::raw_sql(dump).execute(&mut raw).await.unwrap();
        raw.close().await.unwrap();
        file
    }

    async fn raw(&self) -> SqliteConnection {
        let options = SqliteConnectOptions::from_str(&format!("sqlite:{}", self.path)).unwrap();
        let options = options.create_if_missing(true).foreign_keys(false);
        options.connect().await.unwrap()
    }

    /// The next process's opening.
    async fn opened(&self) -> StorageSqlx {
        let store = StorageSqlx::open(&self.path).await.unwrap();
        make_available_asking_nobody(&store).await;
        store
    }

    /// An opening while another process holds the file's write lock: it is
    /// answered only where it writes nothing.
    async fn opened_beside_a_writer(&self) -> StorageSqlx {
        let mut other = self.raw().await;
        let begin = sqlx::query("BEGIN IMMEDIATE").execute(&mut other).await;
        begin.unwrap();
        let store = self.opened().await;
        sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();
        other.close().await.unwrap();
        store
    }
}

async fn close(store: StorageSqlx) {
    store.writer().close().await;
    store.pool().close().await;
}

/// The opening, with services to ask: not one call is made of them.
async fn make_available_asking_nobody(store: &StorageSqlx) {
    let services = Arc::new(MockWalletServices::new());
    WalletStorageProvider::set_services(store, services.clone());
    store.make_available().await.unwrap();
    assert_eq!(services.total_calls(), 0, "{:?}", services.call_history());
}

/// Every row of every table, by its table.
async fn rows(store: &StorageSqlx) -> BTreeMap<String, Vec<String>> {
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
async fn records(store: &StorageSqlx) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT details FROM monitor_events WHERE event = 'inputHeldByAnother' ORDER BY details",
    )
    .fetch_all(store.pool())
    .await
    .unwrap()
}

/// The txids of FUND, P, C and G, in the order they were stored.
async fn names(store: &StorageSqlx) -> [String; 4] {
    let txids: Vec<String> =
        sqlx::query_scalar("SELECT txid FROM transactions ORDER BY transaction_id")
            .fetch_all(store.pool())
            .await
            .unwrap();
    txids.try_into().unwrap()
}

fn at_once(satoshis: u64) -> CreateActionArgs {
    let mut args = payment_of(satoshis, false, true);
    args.labels = None;
    args.options.as_mut().unwrap().accept_delayed_broadcast = Some(false);
    args
}

/// An action of 1,000 at once, which is posted: the transactions it takes from.
async fn pays_from(store: &StorageSqlx) -> Vec<String> {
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

/// After the opening alone an action at once takes the good coin that covers
/// it.
#[tokio::test]
async fn an_action_at_once_after_the_opening_takes_the_good_coin() {
    for dump in [PROVEN, WAITING] {
        let file = File::left_as(dump).await;
        let store = file.opened().await;
        let [_, p, c, g] = names(&store).await;
        assert_eq!(word(&store, &p).await, "failed");
        assert_eq!(word(&store, &c).await, "unproven");
        assert_eq!(pays_from(&store).await, [g]);
        close(store).await;
    }
}

/// The opening writes the two records and nothing else; the review that comes
/// after it adds none. The next opening writes nothing at all.
#[tokio::test]
async fn the_opening_writes_the_records_alone_and_once() {
    for dump in [PROVEN, WAITING] {
        // As an opening by a version that wrote no such record left it.
        let file = File::left_as(dump).await;
        let store = file.opened().await;
        let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
        let deleted = sqlx::query(delete).execute(store.writer()).await.unwrap();
        println!("records of the first opening: {}", deleted.rows_affected());
        let before = rows(&store).await;
        close(store).await;

        let store = file.opened().await;
        let mut after = rows(&store).await;
        let written = records(&store).await;
        println!("written: {written:?}");
        assert_eq!(written.len(), 2, "one for each coin of P that C spends");
        for table in ["transactions", "proven_tx_reqs", "outputs"] {
            println!("{table}: {} rows, the same", before[table].len());
        }
        after.insert("monitor_events".into(), before["monitor_events"].clone());
        assert_eq!(after, before);

        let opened = rows(&store).await;
        MonitorStorage::review_status(&store).await.unwrap();
        assert_eq!(records(&store).await, written);
        close(store).await;
        let store = file.opened_beside_a_writer().await;
        assert_eq!(rows(&store).await, opened);
        close(store).await;
    }
}

/// Where a broadcaster calls C mined, the chain disagrees with P's end: the
/// opening leaves C's change as the status review does.
#[tokio::test]
async fn a_payment_called_mined_is_given_no_record() {
    let file = File::left_as(PROVEN).await;
    let mut raw = file.raw().await;
    let mined = "UPDATE broadcast_seen SET status = 'mined' \
                 WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 3)";
    let mined = sqlx::query(mined).execute(&mut raw).await.unwrap();
    assert!(mined.rows_affected() > 0);
    raw.close().await.unwrap();
    let store = file.opened().await;
    assert!(records(&store).await.is_empty());
    MonitorStorage::review_status(&store).await.unwrap();
    assert!(records(&store).await.is_empty());
    close(store).await;
}

/// A store opened read-only is left as it is, and opens.
#[tokio::test]
async fn a_store_opened_read_only_is_given_no_record() {
    let file = File::left_as(PROVEN).await;
    let store = file.opened().await;
    let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
    sqlx::query(delete).execute(store.writer()).await.unwrap();
    let before = rows(&store).await;
    close(store).await;
    let url = format!("sqlite:{}?mode=ro", file.path);
    let store = StorageSqlx::new(&url).await.unwrap();
    make_available_asking_nobody(&store).await;
    assert_eq!(rows(&store).await, before);
    close(store).await;
}

/// The same three payments made by this version: the records were written
/// when C came to stand, and an opening writes nothing.
#[tokio::test]
async fn a_store_of_this_version_is_given_nothing() {
    let file = File::new();
    let root = PrivateKey::from_hex(&"11".repeat(32)).unwrap();
    let store = StorageSqlx::open(&file.path).await.unwrap();
    store.migrate("standing", &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    let w: W = Wallet::new(Some(root.clone()), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    let gate = MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX);
    gate.await.unwrap();
    let fund = fund(&root, &w, SUFFIXES[0]).await;
    mined(&store, &fund).await;
    let p = pay(&w, 1_000).await;
    seen(&store, &p).await;
    let c = pay(&w, 1_100).await;
    // Both are given up; then the network turns out to hold C.
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    abort(&w, &p).await;
    seen(&store, &c).await;
    let g = standing::fund(&root, &w, SUFFIXES[1]).await;
    mined_at(&store, &g, HEIGHT + 1).await;
    assert_eq!(word(&store, &p).await, "failed");
    assert_eq!(word(&store, &c).await, "unproven");
    assert!(!records(&store).await.is_empty());
    let before = rows(&store).await;
    drop(w);
    close(store).await;

    let store = file.opened_beside_a_writer().await;
    assert_eq!(rows(&store).await, before);
    // P's own coin is free again and good too.
    for from in pays_from(&store).await {
        assert!([&fund, &g].contains(&&from), "{from}");
    }
    close(store).await;
}
