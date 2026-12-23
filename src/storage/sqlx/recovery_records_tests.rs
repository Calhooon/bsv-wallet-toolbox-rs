//! Migration 010 on a store 0.13.10 wrote.

use std::str::FromStr;

use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};

use super::recovery_records::RECOVERY_TABLES;
use super::StorageSqlx;
use crate::storage::traits::WalletStorageWriter;

pub(super) fn db_path(dir: &tempfile::TempDir) -> String {
    dir.path().join("wallet.db").to_string_lossy().to_string()
}

pub(super) fn plain(path: &str) -> SqliteConnectOptions {
    SqliteConnectOptions::from_str(&format!("sqlite:{path}")).unwrap()
}

pub(super) async fn tables(c: &mut SqliteConnection) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' \
         ORDER BY name",
    )
    .fetch_all(c)
    .await
    .unwrap()
}

pub(super) async fn count(c: &mut SqliteConnection, table: &str) -> i64 {
    sqlx::query_scalar(AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
        .fetch_one(c)
        .await
        .unwrap()
}

/// Every row of `table`, as text.
async fn rows_of(c: &mut SqliteConnection, table: &str) -> Vec<String> {
    let columns: Vec<String> =
        sqlx::query_scalar("SELECT 'quote(\"' || name || '\")' FROM pragma_table_info(?)")
            .bind(table)
            .fetch_all(&mut *c)
            .await
            .unwrap();
    sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT {} FROM {table} ORDER BY rowid",
        columns.join(" || ',' || ")
    )))
    .fetch_all(c)
    .await
    .unwrap()
}

/// Moves when another connection commits a write to the store.
async fn data_version(c: &mut SqliteConnection) -> i64 {
    sqlx::query_scalar("PRAGMA data_version")
        .fetch_one(c)
        .await
        .unwrap()
}

async fn close(storage: StorageSqlx) {
    storage.writer().close().await;
    storage.pool().close().await;
}

/// A store 0.13.10 wrote, opened with `make_available` alone: the tables are
/// there and empty, every row it held is as it was but for the two the
/// earlier migrations settle, and the next open writes nothing.
#[tokio::test]
async fn a_store_of_0_13_10_gets_the_tables_and_keeps_its_rows() {
    const SETTLED_BEFORE_010: [&str; 2] = ["broadcast_seen", "monitor_state"];
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    std::fs::write(&path, include_bytes!("../../../tests/stores/v0_13_10.bin")).unwrap();
    let mut c = plain(&path).connect().await.unwrap();
    let mut before = Vec::new();
    for table in tables(&mut c).await {
        if !SETTLED_BEFORE_010.contains(&table.as_str()) {
            let rows = rows_of(&mut c, &table).await;
            before.push((table, rows));
        }
    }

    let storage = StorageSqlx::open(&path).await.unwrap();
    storage.make_available().await.unwrap();
    close(storage).await;
    for (table, rows) in &before {
        assert_eq!(&rows_of(&mut c, table).await, rows, "{table}");
    }
    for table in RECOVERY_TABLES {
        let floor = i64::from(table == "writer_floor");
        assert_eq!(count(&mut c, table).await, floor, "{table}");
    }

    let version = data_version(&mut c).await;
    let storage = StorageSqlx::open(&path).await.unwrap();
    storage.make_available().await.unwrap();
    close(storage).await;
    assert_eq!(data_version(&mut c).await, version);
}

/// The coins an action spends are found by the index 010 adds, and the
/// unspent ones are not looked for there.
#[tokio::test]
async fn the_index_on_spent_by_serves_the_spent_coins_alone() {
    let storage = StorageSqlx::in_memory().await.unwrap();
    storage.migrate("index", &"a".repeat(66)).await.unwrap();
    for (sought, used) in [("spent_by = ?", true), ("spent_by IS NULL", false)] {
        let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(AssertSqlSafe(format!(
            "EXPLAIN QUERY PLAN SELECT satoshis FROM outputs WHERE {sought}"
        )))
        .fetch_all(storage.pool())
        .await
        .unwrap();
        let by_index = plan
            .iter()
            .any(|(.., d)| d.contains("idx_outputs_spent_by"));
        assert_eq!(by_index, used, "{sought}: {plan:?}");
    }
}
