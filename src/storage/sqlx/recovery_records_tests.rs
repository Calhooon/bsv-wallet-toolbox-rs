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
/// there and empty but for what its transactions spend, every row it held is
/// as it was but for the two the earlier migrations settle, and the next open
/// writes nothing.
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
        let mut now = rows_of(&mut c, table).await;
        if table == "monitor_events" {
            // That the coins two payments spend were looked for.
            let noted = now.len();
            now.retain(|row| !row.contains("sharedCoinsRecorded"));
            assert_eq!(noted, now.len() + 1);
        }
        assert_eq!(&now, rows, "{table}");
    }
    for table in RECOVERY_TABLES {
        let rows = match table {
            "writer_floor" => 1,
            "tx_inputs" => 5,
            // How its one received payment that waits for a proof arrived.
            "action_records" => 1,
            _ => 0,
        };
        assert_eq!(count(&mut c, table).await, rows, "{table}");
    }

    let version = data_version(&mut c).await;
    let storage = StorageSqlx::open(&path).await.unwrap();
    storage.make_available().await.unwrap();
    close(storage).await;
    assert_eq!(data_version(&mut c).await, version);
}

/// Each index over a column that is empty for nearly every row holds the rows
/// that have it, and is what finds them; the others are not looked for there.
#[tokio::test]
async fn an_index_on_a_column_mostly_empty_serves_the_rows_that_have_it() {
    let storage = StorageSqlx::in_memory().await.unwrap();
    storage.migrate("index", &"a".repeat(66)).await.unwrap();
    for (table, column, index) in [
        ("outputs", "spent_by", "idx_outputs_spent_by"),
        (
            "action_records",
            "ended_by_txid",
            "idx_action_records_ended_by",
        ),
        ("output_marks", "spender_txid", "idx_output_marks_spender"),
    ] {
        for (sought, used) in [("= ?", true), ("= lower(?)", true), ("IS NULL", false)] {
            let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(AssertSqlSafe(format!(
                "EXPLAIN QUERY PLAN SELECT * FROM {table} WHERE {column} {sought}"
            )))
            .fetch_all(storage.pool())
            .await
            .unwrap();
            let by_index = plan
                .iter()
                .any(|(.., d)| d.contains(&format!("SEARCH {table} USING INDEX {index} ")));
            assert_eq!(by_index, used, "{column} {sought}: {plan:?}");
        }
    }
}

/// The two stores of earlier releases the reads are tested on hold what this
/// version's migration makes: the same tables and indexes, word for word.
#[tokio::test]
async fn the_stores_of_earlier_releases_hold_the_schema_a_fresh_one_gets() {
    async fn schema(c: &mut SqliteConnection) -> Vec<(String, String, Option<String>)> {
        let tables = RECOVERY_TABLES.map(|table| format!("'{table}'")).join(", ");
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT type, name, sql FROM sqlite_master WHERE tbl_name IN ({tables}) \
             OR name = 'idx_outputs_spent_by' ORDER BY type, name"
        )))
        .fetch_all(c)
        .await
        .unwrap()
    }
    let storage = StorageSqlx::in_memory().await.unwrap();
    storage.migrate("fresh", &"a".repeat(66)).await.unwrap();
    let fresh = schema(&mut storage.writer().acquire().await.unwrap()).await;
    let stores: [(&str, &[u8]); 2] = [
        (
            "0.13.1",
            include_bytes!("../../../tests/stores/v0_13_1_on_010.bin"),
        ),
        (
            "0.14.0-beta.10",
            include_bytes!("../../../tests/stores/v0_14_0_beta_10_on_010.bin"),
        ),
    ];
    for (release, bytes) in stores {
        let dir = tempfile::tempdir().unwrap();
        let path = db_path(&dir);
        std::fs::write(&path, bytes).unwrap();
        // Read as it is: opened as a store it would be migrated.
        let mut c = plain(&path).connect().await.unwrap();
        assert_eq!(schema(&mut c).await, fresh, "{release}");
    }
}
