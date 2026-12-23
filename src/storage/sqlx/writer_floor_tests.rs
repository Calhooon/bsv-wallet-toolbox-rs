//! The writer floor: which connection is refused, on which table, and what
//! it is told. An older build is a connection with the settings every release opens its
//! store with, and no generation.

use sqlx::{AssertSqlSafe, ConnectOptions, SqliteConnection};

use super::recovery_records_tests::{count, db_path, plain, tables};
use super::writer_floor::{UPGRADE_TO_WRITE, WRITER_GENERATION};
use super::StorageSqlx;
use crate::storage::traits::{WalletStorageReader, WalletStorageWriter};
use crate::Error;

const KEY: &str = "02aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER_USER: &str = "03bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

/// An older build's connection.
async fn older_build(path: &str) -> SqliteConnection {
    plain(path)
        .pragma("foreign_keys", "ON")
        .pragma("journal_mode", "WAL")
        .pragma("busy_timeout", "5000")
        .pragma("synchronous", "NORMAL")
        .connect()
        .await
        .unwrap()
}

async fn close(storage: StorageSqlx) {
    storage.writer().close().await;
    storage.pool().close().await;
}

async fn new_store(path: &str) -> StorageSqlx {
    let storage = StorageSqlx::new_with_options(
        &format!("sqlite:{path}"),
        super::StorageSqlxOptions::default(),
    )
    .await
    .unwrap();
    storage.migrate("floor", KEY).await.unwrap();
    storage
}

fn assert_told_to_upgrade(refused: &sqlx::Error, what: &str) {
    assert!(
        refused.to_string().contains(UPGRADE_TO_WRITE),
        "{what}: {refused}"
    );
}

/// Every table of the store refuses an older build's insert, whatever
/// conflict clause it carries, and holds a trigger for each kind of write: a
/// table added later without them fails here.
#[tokio::test]
async fn every_table_refuses_an_older_build() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    close(new_store(&path).await).await;
    let mut old = older_build(&path).await;
    let tables = tables(&mut old).await;
    assert_eq!(tables.len(), 27);
    for table in &tables {
        for insert in ["INSERT", "INSERT OR IGNORE", "INSERT OR REPLACE"] {
            let refused = sqlx::query(AssertSqlSafe(format!(
                "{insert} INTO {table} DEFAULT VALUES"
            )))
            .execute(&mut old)
            .await
            .expect_err(table);
            assert_told_to_upgrade(&refused, table);
        }
        let triggers: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ?",
        )
        .bind(table)
        .fetch_one(&mut old)
        .await
        .unwrap();
        assert_eq!(triggers, 3, "{table}");
    }
    for write in [
        "UPDATE settings SET storage_name = 'x'",
        "DELETE FROM settings",
        "UPDATE writer_floor SET generation = 0",
        "DELETE FROM writer_floor",
    ] {
        let refused = sqlx::query(write).execute(&mut old).await.expect_err(write);
        assert_told_to_upgrade(&refused, write);
    }
    assert_eq!(count(&mut old, "settings").await, 1, "it still reads");
}

/// A process of an older build that had the store open when it was migrated
/// is refused at its next write.
#[tokio::test]
async fn an_older_build_with_the_store_open_is_refused_once_it_is_migrated() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    std::fs::write(&path, include_bytes!("../../../tests/stores/v0_13_10.bin")).unwrap();
    let mut old = older_build(&path).await;
    let write = "INSERT INTO monitor_events (event) VALUES ('older')";
    sqlx::query(write).execute(&mut old).await.unwrap();

    let storage = StorageSqlx::open(&path).await.unwrap();
    storage.make_available().await.unwrap();
    let refused = sqlx::query(write).execute(&mut old).await.unwrap_err();
    assert_told_to_upgrade(&refused, write);
    assert_eq!(count(&mut old, "monitor_events").await, 1);
    storage.find_or_insert_user(OTHER_USER).await.unwrap();
    close(storage).await;
}

/// A connection without this crate's settings is no older build: an
/// operator's tool writes as before.
#[tokio::test]
async fn a_plain_connection_writes_as_before() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    close(new_store(&path).await).await;
    let mut tool = plain(&path).connect().await.unwrap();
    sqlx::query("UPDATE settings SET storage_name = 'by hand'")
        .execute(&mut tool)
        .await
        .unwrap();
}

/// This build before a store a later one has shut to it: it opens and reads,
/// keeps the floor it finds, and its writes, `migrate` and `destroy` among
/// them, are refused with the word to upgrade.
#[tokio::test]
async fn this_build_reads_and_does_not_write_a_store_past_its_generation() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let storage = new_store(&path).await;
    let (user, _) = storage.find_or_insert_user(KEY).await.unwrap();
    close(storage).await;
    let mut later = plain(&path).connect().await.unwrap();
    sqlx::query("UPDATE writer_floor SET generation = ?")
        .bind(WRITER_GENERATION + 1)
        .execute(&mut later)
        .await
        .unwrap();

    let storage = StorageSqlx::open(&path).await.unwrap();
    let settings = storage.make_available().await.unwrap();
    assert_eq!(settings.storage_name, "floor");
    let (found, new) = storage.find_or_insert_user(KEY).await.unwrap();
    assert_eq!((found.user_id, new), (user.user_id, false));

    let refused = storage.find_or_insert_user(OTHER_USER).await.unwrap_err();
    assert!(refused.to_string().contains(UPGRADE_TO_WRITE), "{refused}");
    for refused in [
        storage.migrate("again", KEY).await.unwrap_err(),
        storage.destroy().await.unwrap_err(),
    ] {
        assert!(
            matches!(&refused, Error::InvalidOperation(words) if words == UPGRADE_TO_WRITE),
            "{refused:?}"
        );
    }
    assert_eq!(storage.get_settings().storage_name, "floor");
    close(storage).await;
}
