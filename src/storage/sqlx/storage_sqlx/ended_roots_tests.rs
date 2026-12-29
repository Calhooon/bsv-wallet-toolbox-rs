//! What another process does between the reading of what is owed and the
//! write: the two halves of the pass are called one after the other, and the
//! other process's write is committed in between.

use std::str::FromStr;

use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, SqliteConnection};

use super::Unreadable;
use crate::storage::sqlx::contested_change;
use crate::{StorageSqlx, WalletStorageWriter};

const PROVEN: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/data/older_version/ended_parent_proven.sql"
));

/// The store 0.13.10 left with C (row 3) built on the ended P (row 2), opened
/// once with no record left, and another process's connection to its file.
async fn owing(dir: &tempfile::TempDir) -> (StorageSqlx, SqliteConnection) {
    let path = dir.path().join("wallet.db").display().to_string();
    let options = SqliteConnectOptions::from_str(&format!("sqlite:{path}")).unwrap();
    let options = options.create_if_missing(true).foreign_keys(false);
    let mut other = options.connect().await.unwrap();
    sqlx::raw_sql(PROVEN).execute(&mut other).await.unwrap();
    let store = StorageSqlx::open(&path).await.unwrap();
    store.make_available().await.unwrap();
    let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
    let deleted = sqlx::query(delete).execute(&mut other).await.unwrap();
    assert_eq!(deleted.rows_affected(), 2);
    (store, other)
}

async fn records(store: &StorageSqlx) -> Vec<String> {
    let sql = "SELECT details FROM monitor_events WHERE event = 'inputHeldByAnother' ORDER BY 1";
    let read = sqlx::query_scalar(sql).fetch_all(store.pool());
    read.await.unwrap()
}

/// A pair another process settled after it was read is given no record.
#[tokio::test]
async fn a_pair_settled_before_the_write_is_given_no_record() {
    for (scene, settles) in [
        (
            "C is called mined",
            "UPDATE broadcast_seen SET status = 'mined' \
             WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 3)",
        ),
        (
            "P is called mined",
            "INSERT INTO broadcast_seen (txid, provider, status) \
             SELECT txid, 'another', 'mined' FROM transactions WHERE transaction_id = 2",
        ),
        (
            "C is completed",
            "UPDATE transactions SET status = 'completed' WHERE transaction_id = 3",
        ),
        (
            "C has ended",
            "UPDATE transactions SET status = 'failed' WHERE transaction_id = 3",
        ),
        (
            "P stands again",
            "UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2",
        ),
        (
            "P is asked for again",
            "UPDATE proven_tx_reqs SET status = 'unmined' \
             WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 2)",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (store, mut other) = owing(&dir).await;
        let mut left = Unreadable::default();
        let owed = store.owed(&mut left).await.unwrap();
        assert_eq!(owed.len(), 1, "{scene}");
        let settled = sqlx::query(settles).execute(&mut other).await.unwrap();
        assert!(settled.rows_affected() > 0, "{scene}");
        store.record_over(&mut left).await.unwrap();
        assert!(records(&store).await.is_empty(), "{scene}");
        assert!(left.told().is_none(), "{scene}");
        other.close().await.unwrap();
        store.close().await;
    }
}

/// What another process recorded after it was read is there once.
#[tokio::test]
async fn a_pair_recorded_before_the_write_is_recorded_once() {
    let dir = tempfile::tempdir().unwrap();
    let (store, mut other) = owing(&dir).await;
    let mut left = Unreadable::default();
    let owed = store.owed(&mut left).await.unwrap();
    assert_eq!(owed.len(), 1);
    let now = chrono::Utc::now();
    contested_change::record_on(&mut other, 3, 3, now)
        .await
        .unwrap();
    store.record_over(&mut left).await.unwrap();
    let whole = [
        r#"{"outputId":3,"transactionId":3}"#,
        r#"{"outputId":4,"transactionId":3}"#,
    ];
    assert_eq!(records(&store).await, whole);
    other.close().await.unwrap();
    store.close().await;
}
