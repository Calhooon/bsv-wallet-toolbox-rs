//! The writer floor: a store above this build is read and not written, at
//! every door; one at or below it is written as any other.

use sqlx::ConnectOptions;

use super::recovery_records_tests::{db_path, plain};
use super::writer_floor::{UPGRADE_TO_WRITE, WRITER_GENERATION};
use super::StorageSqlx;
use crate::storage::traits::{WalletStorageReader, WalletStorageWriter};
use crate::Error;

const KEY: &str = "02aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER_USER: &str = "03bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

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

/// By a connection of no build: the floor is a stamp, no statement of a
/// connection that does not read it is refused.
async fn set_floor(path: &str, generation: i64) {
    let mut c = plain(path).connect().await.unwrap();
    sqlx::query("UPDATE writer_floor SET generation = ?")
        .bind(generation)
        .execute(&mut c)
        .await
        .unwrap();
}

async fn floor(path: &str) -> i64 {
    let mut c = plain(path).connect().await.unwrap();
    sqlx::query_scalar("SELECT generation FROM writer_floor WHERE id = 1")
        .fetch_one(&mut c)
        .await
        .unwrap()
}

fn assert_refused<T: std::fmt::Debug>(answer: crate::Result<T>, what: &str) {
    let refused = answer.expect_err(what);
    assert!(
        matches!(&refused, Error::InvalidOperation(words) if words == UPGRADE_TO_WRITE),
        "{what}: {refused:?}"
    );
}

/// Before a store above it this build opens and reads, keeps the floor it
/// finds, and answers every write, a transaction's and a single statement's,
/// `migrate` and `destroy` among them, with the word to upgrade.
#[tokio::test]
async fn a_store_above_this_build_is_read_and_not_written() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let storage = new_store(&path).await;
    let (user, _) = storage.find_or_insert_user(KEY).await.unwrap();
    storage
        .find_or_insert_sync_state_internal(user.user_id, KEY, "s")
        .await
        .unwrap();
    let txid = "ab".repeat(32);
    let mined = crate::services::broadcast_memory::BROADCAST_STATUS_MINED;
    storage
        .record_broadcast_status(&txid, "arc", mined)
        .await
        .unwrap();
    storage.set_broadcast_pref("lead", "arc").await.unwrap();
    close(storage).await;
    set_floor(&path, WRITER_GENERATION + 1).await;

    let storage = StorageSqlx::open(&path).await.unwrap();
    assert_refused(
        storage.log_monitor_event("e", None).await,
        "a write ahead of make_available",
    );
    let settings = storage.make_available().await.unwrap();
    assert_eq!(settings.storage_name, "floor");
    let (found, new) = storage.find_or_insert_user(KEY).await.unwrap();
    assert_eq!((found.user_id, new), (user.user_id, false));

    // The broadcast memory is read with no writer.
    let seen = storage.broadcast_status_of(&txid, "arc").await.unwrap();
    assert!(seen.is_some());
    let lead = storage.get_broadcast_pref("lead").await.unwrap();
    assert_eq!(lead.as_deref(), Some("arc"));
    let lead = storage.set_broadcast_pref("lead", "woc").await;
    assert_refused(lead, "the broadcast memory");

    // Another identity than the one that holds the store is no write: refused as itself.
    let another = storage.find_or_insert_user(OTHER_USER).await;
    assert!(matches!(another, Err(Error::SharedStore { .. })));
    assert_refused(storage.log_monitor_event("e", None).await, "one statement");
    assert_refused(storage.write_tx().await.map(drop), "a transaction");
    assert_refused(storage.migrate("again", KEY).await, "migrate");
    assert_refused(storage.destroy().await, "destroy");
    assert_eq!(storage.get_settings().storage_name, "floor");
    close(storage).await;
    assert_eq!(floor(&path).await, WRITER_GENERATION + 1);
}

/// A store whose floor was raised while this build had it open: the next
/// `migrate` or `make_available` reads it.
#[tokio::test]
async fn a_floor_raised_under_an_open_store_is_read_at_the_next_open_call() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let storage = new_store(&path).await;
    set_floor(&path, WRITER_GENERATION + 1).await;
    storage.make_available().await.unwrap();
    assert_refused(storage.find_or_insert_user(OTHER_USER).await, "a new user");
    close(storage).await;
}

/// A store whose floor is this build's or lower is written, and the
/// migration raises a lower one.
#[tokio::test]
async fn a_store_at_or_below_this_build_is_written_and_raised() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    close(new_store(&path).await).await;
    assert_eq!(floor(&path).await, WRITER_GENERATION);
    set_floor(&path, WRITER_GENERATION - 1).await;

    let storage = StorageSqlx::open(&path).await.unwrap();
    storage.make_available().await.unwrap();
    storage.find_or_insert_user(OTHER_USER).await.unwrap();
    assert_eq!(floor(&path).await, WRITER_GENERATION);
    storage.destroy().await.unwrap();
    close(storage).await;
}
