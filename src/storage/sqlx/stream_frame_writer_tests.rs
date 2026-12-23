//! A status frame's lift goes to the one writer and waits there
//! (`mark_transaction_seen_on_network_by`): with the store's write lock held
//! by another connection the call answers the store's busy answer after the
//! writer's one wait, and it does so whatever the reader pool can do.

use std::time::{Duration, Instant};

use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{Connection, SqliteConnection};

use super::StorageSqlx;
use crate::storage::traits::{MonitorStorage, WalletStorageWriter};
use crate::Error;

const TXID: &str = "abababababababababababababababababababababababababababababababab";

/// The writer's wait these cells give the store, in milliseconds.
const WRITER_WAIT_MS: u64 = 600;

/// A store on a file, opened by `url`, holding one `sending` action of
/// `TXID` with its request `unsent`; the writer waits `WRITER_WAIT_MS`.
async fn store(url: &str) -> StorageSqlx {
    let s = StorageSqlx::new(url).await.unwrap();
    s.migrate("frames", &"02".repeat(33)).await.unwrap();
    s.make_available().await.unwrap();
    let (user, _) = s.find_or_insert_user(&"03".repeat(33)).await.unwrap();
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, created_at, updated_at) \
         VALUES (?, 'unsent', 0, '{}', 0, '{}', X'01000000', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
    )
    .bind(TXID)
    .execute(s.writer())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, version, lock_time, raw_tx, is_outgoing, created_at, updated_at) \
         VALUES (?, ?, 'sending', 'frame-test', 'frame test', 0, 1, 0, X'01000000', 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
    )
    .bind(user.user_id)
    .bind(TXID)
    .execute(s.writer())
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "PRAGMA busy_timeout = {WRITER_WAIT_MS}"
    )))
    .execute(s.writer())
    .await
    .unwrap();
    s
}

/// The frame's call on a held store: its answer and how long it took.
async fn frame(s: &StorageSqlx) -> (crate::Result<bool>, Duration) {
    let started = Instant::now();
    let answer = s
        .mark_transaction_seen_on_network_by(TXID, "ArcadeV2")
        .await;
    (answer, started.elapsed())
}

/// The words of the action and its request.
async fn words(s: &StorageSqlx) -> (String, String) {
    let row: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(TXID)
        .fetch_one(s.pool())
        .await
        .unwrap();
    let req: String = sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
        .bind(TXID)
        .fetch_one(s.pool())
        .await
        .unwrap();
    (row, req)
}

fn assert_busy_after_the_writers_wait(answer: &crate::Result<bool>, took: Duration, label: &str) {
    println!("{label}: the frame answered in {took:?} (the writer's wait {WRITER_WAIT_MS} ms)");
    assert!(
        matches!(answer, Err(Error::StoreBusy { .. })),
        "{label}: {answer:?}"
    );
    assert!(
        took >= Duration::from_millis(WRITER_WAIT_MS),
        "{label}: answered before the writer's wait: {took:?}"
    );
    assert!(
        took < Duration::from_millis(2 * WRITER_WAIT_MS),
        "{label}: more than one wait: {took:?}"
    );
}

/// The store's write lock held by another connection: the frame waits at
/// the writer and answers the store's busy answer after that one wait;
/// nothing is written, and the same frame lifts the row once the lock is
/// gone.
#[tokio::test]
async fn a_frame_on_a_held_store_waits_at_the_writer_and_answers_busy() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frames.db");
    let s = store(&format!("sqlite:{}", path.display())).await;
    let mut other = SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut other)
        .await
        .unwrap();
    let (answer, took) = frame(&s).await;
    sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();
    assert_busy_after_the_writers_wait(&answer, took, "writer held");
    assert_eq!(words(&s).await, ("sending".into(), "unsent".into()));
    assert!(frame(&s).await.0.unwrap(), "the lock gone, the frame lifts");
    assert_eq!(words(&s).await, ("unproven".into(), "unmined".into()));
}

/// No busy wait on any connection of the reader pool: its later
/// connections open with none, and every idle one is told so.
async fn no_reader_wait(s: &StorageSqlx) {
    let pool = s.pool();
    let options = pool.connect_options().as_ref().clone();
    pool.set_connect_options(options.busy_timeout(Duration::ZERO));
    let mut idle = Vec::new();
    while let Some(mut connection) = pool.try_acquire() {
        sqlx::query("PRAGMA busy_timeout = 0")
            .execute(&mut *connection)
            .await
            .unwrap();
        idle.push(connection);
    }
}

/// The reader pool unusable (a file whose locking keeps every reader out
/// under another connection's exclusive lock, and no busy wait on any
/// reader): the frame still goes to the writer's wait and does not answer
/// early.
#[tokio::test]
async fn a_frame_goes_to_the_writers_wait_with_the_reader_pool_unusable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("frames.db");
    let s = store(&format!("sqlite:{}?vfs=unix-dotfile", path.display())).await;
    no_reader_wait(&s).await;
    let mut other = SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&path)
            .vfs("unix-dotfile"),
    )
    .await
    .unwrap();
    sqlx::query("BEGIN EXCLUSIVE")
        .execute(&mut other)
        .await
        .unwrap();
    let read: Result<i64, _> = sqlx::query_scalar("SELECT COUNT(*) FROM transactions")
        .fetch_one(s.pool())
        .await;
    assert!(
        read.is_err(),
        "the fixture keeps every reader out: {read:?}"
    );
    let (answer, took) = frame(&s).await;
    sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();
    assert_busy_after_the_writers_wait(&answer, took, "reader pool unusable");
    assert!(frame(&s).await.0.unwrap(), "the lock gone, the frame lifts");
    assert_eq!(words(&s).await, ("unproven".into(), "unmined".into()));
}
