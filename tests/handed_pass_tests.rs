//! The broadcast memory's `accepted` rows a store holds before migration
//! 009 read `handed`: one pass a store, behind a done-marker in
//! `monitor_state`, run at open and never again.
//!
//! Rows written by earlier versions for the members of a batch hold
//! `accepted` for every member. A store seeded so (no marker, `accepted`
//! rows) is opened: the rows read `handed`, the marker is written, the
//! receive door does not read such a txid as taken, and the abort's guard
//! still refuses on a turned row. A row written `accepted` after the pass
//! stays so across later opens, and an open of a store that has run the
//! pass writes nothing (it opens under another process's held write lock).
//!
//! Every witness is a FILE-BACKED store in a temp dir. Two begin from a file
//! another version wrote:
//!
//! - `stores/v0_13_10.bin`, by the published 0.13.10 (which holds the index
//!   of `007_transactions_updated_at` and has run neither 006 nor 009): the wallet of
//!   private key 7 received 4500 satoshis from private key 9, and its
//!   broadcast memory recorded `accepted` for `aa..` and `bb..`; its SQLite
//!   then rebuilt the file at the 512-byte page, for size alone, and set WAL
//!   again.
//! - `stores/sqlx_0_8_6.bin`, by this line before 009
//!   (`store_of_sqlx_0_8_tests.rs`), with two `accepted` rows added here.

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/internalize_payment.rs"]
mod common;

use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{Beef, MockChainTracker};
use bsv_rs::wallet::{AbortActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::sqlx::STORE_BUSY_CEILING_MS;
use bsv_wallet_toolbox_rs::{Error, StorageSqlx, Wallet, WalletStorageWriter};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, SqliteConnection};

const STORAGE_KEY: &str = "02aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
/// The done-marker's key in `monitor_state`.
const MARKER: &str = "broadcast_memory_handed_pass";
const PROVIDER: &str = "ArcadeV2";
const PREFIX: &str = "aGFuZGVk";
const SUFFIX: &str = "cGFzcw==";
const QUICK: Duration = Duration::from_millis(STORE_BUSY_CEILING_MS / 10);

fn db_path(dir: &tempfile::TempDir) -> String {
    dir.path().join("wallet.db").to_string_lossy().to_string()
}

async fn raw(path: &str) -> SqliteConnection {
    SqliteConnectOptions::from_str(&format!("sqlite:{path}"))
        .unwrap()
        .pragma("busy_timeout", "0")
        .create_if_missing(true)
        .connect()
        .await
        .unwrap()
}

async fn close(storage: StorageSqlx) {
    storage.writer().close().await;
    storage.pool().close().await;
}

async fn open(path: &str) -> Result<StorageSqlx, Error> {
    let storage = StorageSqlx::open(path).await?;
    storage.make_available().await?;
    Ok(storage)
}

/// A store at this schema on `path`, then left as an earlier version
/// leaves it: no marker, and `accepted` under one provider for each of
/// `txids` (the members of a batch).
async fn earlier_store(path: &str, txids: &[&str]) {
    let storage = StorageSqlx::open(path).await.unwrap();
    storage.migrate("handed-pass", STORAGE_KEY).await.unwrap();
    close(storage).await;
    let mut c = raw(path).await;
    sqlx::query("DELETE FROM monitor_state WHERE key = ?")
        .bind(MARKER)
        .execute(&mut c)
        .await
        .unwrap();
    for txid in txids {
        record(&mut c, txid, "accepted").await;
    }
    c.close().await.unwrap();
}

async fn record(c: &mut SqliteConnection, txid: &str, word: &str) {
    sqlx::query("INSERT INTO broadcast_seen (txid, provider, status) VALUES (?, ?, ?)")
        .bind(txid)
        .bind(PROVIDER)
        .bind(word)
        .execute(&mut *c)
        .await
        .unwrap();
}

async fn words(path: &str, txid: &str) -> Vec<String> {
    let mut c = raw(path).await;
    let words = sqlx::query_scalar("SELECT status FROM broadcast_seen WHERE txid = ?")
        .bind(txid)
        .fetch_all(&mut c)
        .await
        .unwrap();
    c.close().await.unwrap();
    words
}

async fn marked(path: &str) -> bool {
    let mut c = raw(path).await;
    let marked = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM monitor_state WHERE key = ?)")
        .bind(MARKER)
        .fetch_one(&mut c)
        .await
        .unwrap();
    c.close().await.unwrap();
    marked
}

/// One open turns every old `accepted` row `handed` and writes the marker.
#[tokio::test]
async fn one_open_turns_the_old_rows_handed_and_writes_the_marker() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let (a, t) = ("aa".repeat(32), "bb".repeat(32));
    earlier_store(&path, &[&a, &t]).await;
    assert!(!marked(&path).await);
    close(open(&path).await.unwrap()).await;
    assert_eq!(words(&path, &a).await, vec!["handed"]);
    assert_eq!(words(&path, &t).await, vec!["handed"]);
    assert!(marked(&path).await, "the marker is written with the turn");
}

/// A row written `accepted` after the pass stays `accepted` across later
/// opens.
#[tokio::test]
async fn a_row_written_accepted_after_the_pass_stays_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    earlier_store(&path, &[&"aa".repeat(32)]).await;
    close(open(&path).await.unwrap()).await;
    let later = "cc".repeat(32);
    let mut c = raw(&path).await;
    record(&mut c, &later, "accepted").await;
    c.close().await.unwrap();
    for _ in 0..2 {
        close(open(&path).await.unwrap()).await;
        assert_eq!(words(&path, &later).await, vec!["accepted"]);
    }
}

/// Opened a second time, the store writes nothing: it opens under another
/// process's held write lock, at once, while the open that runs the pass
/// must write and answers the store's busy word under the same lock.
#[tokio::test]
async fn a_store_opened_twice_writes_nothing_the_second_time() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    earlier_store(&path, &[]).await;

    let mut other = raw(&path).await;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut other)
        .await
        .unwrap();
    let first_open = open(&path).await;
    assert!(
        matches!(first_open, Err(Error::StoreBusy { .. })),
        "the pass must write: {:?}",
        first_open.as_ref().map(|_| ())
    );
    sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();

    close(open(&path).await.unwrap()).await;
    assert!(marked(&path).await, "a store with no old row is marked too");

    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut other)
        .await
        .unwrap();
    let started = Instant::now();
    let again = open(&path).await;
    let waited = started.elapsed();
    let again = again.expect("a store that has run the pass opens under a held lock");
    assert!(waited < QUICK, "waited {waited:?}");
    close(again).await;
    sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();
    other.close().await.unwrap();
}

/// A later presentation of a txid whose old row the pass turned is not
/// read as taken: the receive door holds it (`sending`) when its own post
/// fails.
#[tokio::test]
async fn the_receive_door_does_not_read_a_turned_row_as_taken() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let root = PrivateKey::random();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, PREFIX, SUFFIX);
    let (beef, a, t) =
        bundle::bundle_paying(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    earlier_store(&path, &[&a, &t]).await;

    let store = open(&path).await.unwrap();
    let proof = Beef::from_binary(&beef).unwrap().bumps()[0].clone();
    let mut tracker = MockChainTracker::new(proof.block_height + 10);
    tracker.add_root(
        proof.block_height,
        proof.compute_root(None).unwrap().to_string(),
    );
    store.set_chain_tracker(Arc::new(tracker)).await;
    let services = MockWalletServices::builder()
        .post_beef_network_error("connection refused")
        .build();
    let wallet = Wallet::new(Some(root), store.clone(), services)
        .await
        .unwrap();
    let args = common::args(beef, common::payment(&sender, PREFIX, SUFFIX));
    let _ = wallet.internalize_action(args, Some("test.local")).await;
    let status: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(&t)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(status, "sending", "T is held, not read as taken");
    close(store).await;
}

/// The abort's guard still refuses on a row the pass turned: `handed`
/// reads as "may have left".
#[tokio::test]
async fn the_abort_still_refuses_on_a_turned_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let txid = "dd".repeat(32);
    earlier_store(&path, &[&txid]).await;

    let store = open(&path).await.unwrap();
    let identity = "a".repeat(66);
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    let now = chrono::Utc::now();
    sqlx::query(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
         description, txid, version, lock_time, created_at, updated_at) \
         VALUES (?, 'sending', 'abort-ref', 1, 1000, 'abort test', ?, 1, 0, ?, ?)",
    )
    .bind(user.user_id)
    .bind(&txid)
    .bind(now)
    .bind(now)
    .execute(store.writer())
    .await
    .unwrap();
    assert_eq!(words(&path, &txid).await, vec!["handed"]);
    let auth = bsv_wallet_toolbox_rs::storage::AuthId::with_user_id(&identity, user.user_id);
    let refused = store
        .abort_action(
            &auth,
            AbortActionArgs {
                reference: "abort-ref".to_string(),
            },
        )
        .await
        .expect_err("the abort is refused");
    assert!(refused.to_string().contains("'handed'"), "{refused}");
    close(store).await;
}

/// 007's index as a store of either line records it.
const INDEX_007: &str = "CREATE INDEX idx_transactions_updated_at ON transactions(updated_at)";

/// The txid of the payment both stored files hold.
const HELD: &str = "f107553c73a95ee909949408cc0f975309262a792c8eb8929d99c19df49a64f3";

/// The statement of 007's index as the store records it, if it holds it.
async fn index_007(path: &str) -> Option<String> {
    let mut c = raw(path).await;
    let held = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master \
         WHERE type = 'index' AND name = 'idx_transactions_updated_at'",
    )
    .fetch_optional(&mut c)
    .await
    .unwrap();
    c.close().await.unwrap();
    held
}

/// A store with `accepted` rows for `aa..` and `bb..` and no marker opens
/// with `make_available` alone: the rows read `handed`, the payment it held
/// is there, 007's index is held as either line makes it, `migrate` then
/// answers 009 and changes nothing, and a later
/// open writes nothing (it opens under another process's held write lock).
async fn opens_with_no_manual_step(path: &str) {
    let txids = ["aa".repeat(32), "bb".repeat(32)];
    assert!(!marked(path).await);
    for txid in &txids {
        assert_eq!(words(path, txid).await, vec!["accepted"]);
    }
    let store = open(path).await.unwrap();
    assert!(marked(path).await);
    for txid in &txids {
        assert_eq!(words(path, txid).await, vec!["handed"]);
    }
    let satoshis: i64 = sqlx::query_scalar("SELECT satoshis FROM outputs WHERE txid = ?")
        .bind(HELD)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(satoshis, 4500);
    let version = store.migrate("handed-pass", STORAGE_KEY).await.unwrap();
    assert_eq!(version, "009_broadcast_memory_handed");
    let integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(integrity, "ok");
    close(store).await;
    assert_eq!(index_007(path).await.as_deref(), Some(INDEX_007));

    let mut other = raw(path).await;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut other)
        .await
        .unwrap();
    let again = open(path).await.expect("the second open writes nothing");
    close(again).await;
    sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();
    other.close().await.unwrap();
}

/// A store 0.13.10 has opened: 007's index is there, 006 and 009 are not.
#[tokio::test]
async fn a_store_of_0_13_10_opens_with_no_manual_step() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    std::fs::write(&path, include_bytes!("stores/v0_13_10.bin")).unwrap();
    assert_eq!(index_007(&path).await.as_deref(), Some(INDEX_007));
    opens_with_no_manual_step(&path).await;
}

/// A store this line made before 009: 006 has run, 007's index is absent.
#[tokio::test]
async fn a_store_of_this_line_before_009_opens_with_no_manual_step() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    std::fs::write(&path, include_bytes!("stores/sqlx_0_8_6.bin")).unwrap();
    assert_eq!(index_007(&path).await, None);
    let mut c = raw(&path).await;
    for txid in ["aa".repeat(32), "bb".repeat(32)] {
        record(&mut c, &txid, "accepted").await;
    }
    c.close().await.unwrap();
    opens_with_no_manual_step(&path).await;
}

/// A store this line makes holds 007's index; one it made before the list
/// held 007 (the index dropped, all else current) gets it at the next open
/// with `make_available` alone, and the open after that writes nothing.
#[tokio::test]
async fn a_store_this_line_made_holds_007_and_an_earlier_one_gets_it_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    let storage = StorageSqlx::open(&path).await.unwrap();
    storage.migrate("handed-pass", STORAGE_KEY).await.unwrap();
    close(storage).await;
    assert_eq!(index_007(&path).await.as_deref(), Some(INDEX_007));

    let mut other = raw(&path).await;
    sqlx::query("DROP INDEX idx_transactions_updated_at")
        .execute(&mut other)
        .await
        .unwrap();
    assert_eq!(index_007(&path).await, None);
    close(open(&path).await.unwrap()).await;
    assert_eq!(index_007(&path).await.as_deref(), Some(INDEX_007));

    let before = data_version(&mut other).await;
    close(open(&path).await.unwrap()).await;
    assert_eq!(data_version(&mut other).await, before);
    other.close().await.unwrap();
}

/// The received payment's row and its memory row.
async fn held_words(path: &str) -> (String, String) {
    let mut c = raw(path).await;
    let words = sqlx::query_as(
        "SELECT t.status, b.status FROM transactions t JOIN broadcast_seen b ON b.txid = t.txid \
         WHERE t.txid = ?",
    )
    .bind(HELD)
    .fetch_one(&mut c)
    .await
    .unwrap();
    c.close().await.unwrap();
    words
}

/// Moves when another connection commits a write to the store.
async fn data_version(c: &mut SqliteConnection) -> i64 {
    sqlx::query_scalar("PRAGMA data_version")
        .fetch_one(c)
        .await
        .unwrap()
}

/// A received `unproven` row beside an old `accepted` row settles in ONE
/// open whatever its request's word, and every later open writes nothing:
/// `data_version`, read on a connection of its own, does not move, and the
/// open succeeds at once under another process's held write lock.
#[tokio::test]
async fn one_open_settles_a_received_row_beside_an_old_accepted_row() {
    // (the request's word, the row after the first open)
    for (word, want) in [
        ("unsent", "sending"),
        ("sending", "sending"),
        ("unmined", "unproven"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = db_path(&dir);
        std::fs::write(&path, include_bytes!("stores/v0_13_10.bin")).unwrap();
        let mut other = raw(&path).await;
        sqlx::query("UPDATE proven_tx_reqs SET status = ? WHERE txid = ?")
            .bind(word)
            .bind(HELD)
            .execute(&mut other)
            .await
            .unwrap();
        record(&mut other, HELD, "accepted").await;

        close(open(&path).await.unwrap()).await;
        let settled = (want.to_string(), "handed".to_string());
        assert_eq!(held_words(&path).await, settled, "{word}: the first open");

        let before = data_version(&mut other).await;
        close(open(&path).await.unwrap()).await;
        assert_eq!(held_words(&path).await, settled, "{word}: the second open");
        assert_eq!(
            data_version(&mut other).await,
            before,
            "{word}: the second open writes nothing"
        );

        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut other)
            .await
            .unwrap();
        let started = Instant::now();
        let locked = open(&path).await;
        let waited = started.elapsed();
        close(locked.expect("a later open needs no write lock")).await;
        assert!(waited < QUICK, "{word}: waited {waited:?}");
        sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();
        other.close().await.unwrap();
    }
}

/// The store 0.13.10 wrote, unmodified: its received row, whose request is
/// `unmined`, stays `unproven` across opens.
#[tokio::test]
async fn the_unmodified_store_keeps_its_received_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = db_path(&dir);
    std::fs::write(&path, include_bytes!("stores/v0_13_10.bin")).unwrap();
    for _ in 0..2 {
        close(open(&path).await.unwrap()).await;
        let mut c = raw(&path).await;
        let row: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
            .bind(HELD)
            .fetch_one(&mut c)
            .await
            .unwrap();
        c.close().await.unwrap();
        assert_eq!(row, "unproven");
    }
}
