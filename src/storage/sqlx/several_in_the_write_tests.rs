//! Whether the store holds one user or several is read in the write that acts
//! on it. Another connection on the file holds the write lock while the call
//! is under way, brings a second user, and commits: the call, which waited,
//! answers as a store of several users does.

use std::str::FromStr;
use std::time::Duration;

use chrono::Utc;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, SqliteConnection};

use super::StorageSqlx;
use crate::storage::entities::TableCertificateField;
use crate::storage::{AuthId, PurgeParams, WalletStorageWriter};
use crate::Error;

/// Long enough for a call to reach the lock it waits on, well under the
/// store's own wait.
const REACHED: Duration = Duration::from_millis(400);

const ROOT: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const CHILD: &str = "2222222222222222222222222222222222222222222222222222222222222222";

struct Joined {
    _dir: tempfile::TempDir,
    store: StorageSqlx,
    auth: AuthId,
    user: i64,
    other: SqliteConnection,
}

fn key(byte: &str) -> String {
    format!("02{}", byte.repeat(32))
}

/// A store of one user on a file, and another connection on that file.
async fn one_user() -> Joined {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wallet.db").to_string_lossy().to_string();
    let store = StorageSqlx::open(&path).await.unwrap();
    store.migrate("store", &key("11")).await.unwrap();
    store.make_available().await.unwrap();
    let user = store.find_or_insert_user(&key("aa")).await.unwrap().0;
    let other = SqliteConnectOptions::from_str(&format!("sqlite:{path}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    Joined {
        _dir: dir,
        store,
        auth: AuthId::with_user_id(key("aa"), user.user_id),
        user: user.user_id,
        other,
    }
}

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(conn)
        .await
        .unwrap();
}

/// The other connection takes the write lock and brings the second user, 99.
async fn join(other: &mut SqliteConnection) {
    let sql = format!(
        "BEGIN IMMEDIATE; INSERT INTO users (user_id, identity_key, active_storage) VALUES (99, '{}', '')",
        key("bb")
    );
    run(other, &sql).await;
}

fn transaction(user: i64, id: i64, txid: &str, status: &str) -> String {
    format!(
        "INSERT INTO transactions (transaction_id, user_id, txid, status, reference, is_outgoing, satoshis, description) \
         VALUES ({id}, {user}, '{txid}', '{status}', 'r-{id}', 1, 0, 'an action')"
    )
}

fn request(txid: &str, status: &str) -> String {
    format!(
        "INSERT INTO proven_tx_reqs (txid, raw_tx, status, updated_at) VALUES ('{txid}', x'00', '{status}', '2020-01-01T00:00:00Z')"
    )
}

async fn word(store: &StorageSqlx, txid: &str) -> Option<String> {
    sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_optional(store.pool())
        .await
        .unwrap()
}

/// The certificate is the second user's by the time the field is written.
#[tokio::test]
async fn a_certificate_field_is_refused_in_the_write_that_would_store_it() {
    let mut j = one_user().await;
    join(&mut j.other).await;
    run(
        &mut j.other,
        "INSERT INTO certificates (certificate_id, user_id, type, serial_number, certifier, subject, revocation_outpoint, signature) \
         VALUES (7, 99, 'type', 'serial', 'certifier', 'subject', '', '')",
    )
    .await;
    let field = TableCertificateField {
        certificate_field_id: 0,
        certificate_id: 7,
        user_id: j.user,
        field_name: "email".into(),
        field_value: "value".into(),
        master_key: String::new(),
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let (store, auth) = (j.store.clone(), j.auth.clone());
    let call = tokio::spawn(async move { store.insert_certificate_field(&auth, field).await });
    tokio::time::sleep(REACHED).await;
    run(&mut j.other, "COMMIT").await;
    let answer = call.await.unwrap();
    assert!(matches!(answer, Err(Error::AccessDenied(_))), "{answer:?}");
    let fields: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM certificate_fields")
        .fetch_one(j.store.pool())
        .await
        .unwrap();
    assert_eq!(fields, 0);
}

fn failed_ones() -> PurgeParams {
    PurgeParams {
        max_age_days: 1,
        purge_completed: false,
        purge_failed: true,
    }
}

const OLD_EVENT: &str = "INSERT INTO monitor_events (event, details, created_at) VALUES ('an-event', '', '2020-01-01T00:00:00Z')";

async fn events(store: &StorageSqlx) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM monitor_events WHERE event = 'an-event'")
        .fetch_one(store.pool())
        .await
        .unwrap()
}

/// The second user's ended request and the store's events stay.
#[tokio::test]
async fn a_purge_reads_whose_the_requests_are_in_the_write_that_deletes_them() {
    let mut j = one_user().await;
    run(&mut j.other, OLD_EVENT).await;
    join(&mut j.other).await;
    run(&mut j.other, &transaction(99, 50, CHILD, "failed")).await;
    run(&mut j.other, &request(CHILD, "invalid")).await;
    let (store, auth) = (j.store.clone(), j.auth.clone());
    let call =
        tokio::spawn(
            async move { WalletStorageWriter::purge_data(&store, &auth, failed_ones()).await },
        );
    tokio::time::sleep(REACHED).await;
    run(&mut j.other, "COMMIT").await;
    assert_eq!(call.await.unwrap().unwrap().count, 0);
    assert_eq!(word(&j.store, CHILD).await.as_deref(), Some("invalid"));
    assert_eq!(events(&j.store).await, 1);
}

/// In a store of one user, a purge whose second delete fails deletes nothing.
#[tokio::test]
async fn a_purges_two_deletes_are_one_transaction() {
    let mut j = one_user().await;
    run(&mut j.other, OLD_EVENT).await;
    run(&mut j.other, &request(CHILD, "invalid")).await;
    run(
        &mut j.other,
        "CREATE TRIGGER planted BEFORE DELETE ON monitor_events BEGIN SELECT RAISE(ABORT, 'planted'); END",
    )
    .await;
    let purge = || WalletStorageWriter::purge_data(&j.store, &j.auth, failed_ones());
    assert!(purge().await.is_err());
    assert_eq!(word(&j.store, CHILD).await.as_deref(), Some("invalid"));
    run(&mut j.other, "DROP TRIGGER planted").await;
    assert_eq!(purge().await.unwrap().count, 2);
    assert_eq!(word(&j.store, CHILD).await, None);
    assert_eq!(events(&j.store).await, 0);
}

/// What is built on an ended transaction is ended with it, its request kept
/// while the second user's transaction of the same txid needs it. The user
/// comes between the walk's write of the outputs and its write of the request.
#[tokio::test]
async fn a_retired_descendants_request_is_read_in_the_write_that_would_end_it() {
    let mut j = one_user().await;
    run(&mut j.other, &transaction(j.user, 1, ROOT, "failed")).await;
    run(&mut j.other, &transaction(j.user, 2, CHILD, "sending")).await;
    run(&mut j.other, &request(CHILD, "unsent")).await;
    let output = format!(
        "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, satoshis, provided_by, purpose, type, txid, spent_by) \
         VALUES ({}, 1, 0, 1, 0, 1000, 'storage', 'change', 'P2PKH', '{ROOT}', 2)",
        j.user
    );
    run(&mut j.other, &output).await;

    // The store's one writer goes to those who wait for it in turn: the
    // walk's first write, then `between`, then the walk's next.
    let held = j.store.writer_conn().await.unwrap();
    let store = j.store.clone();
    let walk = tokio::spawn(async move {
        store
            .retire_poisoned_descendants(None, ROOT, 1, Utc::now())
            .await
    });
    tokio::time::sleep(REACHED).await;
    let (store, mut other) = (j.store.clone(), j.other);
    let between = tokio::spawn(async move {
        let turn = store.writer_conn().await.unwrap();
        join(&mut other).await;
        run(&mut other, &transaction(99, 50, CHILD, "sending")).await;
        drop(turn);
        tokio::time::sleep(REACHED).await;
        run(&mut other, "COMMIT").await;
        other.close().await.unwrap();
    });
    tokio::time::sleep(REACHED).await;
    drop(held);
    between.await.unwrap();
    walk.await.unwrap().unwrap();

    assert_eq!(word(&j.store, CHILD).await.as_deref(), Some("unsent"));
    let rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT transaction_id, status FROM transactions WHERE txid = ? ORDER BY transaction_id",
    )
    .bind(CHILD)
    .fetch_all(j.store.pool())
    .await
    .unwrap();
    assert_eq!(rows, [(2, "failed".to_string()), (50, "sending".into())]);
}
