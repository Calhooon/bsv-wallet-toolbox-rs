//! The abort's decision asked without the abort (#1094). That it is the
//! abort's own answer in every scene of the abort's suite is held by
//! `abort_verdict_check.rs`, at each abort of each test; here, that the check
//! runs, that asking writes nothing, and that a store that cannot be read is
//! an error.

use super::verdict_check::agree;
use super::*;
use crate::storage::WalletStorageWriter;
use sqlx::{Column, Row, ValueRef};

const POSTED: &str = r#"{"notes": [{"what": "submissionStarted"}], "posts": {"dirty": false,
    "words": {"arcTaal": {"answer": "465", "keepsNothing": true}}}}"#;
const HELD: &str = r#"{"posts": {"dirty": false,
    "words": {"arcTaal": {"answer": "503", "keepsNothing": false}}}}"#;

/// An action: its reference, its status, its request's status and history,
/// whether an output of it is spent, and what its abort answers.
pub(in crate::storage::sqlx) type Action = (
    &'static str,
    &'static str,
    Option<(&'static str, &'static str)>,
    bool,
    &'static str,
);

pub(in crate::storage::sqlx) const ACTIONS: [Action; 9] = [
    ("unsigned", "unsigned", None, false, "pending"),
    ("nosend", "nosend", Some(("nosend", "{}")), false, "pending"),
    ("queued", "sending", Some(("unsent", "{}")), false, "sent"),
    (
        "refused",
        "sending",
        Some(("unsent", POSTED)),
        false,
        "sent",
    ),
    (
        "held",
        "sending",
        Some(("unsent", HELD)),
        false,
        "answered '503'",
    ),
    (
        "taken",
        "unproven",
        Some(("unmined", "{}")),
        false,
        "records an acceptance",
    ),
    (
        "spent",
        "nosend",
        None,
        true,
        "outputs that have been spent",
    ),
    (
        "ended",
        "failed",
        None,
        false,
        "status 'failed' cannot be aborted",
    ),
    ("no word", "gone", None, false, "unknown transaction status"),
];

pub(in crate::storage::sqlx) struct Scene {
    _dir: tempfile::TempDir,
    pub path: String,
    pub store: StorageSqlx,
    pub user_id: i64,
}

/// A store in a file that holds each of [`ACTIONS`].
pub(in crate::storage::sqlx) async fn scene() -> Scene {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wallet.db").to_str().unwrap().to_string();
    let store = StorageSqlx::open(&path).await.unwrap();
    store.migrate("verdict", &"0".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    let (user, _) = store.find_or_insert_user(&"a".repeat(66)).await.unwrap();
    let user_id = user.user_id;
    let writer = store.writer();
    for (at, (reference, status, request, spent, _)) in ACTIONS.iter().enumerate() {
        let signed = *status != "unsigned";
        let txid = signed.then(|| format!("{at:02x}").repeat(32));
        let id = sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
             version, lock_time, description, txid, created_at, updated_at) \
             VALUES (?, ?, ?, 1, 1000, 1, 0, 'a payment', ?, ?, ?)",
        )
        .bind(user_id)
        .bind(status)
        .bind(reference)
        .bind(&txid)
        .bind(Utc::now())
        .bind(Utc::now())
        .execute(writer)
        .await
        .unwrap()
        .last_insert_rowid();
        if let Some((word, history)) = request {
            sqlx::query(
                "INSERT INTO proven_tx_reqs (status, attempts, history, notify, notified, txid, \
                 raw_tx, created_at, updated_at) VALUES (?, 0, ?, '{}', 0, ?, x'00', ?, ?)",
            )
            .bind(word)
            .bind(history)
            .bind(&txid)
            .bind(Utc::now())
            .bind(Utc::now())
            .execute(writer)
            .await
            .unwrap();
        }
        sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, vout, satoshis, locking_script, txid, \
             type, spendable, change, provided_by, purpose, output_description, spent_by, \
             created_at, updated_at) VALUES (?, ?, 0, 1000, x'76a914', ?, 'P2PKH', ?, 0, 'you', \
             'test', 'a coin', ?, ?, ?)",
        )
        .bind(user_id)
        .bind(id)
        .bind(&txid)
        .bind(!spent)
        .bind(spent.then_some(id))
        .bind(Utc::now())
        .bind(Utc::now())
        .execute(writer)
        .await
        .unwrap();
    }
    Scene {
        _dir: dir,
        path,
        store,
        user_id,
    }
}

/// Every row of every table, value for value.
pub(in crate::storage::sqlx) async fn rows(store: &StorageSqlx) -> Vec<String> {
    let tables: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .fetch_all(store.pool())
            .await
            .unwrap();
    let mut kept = Vec::new();
    for table in tables {
        let sql = format!("SELECT * FROM \"{table}\"");
        let read = sqlx::query(sqlx::AssertSqlSafe(sql));
        for row in read.fetch_all(store.pool()).await.unwrap() {
            let mut line = table.clone();
            for column in row.columns() {
                let raw = row.try_get_raw(column.ordinal()).unwrap();
                let value = (!raw.is_null()).then(|| {
                    let bytes = <Vec<u8> as sqlx::Decode<sqlx::Sqlite>>::decode(raw).unwrap();
                    hex::encode(bytes)
                });
                line.push_str(&format!("|{}={value:?}", column.name()));
            }
            kept.push(line);
        }
    }
    kept.sort();
    kept
}

/// What `verdict` says, in a word or the refusal's text.
fn said(verdict: &AbortVerdict) -> String {
    match verdict {
        AbortVerdict::Open(AbortKind::Pending, _) => "pending".to_string(),
        AbortVerdict::Open(AbortKind::Broadcast, _) => "sent".to_string(),
        AbortVerdict::Open(AbortKind::Taken, _) => "taken".to_string(),
        AbortVerdict::Refused(refusal, _) => refusal.to_string(),
    }
}

/// Asked of each action: the kind of abort or the refusal, then the abort,
/// which answers the same. And of what the store does not hold.
#[tokio::test]
async fn the_verdict_asked_without_the_abort_is_the_aborts_own_answer() {
    let Scene { store, user_id, .. } = &scene().await;
    for (reference, _, _, _, answers) in ACTIONS {
        let asked = abort_verdict(store, *user_id, reference).await;
        let told = said(asked.as_ref().unwrap());
        assert!(told.contains(answers), "{reference}: {told}");
        let args = AbortActionArgs {
            reference: reference.to_string(),
        };
        let answer = abort_action_internal(store, *user_id, args).await;
        assert!(agree(&asked, &answer), "{reference}: {asked:?}, {answer:?}");
    }
    let nothing = abort_verdict(store, *user_id, "nothing").await.unwrap_err();
    assert!(matches!(nothing, Error::NotFound { .. }), "{nothing:?}");
}

/// The check at each abort tells two answers apart.
#[test]
fn an_answer_that_is_not_the_verdict_fails_the_check() {
    let refusal = |word: &str| Error::InvalidTransactionStatus(word.to_string());
    let open = || Ok(AbortVerdict::Open(AbortKind::Pending, Line::default()));
    let refused = |word: &str| Ok(AbortVerdict::Refused(refusal(word), ClosedBy::ItsStatus));
    let busy = || Error::DatabaseError("busy".to_string());
    let aborted = || Ok(AbortActionResult { aborted: true });
    assert!(agree(&open(), &aborted()));
    assert!(agree(&refused("held"), &Err(refusal("held"))));
    assert!(agree(&open(), &Err(busy())));
    assert!(!agree(&open(), &Err(refusal("held"))));
    assert!(!agree(&refused("held"), &Err(refusal("taken"))));
    assert!(!agree(&refused("held"), &aborted()));
    assert!(!agree(&Err(busy()), &aborted()));
    assert!(!agree(&Err(busy()), &Err(refusal("held"))));
}

/// A payment a service took is refused by its own status: the history of its
/// request is not read, so one that is not text changes no answer. Who may
/// hold it is worked out for a reader alone.
#[tokio::test]
async fn an_abort_of_a_taken_payment_does_not_read_its_requests_history() {
    let Scene { store, user_id, .. } = &scene().await;
    sqlx::query(
        "UPDATE proven_tx_reqs SET history = x'ff00' \
         WHERE txid = (SELECT txid FROM transactions WHERE reference = 'taken')",
    )
    .execute(store.writer())
    .await
    .unwrap();
    let args = AbortActionArgs {
        reference: "taken".to_string(),
    };
    let answer = abort_action_internal(store, *user_id, args).await;
    let Err(Error::SdkError(bsv_rs::Error::AbortAccepted(_))) = &answer else {
        panic!("not the typed refusal: {answer:?}");
    };
    let told = answer.unwrap_err().to_string();
    assert!(told.contains("records an acceptance"), "{told}");
}

/// Every row of the store, each request's history among them, is as it was,
/// no commit was made on the file, and the store's one writer was never taken:
/// the verdict is answered while another connection holds the write lock.
#[tokio::test]
async fn asking_for_the_verdict_writes_nothing() {
    let scene = scene().await;
    let store = &scene.store;
    let url = format!("sqlite:{}", scene.path);
    let watcher = sqlx::SqlitePool::connect(&url).await.unwrap();
    let mut watcher = watcher.acquire().await.unwrap();
    let version = || sqlx::query_scalar::<_, i64>("PRAGMA data_version");
    let before = rows(store).await;
    let commits = version().fetch_one(&mut *watcher).await.unwrap();
    let held = store.write_tx().await.unwrap();
    let taken = store.writer_acquires();
    for (reference, ..) in ACTIONS {
        abort_verdict(store, scene.user_id, reference)
            .await
            .unwrap();
    }
    assert_eq!(store.writer_acquires(), taken, "the writer was taken");
    drop(held);
    assert_eq!(version().fetch_one(&mut *watcher).await.unwrap(), commits);
    assert_eq!(rows(store).await, before);
    assert!(before.iter().any(|row| row.contains(&hex::encode(HELD))));
}

/// With each table the decision reads gone in turn, and with no connection to
/// be had, the answer is an error and no verdict.
#[tokio::test]
async fn a_store_that_cannot_be_read_is_an_error_and_not_a_refusal() {
    for table in [
        "transactions",
        "tx_inputs",
        "proven_tx_reqs",
        "broadcast_seen",
        "proven_txs",
        "action_records",
        "outputs",
    ] {
        let Scene { store, user_id, .. } = &scene().await;
        // `nosend` is asked of every table: held by nothing, its outputs last.
        assert!(abort_verdict(store, *user_id, "nosend").await.is_ok());
        let away = format!("ALTER TABLE {table} RENAME TO away");
        let mut writer = store.writer().acquire().await.unwrap();
        for sql in ["PRAGMA legacy_alter_table = ON".to_string(), away] {
            let done = sqlx::query(sqlx::AssertSqlSafe(sql)).execute(&mut *writer);
            done.await.unwrap();
        }
        drop(writer);
        let asked = abort_verdict(store, *user_id, "nosend").await;
        assert!(
            matches!(asked, Err(Error::SqlxError(_))),
            "{table}: {asked:?}"
        );
    }
    let Scene { store, user_id, .. } = &scene().await;
    store.pool().close().await;
    let asked = abort_verdict(store, *user_id, "nosend").await;
    assert!(matches!(asked, Err(Error::SqlxError(_))), "{asked:?}");
}
