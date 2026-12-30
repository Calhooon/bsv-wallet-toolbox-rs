//! What another process does between the reading of what is owed and the
//! write: the two halves of the pass are called one after the other, and the
//! other process's write is committed in between.

use std::str::FromStr;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

use bsv_rs::transaction::AlwaysValidChainTracker;
use bsv_rs::wallet::{CreateActionArgs, CreateActionOutput};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, SqliteConnection};

use super::Unreadable;
use crate::storage::sqlx::contested_change;
use crate::storage::sqlx::create_action::create_action_internal;
use crate::storage::sqlx::stored_index_tests::warnings::Warnings;
use crate::{Error, StorageSqlx, WalletStorageWriter};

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
    contested_change::record_on(&mut other, [(3, 3)], now)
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

/// A fault of the records, each time one is written.
const PLANTED: &str = "CREATE TRIGGER planted BEFORE INSERT ON monitor_events \
                       BEGIN SELECT RAISE(ABORT, 'planted'); END";

/// [`owing`], opened beside another writer, so the store knows what it owes.
async fn left_owing(dir: &tempfile::TempDir) -> (StorageSqlx, SqliteConnection) {
    let (store, mut other) = owing(dir).await;
    let one = "UPDATE output_baskets SET number_of_desired_utxos = 1";
    sqlx::query(one).execute(&mut other).await.unwrap();
    let begin = sqlx::query("BEGIN IMMEDIATE").execute(&mut other).await;
    begin.unwrap();
    store.make_available().await.unwrap();
    sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();
    assert!(records(&store).await.is_empty());
    (store, other)
}

/// Whether an action of 1,000 is made; the store has one good coin.
async fn pays(store: &StorageSqlx) -> bool {
    let args = CreateActionArgs {
        description: "an action".to_string(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![CreateActionOutput {
            locking_script: vec![0x51],
            satoshis: 1_000,
            output_description: "an output".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: None,
    };
    let headers = AlwaysValidChainTracker::new(2_000_000);
    match create_action_internal(store, Some(&headers), 1, args).await {
        Ok(_) => true,
        // The one good coin is another action's, or held by one in flight.
        Err(Error::InsufficientFunds { .. } | Error::StoreBusy { .. }) => false,
        Err(other) => panic!("{other}"),
    }
}

/// Waits until the pass that a test pauses has begun its pause.
async fn pausing(store: &StorageSqlx) {
    for _ in 0..5_000 {
        if store.pause_after_a_pass.load(SeqCst) == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("no pass was run");
}

/// Whether the next action runs the pass again: it writes what is missing. The
/// good coin is free for it, for an action that is refused writes nothing.
async fn runs_again(store: &StorageSqlx, other: &mut SqliteConnection) -> bool {
    for sql in [
        "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'",
        "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE output_id = 8",
    ] {
        sqlx::query(sql).execute(&mut *other).await.unwrap();
    }
    assert!(pays(store).await);
    !records(store).await.is_empty()
}

/// An action that waits for the writer behind the one whose pass runs finds it
/// done: the payment left unread is named once.
#[tokio::test]
async fn an_action_behind_the_pass_runs_no_second_one() {
    let (heard, _guard) = Warnings::heard();
    let dir = tempfile::tempdir().unwrap();
    let (store, mut other) = left_owing(&dir).await;
    let damage = "UPDATE transactions SET status = X'01' WHERE transaction_id = 3";
    sqlx::query(damage).execute(&mut other).await.unwrap();
    heard.with("");
    store.pause_after_a_pass.store(200, SeqCst);
    tokio::join!(pays(&store), pays(&store));
    let named = heard.with("ended_parent_left_unread");
    assert_eq!(named.len(), 1, "{named:?}");
    other.close().await.unwrap();
    store.close().await;
}

/// An action whose pass failed says nothing over the one that ran whole after
/// it.
#[tokio::test]
async fn a_pass_that_failed_asks_for_none_after_a_whole_one() {
    let dir = tempfile::tempdir().unwrap();
    let (store, mut other) = left_owing(&dir).await;
    sqlx::query(PLANTED).execute(&mut other).await.unwrap();
    store.pause_after_a_pass.store(300, SeqCst);
    tokio::join!(pays(&store), async {
        pausing(&store).await;
        let mend = sqlx::query("DROP TRIGGER planted");
        mend.execute(&mut other).await.unwrap();
        // The pass of an action beside it, whose coin is not the one good one
        // that the first holds.
        assert!(store.record_what_was_left().await.unwrap());
        assert_eq!(records(&store).await.len(), 2);
    });
    assert!(!runs_again(&store, &mut other).await);
    other.close().await.unwrap();
    store.close().await;
}

/// Nor does an opening that failed, over an action's whole pass after it.
#[tokio::test]
async fn an_opening_that_failed_asks_for_none_after_a_whole_one() {
    let dir = tempfile::tempdir().unwrap();
    let (store, mut other) = left_owing(&dir).await;
    sqlx::query(PLANTED).execute(&mut other).await.unwrap();
    store.pause_after_a_pass.store(300, SeqCst);
    let (opened, ()) = tokio::join!(store.make_available(), async {
        pausing(&store).await;
        let mend = sqlx::query("DROP TRIGGER planted");
        mend.execute(&mut other).await.unwrap();
        pays(&store).await;
        assert_eq!(records(&store).await.len(), 2);
    });
    opened.unwrap();
    assert!(!runs_again(&store, &mut other).await);
    other.close().await.unwrap();
    store.close().await;
}
