//! The typed read of why a payment ended, and the abort's mark in its two
//! forms.

use sqlx::{AssertSqlSafe, SqliteConnection};

use super::abort_action::AbortedBy;
use super::abort_recovery::{mark_abort, AbortMark};
use super::end_record::{brought_back_on, EndCause};
use super::recovery_reads::end_of;
use super::StorageSqlx;
use crate::storage::traits::WalletStorageWriter;

const KEY: &str = "02aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

async fn run(conn: &mut SqliteConnection, sql: &str) {
    sqlx::query(AssertSqlSafe(sql))
        .execute(conn)
        .await
        .expect(sql);
}

/// A store with one payment, its row 1, that reads `status`.
async fn payment(status: &str) -> (StorageSqlx, sqlx::Transaction<'static, sqlx::Sqlite>) {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("ends", KEY).await.unwrap();
    store.find_or_insert_user(KEY).await.unwrap();
    let mut conn = store.write_tx().await.unwrap();
    let insert = format!(
        "INSERT INTO transactions (transaction_id, user_id, status, reference, is_outgoing, \
         satoshis, version, lock_time, description, created_at, updated_at) VALUES (1, 1, \
         '{status}', 'a', 1, 0, 1, 0, 'an action', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
    );
    run(&mut conn, &insert).await;
    (store, conn)
}

const RECORD: &str = "INSERT INTO action_records (transaction_id, ended, ended_from, end_cause, \
     end_detail, ended_by_txid, ended_height, ended_at) VALUES (1, 1, 'sending', 'builtOnEnded', \
     '{\"over\":\"aa\",\"because\":\"rivalProven\",\"outputs\":[0,2],\"told\":\"invalid\",\
       \"bySync\":true,\"words\":[{\"by\":\"one\",\"said\":\"accepted\",\"at\":\"then\"}]}', \
     'bb', 7, '2026-01-02T03:04:05+00:00')";

/// A row an earlier version ended has nothing on record: it ended, and the
/// cause is not known.
#[tokio::test]
async fn an_ended_row_with_no_record_ended_for_a_cause_not_known() {
    let (_store, mut conn) = payment("failed").await;
    let end = end_of(&mut conn, 1).await.unwrap().unwrap();
    assert_eq!(end.cause, EndCause::NotKnown);
    assert_eq!((end.from, end.at, end.rival), (None, None, None));
    // The same beside a record of something else.
    run(
        &mut conn,
        "INSERT INTO action_records (transaction_id, posted) VALUES (1, 1)",
    )
    .await;
    let end = end_of(&mut conn, 1).await.unwrap().unwrap();
    assert_eq!(end.cause, EndCause::NotKnown);
}

#[tokio::test]
async fn a_record_is_read_whole() {
    let (_store, mut conn) = payment("failed").await;
    run(&mut conn, RECORD).await;
    let end = end_of(&mut conn, 1).await.unwrap().unwrap();
    assert_eq!(end.cause, EndCause::BuiltOnEnded);
    assert_eq!(end.because, Some(EndCause::RivalProven));
    assert_eq!(end.over.as_deref(), Some("aa"));
    assert_eq!(end.from.as_deref(), Some("sending"));
    assert_eq!(end.rival, Some(("bb".into(), Some(7))));
    assert_eq!(end.told.as_deref(), Some("invalid"));
    assert_eq!(end.outputs, [0, 2]);
    assert!(end.by_sync);
    assert_eq!(
        end.words,
        [("one".to_string(), "accepted".into(), "then".into())]
    );
    assert_eq!(end.at.unwrap().to_rfc3339(), "2026-01-02T03:04:05+00:00");
}

/// An earlier version brings a payment back and clears nothing: the record is
/// read only beside a row that reads `failed`. And a row that still reads it
/// keeps its record.
#[tokio::test]
async fn a_record_beside_a_row_that_lives_is_not_read() {
    let (_store, mut conn) = payment("unproven").await;
    run(&mut conn, RECORD).await;
    assert_eq!(end_of(&mut conn, 1).await.unwrap(), None);
    let failed = "UPDATE transactions SET status = 'failed'";
    run(&mut conn, failed).await;
    brought_back_on(&mut conn, &[1], chrono::Utc::now())
        .await
        .unwrap();
    let end = end_of(&mut conn, 1).await.unwrap().unwrap();
    assert_eq!(end.cause, EndCause::BuiltOnEnded);
}

/// Every cause is read back from its word, and a later version's is not known.
#[test]
fn a_cause_is_read_from_its_word() {
    for cause in EndCause::ALL {
        assert_eq!(EndCause::of(cause.word()), cause);
    }
    assert_eq!(EndCause::of("a later version's"), EndCause::NotKnown);
}

/// An earlier version's mark names rows and no one who gave up; a later mark
/// is of the action it names alone.
#[test]
fn a_mark_is_read_in_both_its_forms() {
    let earlier =
        r#"{"abort":{"when":"2026-01-02T03:04:05+00:00","transactionId":4,"closed":[9]}}"#;
    let mark = AbortMark::of(earlier).unwrap();
    assert_eq!(mark.cause(), EndCause::Aborted);
    assert_eq!((mark.transaction_id, mark.outputs), (Some(4), None));
    assert_eq!(mark.closed, [9]);

    let mark = AbortMark {
        by: Some(AbortedBy::TheMonitor),
        reference: Some("a".into()),
        transaction_id: Some(4),
        outputs: Some(vec![0, 2]),
        ..AbortMark::default()
    };
    let read = AbortMark::of(&mark_abort(r#"{"notes":[]}"#, &mark)).unwrap();
    assert_eq!(read.cause(), EndCause::AgedOut);
    assert_eq!(read.outputs, Some(vec![0, 2]));
    assert!(read.may_be_of("a") && !read.may_be_of("b"));
    assert!(AbortMark::of(r#"{"notes":[]}"#).is_none());
}
