//! Where a sent payment stands: that the read asks nobody and writes nothing,
//! that a store that cannot be read is an error, and what it makes of a record
//! a later version wrote. The states and what a person may do, scene by scene
//! and beside the abort: `tests/sent_standing_tests.rs`.

use std::sync::Arc;

use super::super::abort_action::verdict_tests::{rows, scene, Scene, ACTIONS};
use super::super::stream_take_tests::{PanickingServices, PanickingTracker};
use super::*;
use crate::error::Error;
use crate::storage::{AuthId, WalletStorageProvider, WalletStorageReader};

/// Under services and a tracker that panic when they are asked, with the write
/// lock held by another: each action is answered, the store's one writer is
/// never taken, no commit is made on the file, and no row moves.
#[tokio::test]
async fn the_read_asks_nobody_and_writes_nothing() {
    let scene = scene().await;
    let store = &scene.store;
    store.set_chain_tracker(Arc::new(PanickingTracker)).await;
    WalletStorageProvider::set_services(store, Arc::new(PanickingServices));
    let auth = AuthId::with_user_id("a".repeat(66), scene.user_id);
    let url = format!("sqlite:{}", scene.path);
    let watcher = sqlx::SqlitePool::connect(&url).await.unwrap();
    let mut watcher = watcher.acquire().await.unwrap();
    let version = || sqlx::query_scalar::<_, i64>("PRAGMA data_version");
    let before = rows(store).await;
    let commits = version().fetch_one(&mut *watcher).await.unwrap();
    let held = store.write_tx().await.unwrap();
    let taken = store.writer_acquires();
    for (reference, ..) in ACTIONS {
        let read = store.sent_standing(&auth, reference).await.unwrap();
        assert!(read.is_some(), "{reference}");
    }
    assert_eq!(store.writer_acquires(), taken, "the writer was taken");
    drop(held);
    assert_eq!(version().fetch_one(&mut *watcher).await.unwrap(), commits);
    assert_eq!(rows(store).await, before);
}

/// With each table it reads gone in turn, the read is an error: never an
/// answer, and never that the abort is closed.
#[tokio::test]
async fn a_store_that_cannot_be_read_is_an_error() {
    for (table, reference) in [
        ("transactions", "nosend"),
        ("proven_tx_reqs", "nosend"),
        ("tx_inputs", "nosend"),
        ("broadcast_seen", "nosend"),
        ("outputs", "nosend"),
        ("action_records", "ended"),
    ] {
        let Scene { store, user_id, .. } = &scene().await;
        assert!(standing_of(store, *user_id, reference).await.is_ok());
        let away = format!("ALTER TABLE {table} RENAME TO away");
        let mut writer = store.writer().acquire().await.unwrap();
        for sql in ["PRAGMA legacy_alter_table = ON".to_string(), away] {
            let done = sqlx::query(sqlx::AssertSqlSafe(sql)).execute(&mut *writer);
            done.await.unwrap();
        }
        drop(writer);
        let read = standing_of(store, *user_id, reference).await;
        assert!(
            matches!(read, Err(Error::SqlxError(_))),
            "{table}: {read:?}"
        );
    }
}

/// What a later version wrote: a kind this one does not know is unclear and
/// shows neither its text nor its rivals, a field it does not know is left, a
/// word with no time that reads is none, an entry that is no record is left
/// out, and the rest is read.
#[tokio::test]
async fn a_record_a_later_version_wrote_is_read_as_far_as_it_reads() {
    let Scene { store, user_id, .. } = &scene().await;
    let at = "2026-12-29T09:00:00Z";
    let history = serde_json::json!({ "heard": {
        "Bitails": {
            "postedAt": at, "shape": {"of": "a later version"},
            "last": {"kind": "seenByAMiner", "at": at, "word": {"undefined": "its own"}, "code": 7,
                     "text": "not to be shown", "rivals": ["cc"], "more": true},
            "firstRefusal": {"kind": "invalid", "at": "no time", "text": "why"},
        },
        "Arcade": {"out": at, "lastTake": {"kind": "taken", "at": at}},
        "ARC": "not an object",
    }});
    sqlx::query(
        "UPDATE proven_tx_reqs SET history = ? \
         WHERE txid = (SELECT txid FROM transactions WHERE reference = 'queued')",
    )
    .bind(history.to_string())
    .execute(store.writer())
    .await
    .unwrap();
    let read = standing_of(store, *user_id, "queued").await.unwrap();
    let services = read.unwrap().services;
    let names: Vec<_> = services.iter().map(|said| said.service.as_str()).collect();
    assert_eq!(names, ["Arcade", "Bitails"]);
    let [arcade, bitails] = &services[..] else {
        panic!("{services:?}")
    };
    assert!(arcade.out && arcade.posted_at.is_none());
    assert_eq!(arcade.last_take.as_ref().unwrap().kind, HeardKind::Taken);
    let last = bitails.last.as_ref().unwrap();
    assert_eq!((last.kind, last.code), (HeardKind::Unclear, Some(7)));
    assert_eq!((&last.text, &last.word), (&None, &None));
    assert_eq!(last.rivals, Vec::<String>::new());
    assert_eq!(bitails.first_refusal, None);
    assert!(bitails.posted_at.is_some());
}
