//! Why a payment ended, on record beside its row (#948): written in the write
//! that ends it, on every road; cleared in the write that brings it back;
//! left by both purges.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/end_roads.rs"]
mod end_roads;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::AbortActionArgs;
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{GetStatusForTxidsResult, TxStatusDetail};
use bsv_wallet_toolbox_rs::storage::{PurgeParams, RequestSyncChunkArgs, SyncOffset};
use bsv_wallet_toolbox_rs::{
    AuthId, MonitorStorage, ReceivedStanding, SentMay, SentState, StorageSqlx,
    WalletStorageProvider, WalletStorageReader, WalletStorageSync, WalletStorageWriter,
};
use end_roads::*;
use serde_json::{json, Value};
use standing::*;

/// The row's id of a payment.
async fn row_of(store: &StorageSqlx, txid: &str) -> i64 {
    sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

/// What is on record of the end of the row `id`.
#[derive(Debug, Clone, PartialEq, Default)]
struct End {
    ended: Option<i64>,
    ended_from: Option<String>,
    end_cause: Option<String>,
    ended_by_txid: Option<String>,
    ended_height: Option<i64>,
    ended_at: Option<String>,
    end_detail: Option<Value>,
}

impl End {
    fn cause(&self) -> &str {
        self.end_cause.as_deref().unwrap_or("nothing on record")
    }
    fn from(&self) -> &str {
        self.ended_from.as_deref().unwrap_or("nothing on record")
    }
    fn detail(&self, key: &str) -> Value {
        self.end_detail.clone().unwrap_or_default()[key].clone()
    }
}

async fn end(store: &StorageSqlx, id: i64) -> End {
    type Columns = (
        Option<i64>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<String>,
        Option<String>,
    );
    let row: Option<Columns> = sqlx::query_as(
        "SELECT ended, ended_from, end_cause, ended_by_txid, ended_height, ended_at, end_detail \
         FROM action_records WHERE transaction_id = ?",
    )
    .bind(id)
    .fetch_optional(store.pool())
    .await
    .unwrap();
    let Some(row) = row else {
        return End::default();
    };
    End {
        ended: row.0,
        ended_from: row.1,
        end_cause: row.2,
        ended_by_txid: row.3,
        ended_height: row.4,
        ended_at: row.5,
        end_detail: row.6.map(|text| serde_json::from_str(&text).unwrap()),
    }
}

async fn end_of(store: &StorageSqlx, txid: &str) -> End {
    end(store, row_of(store, txid).await).await
}

/// The cause each road records of the payment it ends, and the word a host or
/// a broadcaster gave.
fn cause_of(road: Road) -> (&'static str, Value) {
    match road {
        Road::Retire | Road::Poisoned | Road::Unreadable => ("retired", json!("invalid")),
        Road::Beaten => ("rivalProven", Value::Null),
        Road::AbortSending | Road::AbortNoSend => ("abortedByUser", Value::Null),
        Road::Rejected => ("refused", json!("invalid")),
        Road::HoldEnds => ("nobodyTookIt", Value::Null),
        Road::Internalized => ("postFailed", Value::Null),
        Road::InvalidWord => ("requestInvalid", Value::Null),
        // The older store wrote nothing.
        Road::LeftByAnOlderStore => ("nothing on record", Value::Null),
        Road::Sync => ("notKnown", Value::Null),
    }
}

/// P, what C is built on and U: each is on record with what its row read, the
/// cause, the rival and when; one built on another names it and the first
/// cause.
#[tokio::test]
async fn every_road_records_why_each_payment_it_ends_ended() {
    let mut wrong = Vec::new();
    for road in ROADS {
        let mut line = line("sending", "unsent").await;
        line.ready(road).await;
        let was = line.words().await;
        line.take(road).await.unwrap();
        let (store, p) = (&line.store, &line.p);
        let ends = [
            end_of(store, p).await,
            end_of(store, &line.c).await,
            end(store, line.u).await,
        ];
        let (cause, told) = cause_of(road);
        let rival = (road == Road::Beaten)
            .then(|| (competitor(&line.funds[0]).id(), i64::from(HEIGHT)))
            .unzip();
        let first = if road == Road::LeftByAnOlderStore {
            "notKnown"
        } else {
            cause
        };
        let by = |end: &End| (end.ended_by_txid.clone(), end.ended_height);
        let own = ends[0].cause() == cause
            && ends[0].detail("told") == told
            && by(&ends[0]) == rival
            && ends[0].detail("bySync") == json!((road == Road::Sync).then_some(true))
            && (road == Road::LeftByAnOlderStore
                || (ends[0].from() == was[0] && ends[0].ended_at.is_some()));
        let built = |end: &End, from: &str, over: &str| {
            end.ended == Some(1)
                && end.cause() == "builtOnEnded"
                && end.from() == from
                && end.detail("because") == first
                && end.detail("over") == over
                && by(end) == rival
                && end.ended_at.is_some()
        };
        if !own || !built(&ends[1], &was[1], p) || !built(&ends[2], "unsigned", &line.c) {
            wrong.push(format!("{road:?}: {was:?} {ends:#?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The abort says who gave up and which outputs it closed, by their indexes,
/// on the request and beside the row; one never signed has no request.
#[tokio::test]
async fn an_abort_says_who_gave_up_and_what_it_closed() {
    for by_its_user in [true, false] {
        for signed in [true, false] {
            let (store, w, _) = funded(1).await;
            if signed {
                let txid = pay(&w, 1000).await;
                set_words(&store, &txid, "unprocessed", "unprocessed").await;
            } else {
                unsigned(&w, 1000).await;
            }
            let (id, from, reference): (i64, String, String) = sqlx::query_as(
                "SELECT transaction_id, status, reference FROM transactions WHERE is_outgoing = 1",
            )
            .fetch_one(store.pool())
            .await
            .unwrap();
            let open: Vec<i64> = sqlx::query_scalar(
                "SELECT vout FROM outputs WHERE transaction_id = ? AND spendable = 1 ORDER BY vout",
            )
            .bind(id)
            .fetch_all(store.pool())
            .await
            .unwrap();
            assert_ne!(open, Vec::<i64>::new());
            if by_its_user {
                abort(&w, &reference).await;
            } else {
                pass(&store, 120).await;
                MonitorStorage::abort_abandoned(&store, Duration::from_secs(3600))
                    .await
                    .unwrap();
            }
            let case = format!("by its user {by_its_user}, signed {signed}");
            let end = end(&store, id).await;
            let cause = if by_its_user {
                "abortedByUser"
            } else {
                "agedOut"
            };
            assert_eq!((end.cause(), end.from()), (cause, from.as_str()), "{case}");
            let closed = end.detail("outputs");
            assert_eq!(closed, json!(open), "{case}");
            if signed {
                let mark = mark(&store, id).await;
                let who = if by_its_user { "user" } else { "monitor" };
                assert_eq!(mark["by"], who, "{case}");
                assert_eq!(mark["reference"], reference, "{case}");
                assert_eq!(mark["outputs"], closed, "{case}");
                assert_eq!(mark["closed"], Value::Null, "{case}");
            }
        }
    }
}

/// The abort's mark on the request of the row `id`.
async fn mark(store: &StorageSqlx, id: i64) -> Value {
    let history: String = sqlx::query_scalar(
        "SELECT r.history FROM proven_tx_reqs r JOIN transactions t USING (txid) \
         WHERE t.transaction_id = ?",
    )
    .bind(id)
    .fetch_one(store.pool())
    .await
    .unwrap();
    serde_json::from_str::<Value>(&history).unwrap()["abort"].clone()
}

/// The write that marks an abort moves the request's stamp, so a sync that
/// asks for what is newer carries it: beside another row of the transaction
/// that stands too, where nothing else of the abort writes the request. There
/// the unfail pass asks nothing about it and both purges leave it, as ever.
#[tokio::test]
async fn the_aborts_mark_moves_the_stamp_of_the_request() {
    for (row, request, beside_another) in [
        ("sending", "unsent", false),
        ("nosend", "nosend", false),
        ("nosend", "nosend", true),
    ] {
        let (store, w, _) = funded(1).await;
        let txid = pay(&w, 1000).await;
        set_words(&store, &txid, row, request).await;
        if beside_another {
            let received = "INSERT INTO transactions (user_id, txid, raw_tx, status, reference, \
                 is_outgoing, satoshis, version, lock_time, description, created_at, updated_at) \
                 SELECT user_id, txid, raw_tx, 'sending', 'received', 0, 0, 1, 0, 'received', \
                 created_at, updated_at FROM transactions WHERE txid = ?";
            sql(&store, received, &txid).await;
        }
        pass(&store, 60 * 24 * 365).await;
        let reference: String = sqlx::query_scalar(
            "SELECT reference FROM transactions WHERE txid = ? AND is_outgoing = 1",
        )
        .bind(&txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
        abort(&w, &reference).await;
        let read = "SELECT julianday(updated_at) > julianday('now', '-1 minute'), \
             status, history FROM proven_tx_reqs WHERE txid = ?";
        let of = |store: StorageSqlx, txid: String| async move {
            let row: Option<(bool, String, String)> = sqlx::query_as(read)
                .bind(txid)
                .fetch_optional(store.pool())
                .await
                .unwrap();
            row.expect("the request is there")
        };
        let marked = of(store.clone(), txid.clone()).await;
        let case = format!("{row}, beside another {beside_another}");
        assert!(marked.0, "{case}: the stamp");
        assert!(marked.2.contains("\"abort\""), "{case}: the mark");
        if beside_another {
            assert_eq!(marked.1, request, "{case}");
            serve(&store, absent(&txid));
            MonitorStorage::un_fail(&store).await.unwrap();
            purges(&store, w.identity_key()).await;
            assert_eq!(of(store.clone(), txid.clone()).await, marked, "{case}");
        }
    }
}

/// Both purges, the Monitor's and the user's, of what is over 30 days old.
async fn purges(store: &StorageSqlx, identity: &str) {
    let params = PurgeParams {
        max_age_days: 30,
        purge_completed: true,
        purge_failed: true,
    };
    MonitorStorage::purge_data(store, params.clone())
        .await
        .unwrap();
    let (user, _) = store.find_or_insert_user(identity).await.unwrap();
    let user = AuthId::with_user_id(identity, user.user_id);
    WalletStorageWriter::purge_data(store, &user, params)
        .await
        .unwrap();
}

/// A received payment another's checked proof beat names the rival.
#[tokio::test]
async fn a_received_payment_that_lost_names_its_rival() {
    let (store, _, funds) = funded(1).await;
    let rival = lose(&store, &funds[0]).await;
    let end = end_of(&store, &funds[0]).await;
    // Held from the moment the proof was found, ahead of its end.
    assert_eq!((end.cause(), end.from()), ("rivalProven", "sending"));
    let by = (end.ended_by_txid, end.ended_height);
    assert_eq!(by, (Some(rival), Some(i64::from(HEIGHT))));
}

/// The end writes `rejected` over the services' words: each is kept first,
/// with whose it was and when.
#[tokio::test]
async fn the_last_word_of_each_service_is_kept() {
    let mut line = line("sending", "unsent").await;
    sql(
        &line.store,
        "DELETE FROM broadcast_seen WHERE txid = ?",
        &line.p,
    )
    .await;
    for provider in ["one", "two"] {
        sqlx::query(
            "INSERT INTO broadcast_seen (txid, provider, status, seen_at) \
             VALUES (?, ?, 'accepted', '2026-01-02 03:04:05')",
        )
        .bind(&line.p)
        .bind(provider)
        .execute(line.store.writer())
        .await
        .unwrap();
    }
    line.ready(Road::Beaten).await;
    line.take(Road::Beaten).await.unwrap();
    let words = end_of(&line.store, &line.p).await.detail("words");
    let word = |by| json!({"by": by, "said": "accepted", "at": "2026-01-02 03:04:05"});
    assert_eq!(words, json!([word("one"), word("two")]));
}

/// What a host reads of the received payment `txid`.
async fn read(store: &StorageSqlx, identity: &str, txid: &str) -> Value {
    let (user, _) = store.find_or_insert_user(identity).await.unwrap();
    let auth = AuthId::with_user_id(identity, user.user_id);
    let read = store.received_standing(&auth, txid).await.unwrap();
    serde_json::to_value(read.expect("the payment")).unwrap()
}

/// Of one that stands there is no end to read, and the answer's JSON has no key
/// for one.
#[tokio::test]
async fn a_received_payment_that_stands_has_no_end() {
    let (store, w, funds) = funded(1).await;
    let mut standing = read(&store, w.identity_key(), &funds[0]).await;
    assert_eq!(standing.get("end"), None, "{standing}");
    let held: ReceivedStanding = serde_json::from_value(standing.clone()).unwrap();
    assert_eq!(held.end, None);

    // And an end goes through its JSON and back.
    let (by, over) = ("ab".repeat(32), "cd".repeat(32));
    standing["end"] = json!({"cause": "rivalProven", "rival": [by, 7], "over": over,
        "at": "2026-01-02T03:04:05Z"});
    let ended: ReceivedStanding = serde_json::from_value(standing.clone()).unwrap();
    let end = ended.end.unwrap();
    assert_eq!(end.rival.unwrap().0, by);
    assert_eq!(end.over.unwrap(), over);
    assert_eq!(serde_json::to_value(ended).unwrap(), standing);
    for (field, text) in [("rival", json!(["ab", 7])), ("over", json!("ab"))] {
        let mut wrong = standing.clone();
        wrong["end"][field] = text;
        assert!(serde_json::from_value::<ReceivedStanding>(wrong).is_err());
    }
}

/// Each way a received payment ends, P, with a received one built on it, C:
/// both read as ended, and why, as it is on record: a rival's proof with the
/// rival and its height, nobody took it, its post failed, a host retired it,
/// or what it is built on; one an older store ended is answered too, the cause
/// not known.
#[tokio::test]
async fn each_end_of_a_received_payment_as_a_host_reads_it() {
    for (road, cause) in [
        (Road::Beaten, "rivalProven"),
        (Road::HoldEnds, "nobodyTookIt"),
        (Road::Internalized, "postFailed"),
        (Road::Poisoned, "retired"),
        (Road::LeftByAnOlderStore, "notKnown"),
    ] {
        let mut line = line("sending", "unsent").await;
        line.ready(road).await;
        let (store, p, c) = (&line.store, &line.p, &line.c);
        for txid in [p, c] {
            let received = "UPDATE transactions SET is_outgoing = 0 WHERE txid = ?";
            sql(store, received, txid).await;
        }
        line.take(road).await.unwrap();
        let rival = (road == Road::Beaten)
            .then(|| (competitor(&line.funds[0]).id(), i64::from(HEIGHT)))
            .unzip();
        let ends = [end_of(store, p).await, end_of(store, c).await];
        let recorded = road != Road::LeftByAnOlderStore;
        assert_eq!(
            ends[0].cause(),
            ["nothing on record", cause][usize::from(recorded)]
        );
        assert_eq!(ends[1].cause(), "builtOnEnded", "{road:?}");
        assert_eq!(ends[1].detail("over"), *p, "{road:?}");
        for (txid, end) in [(p, &ends[0]), (c, &ends[1])] {
            let by = (end.ended_by_txid.clone(), end.ended_height);
            assert_eq!(by, rival, "{road:?}");
            let read = read(store, line.w.identity_key(), txid).await;
            assert_eq!(read["state"], "ended", "{road:?}");
            let over = (txid == c).then_some(p);
            let why = if txid == c { "builtOnEnded" } else { cause };
            let rival = rival.0.as_ref().map(|by| json!([by, HEIGHT]));
            let mut shown = read["end"].clone();
            let at = shown.as_object_mut().unwrap().remove("at").unwrap();
            assert_eq!(at.is_string(), end.ended_at.is_some(), "{road:?}");
            let expected = json!({"cause": why, "rival": rival, "over": over});
            assert_eq!(shown, expected, "{road:?}");
        }
    }
}

/// C and U, built on P, which a rival's proof has ended, stand all the same: an
/// older store left them, or a sync brought them. Whether the review ends them
/// or a host retires P's line, and where the store knows P by the bundle of C
/// alone, each ends as built on an ended payment, with the rival that the
/// record of P names.
#[tokio::test]
async fn a_line_left_standing_on_one_a_rival_beat() {
    for by in ["the review", "a host", "the review, by the bundle"] {
        let mut line = line("sending", "unsent").await;
        line.ready(Road::Beaten).await;
        line.take(Road::Beaten).await.unwrap();
        let store = &line.store;
        let (p, c) = (&line.p, row_of(store, &line.c).await);
        set_words(store, &line.c, "sending", "unsent").await;
        for statement in [
            "UPDATE transactions SET status = 'unsigned' WHERE transaction_id = ?",
            "DELETE FROM action_records WHERE transaction_id IN \
             (?, (SELECT t.transaction_id FROM transactions t WHERE t.status = 'sending'))",
        ] {
            let set = sqlx::query(statement).bind(line.u);
            set.execute(store.writer()).await.unwrap();
        }
        assert_eq!(end(store, c).await, End::default());
        if by == "the review, by the bundle" {
            // No row of P's coins names C: its bytes alone say what it spends.
            let named = "UPDATE outputs SET spent_by = NULL WHERE txid = ?";
            sql(store, named, p).await;
        }
        if by == "a host" {
            line.take(Road::Poisoned).await.unwrap();
        } else {
            line.take(Road::LeftByAnOlderStore).await.unwrap();
        }
        let rival = (competitor(&line.funds[0]).id(), i64::from(HEIGHT));
        let p_end = end_of(store, p).await;
        assert_eq!(p_end.cause(), "rivalProven");
        assert_eq!(p_end.ended_by_txid.as_ref(), Some(&rival.0));
        for (end, over) in [
            (end(store, c).await, p),
            (end(store, line.u).await, &line.c),
        ] {
            assert_eq!(end.cause(), "builtOnEnded", "by {by}");
            assert_eq!(end.detail("over"), *over, "by {by}");
            assert_eq!(end.detail("because"), "rivalProven", "by {by}");
            let rival_read = end.ended_by_txid.clone().zip(end.ended_height);
            assert_eq!(rival_read, Some(rival.clone()));
        }
    }
}

// ---- a sync

/// P and C, built on it, end in one write of one store, and a sync brings both
/// to another. It says why as far as that store knows: C is built on P, which
/// ended with it; and P was beaten where that store holds the checked proof of
/// a rival, else the cause of P is not known. Each keeps that a sync ended it.
#[tokio::test]
async fn a_sync_brings_the_end_of_a_line() {
    for a_rival_is_proven in [false, true] {
        let line = line("sending", "unsent").await;
        let (from, p, c) = (&line.store, &line.p, &line.c);
        let identity = line.root.public_key().to_hex();
        let (to, _) = open(&line.root, "2").await;
        sync(from, &to, &identity).await;
        let rival = match a_rival_is_proven {
            true => Some((rival_proven(&to, p).await, i64::from(HEIGHT))),
            false => None,
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        line.take(Road::Internalized).await.unwrap();
        sync(from, &to, &identity).await;
        let of_p = if a_rival_is_proven {
            "rivalProven"
        } else {
            "notKnown"
        };
        for (txid, cause, over, because) in [
            (p, of_p, Value::Null, Value::Null),
            (c, "builtOnEnded", json!(p), json!(of_p)),
        ] {
            let end = end_of(&to, txid).await;
            let case = format!("a rival {a_rival_is_proven}: {end:?}");
            assert_eq!(end.cause(), cause, "{case}");
            assert_eq!(end.detail("bySync"), true, "{case}");
            assert_eq!(end.detail("over"), over, "{case}");
            assert_eq!(end.detail("because"), because, "{case}");
            let by = end.ended_by_txid.clone().zip(end.ended_height);
            assert_eq!(by, rival, "{case}");
        }
    }
}

/// C ended by itself, before P did: that P ended later is no reason of C's end.
#[tokio::test]
async fn a_sync_names_no_later_end_as_the_reason() {
    let line = line("sending", "unsent").await;
    let (from, p, c) = (&line.store, &line.p, &line.c);
    let identity = line.root.public_key().to_hex();
    let (to, _) = open(&line.root, "2").await;
    sync(from, &to, &identity).await;
    for txid in [c, p] {
        tokio::time::sleep(Duration::from_millis(20)).await;
        WalletStorageWriter::mark_internalized_tx_failed(from, txid)
            .await
            .unwrap();
        assert_eq!(word(from, txid).await, "failed");
    }
    sync(from, &to, &identity).await;
    for txid in [p, c] {
        let end = end_of(&to, txid).await;
        assert_eq!(end.cause(), "notKnown", "{end:?}");
        assert_eq!(end.detail("over"), Value::Null, "{end:?}");
    }
}

/// The request of a payment comes a chunk after its row: the abort's mark it
/// carries says why it ended, ahead of what the store told by itself, and what
/// ended with it stays built on it.
#[tokio::test]
async fn an_aborts_mark_that_comes_a_chunk_later_says_why() {
    let line = line("sending", "unsent").await;
    let (from, p, c) = (&line.store, &line.p, &line.c);
    let identity = line.root.public_key().to_hex();
    let (to, _) = open(&line.root, "2").await;
    sync(from, &to, &identity).await;
    let rival = rival_proven(&to, p).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    line.take(Road::AbortSending).await.unwrap();
    let args = RequestSyncChunkArgs {
        from_storage_identity_key: from.storage_identity_key().to_string(),
        to_storage_identity_key: to.storage_identity_key().to_string(),
        identity_key: identity,
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1000,
        offsets: ["transaction", "output", "provenTxReq"]
            .map(|name| SyncOffset {
                name: name.into(),
                offset: 0,
            })
            .to_vec(),
    };
    let mut rows = from.get_sync_chunk(args.clone()).await.unwrap();
    let mut requests = rows.clone();
    rows.proven_tx_reqs = None;
    rows.outputs = None;
    requests.transactions = None;
    requests.outputs = None;
    to.process_sync_chunk(args.clone(), rows).await.unwrap();
    assert_eq!(end_of(&to, p).await.cause(), "rivalProven");
    to.process_sync_chunk(args, requests).await.unwrap();
    let end = end_of(&to, p).await;
    assert_eq!(end.cause(), "abortedByUser", "{end:?}");
    assert_eq!(end.ended_by_txid, Some(rival), "its rival stays on record");
    let end = end_of(&to, c).await;
    assert_eq!(
        (end.cause(), end.detail("over")),
        ("builtOnEnded", json!(p))
    );
}

/// The payment is ended on one store, and a sync brings that to another that
/// held it, or did not: the record says so, and the cause where the request
/// carries the abort's mark.
#[tokio::test]
async fn a_sync_records_what_it_carried() {
    for held in [true, false] {
        for by_abort in [true, false] {
            let root = PrivateKey::random();
            let (from, w) = open(&root, "1").await;
            let (to, _) = open(&root, "2").await;
            let identity = root.public_key().to_hex();
            to.find_or_insert_user(&identity).await.unwrap();
            fund(&root, &w, SUFFIXES[0]).await;
            let p = pay(&w, 1000).await;
            set_words(&from, &p, "sending", "unsent").await;
            if held {
                sync(&from, &to, &identity).await;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            if by_abort {
                abort(&w, &p).await;
            } else {
                WalletStorageWriter::mark_internalized_tx_failed(&from, &p)
                    .await
                    .unwrap();
            }
            sync(&from, &to, &identity).await;
            let case = format!("held {held}, by an abort {by_abort}");
            assert_eq!(word(&to, &p).await, "failed", "{case}");
            let end = end_of(&to, &p).await;
            let cause = if by_abort {
                "abortedByUser"
            } else {
                "notKnown"
            };
            assert_eq!(end.cause(), cause, "{case}");
            assert_eq!(end.detail("bySync"), true, "{case}");
            assert_eq!(
                end.ended_from.as_deref(),
                held.then_some("sending"),
                "{case}"
            );
            assert!(end.ended_at.is_some(), "{case}");
            if by_abort {
                let sent = end_of(&from, &p).await.detail("outputs");
                assert_eq!(end.detail("outputs"), sent, "{case}");
                // The mark means the same here: a take undoes the abort.
                seen(&to, &p).await;
                assert_eq!(word(&to, &p).await, "unproven", "{case}");
                let open: Vec<i64> = sqlx::query_scalar(
                    "SELECT vout FROM outputs WHERE txid = ? AND spendable = 1 ORDER BY vout",
                )
                .bind(&p)
                .fetch_all(to.pool())
                .await
                .unwrap();
                assert_eq!(json!(open), sent, "{case}");
            }
        }
    }
}

// ---- what a record names

/// Each way a received payment ends, but on its rival's proof.
const OTHER_ENDS: [(Road, &str); 4] = [
    (Road::HoldEnds, "nobodyTookIt"),
    (Road::Internalized, "postFailed"),
    (Road::Poisoned, "retired"),
    (Road::Sync, "notKnown"),
];

/// P, received, with C, the wallet's own, built on it, ready to end by `road`.
/// A rival's checked proof has beaten P and that is on record, its proof not
/// yet as deep as the store asks, so that P stands.
async fn beaten_and_standing(road: Road) -> (Line, String) {
    let mut line = line("sending", "unsent").await;
    let received = "UPDATE transactions SET is_outgoing = 0 WHERE txid = ?";
    sql(&line.store, received, &line.p).await;
    line.ready(road).await;
    let store = &line.store;
    let rival = rival_proven(store, &line.p).await;
    store
        .set_max_acceptable_proof_height(HEIGHT - 1)
        .await
        .unwrap();
    serve(store, nobody_knows().build());
    store.synchronize_transaction_statuses().await.unwrap();
    store.set_max_acceptable_proof_height(HEIGHT).await.unwrap();
    let held: Vec<String> = sqlx::query_scalar(
        "SELECT other_txid FROM action_relations WHERE transaction_id = ? AND kind = 'beatenBy'",
    )
    .bind(row_of(store, &line.p).await)
    .fetch_all(store.pool())
    .await
    .unwrap();
    assert_eq!(held, std::slice::from_ref(&rival), "{road:?}");
    assert_eq!(word(store, &line.p).await, "sending", "{road:?}");
    (line, rival)
}

/// What a host reads of the end of the payment `txid` the wallet made.
async fn read_sent(line: &Line, txid: &str) -> Value {
    let auth = AuthId::with_user_id(line.root.public_key().to_hex(), 1);
    let read = line.store.sent_standing(&auth, txid).await.unwrap();
    let SentState::Ended(end) = read.expect("the payment").state else {
        panic!("{txid} has not ended");
    };
    serde_json::to_value(end).unwrap()
}

/// A received payment that a rival's checked proof has beaten ends another way.
/// Where the proof stands at that write, the record names the rival with the
/// proof's height, and so does that of what is built on the payment; where its
/// block has left the chain, neither names one, and no host reads one.
#[tokio::test]
async fn an_end_names_a_rival_only_while_its_proof_stands() {
    let mut wrong = Vec::new();
    for (road, cause) in OTHER_ENDS {
        for stands in [true, false] {
            let (line, rival) = beaten_and_standing(road).await;
            let store = &line.store;
            if !stands {
                assert!(store.demote_stale_proof(&rival).await.unwrap());
            }
            line.take(road).await.unwrap();
            let named = stands.then(|| (rival.clone(), i64::from(HEIGHT)));
            // A sync's end is named by what this store knows.
            let cause = match (road, stands) {
                (Road::Sync, true) => "rivalProven",
                _ => cause,
            };
            let shown = [
                read(store, line.w.identity_key(), &line.p).await["end"]["rival"].clone(),
                read_sent(&line, &line.c).await["rival"].clone(),
            ];
            for ((txid, cause), shown) in [(&line.p, cause), (&line.c, "builtOnEnded")]
                .into_iter()
                .zip(shown)
            {
                let end = end_of(store, txid).await;
                let by = end.ended_by_txid.clone().zip(end.ended_height);
                if end.cause() != cause || by != named || shown != json!(named) {
                    wrong.push(format!("{road:?}, stands {stands}: {shown} {end:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// P ended on a rival's checked proof, and C, built on it, stood all the same
/// and ends once that proof's block has left the chain: it is built on an ended
/// payment, and no rival is named.
#[tokio::test]
async fn what_ends_after_the_rivals_block_left_names_no_rival() {
    for by in ["the review", "a host"] {
        let mut line = line("sending", "unsent").await;
        line.ready(Road::Beaten).await;
        line.take(Road::Beaten).await.unwrap();
        let store = &line.store;
        set_words(store, &line.c, "sending", "unsent").await;
        let rival = competitor(&line.funds[0]).id();
        assert!(store.demote_stale_proof(&rival).await.unwrap());
        let road = match by {
            "a host" => Road::Poisoned,
            _ => Road::LeftByAnOlderStore,
        };
        line.take(road).await.unwrap();
        let end = end_of(store, &line.c).await;
        assert_eq!(end.cause(), "builtOnEnded", "by {by}");
        assert_eq!(end.detail("over"), line.p, "by {by}");
        assert_eq!(
            (end.ended_by_txid, end.ended_height),
            (None, None),
            "by {by}"
        );
        assert_eq!(read_sent(&line, &line.c).await["rival"], Value::Null);
    }
}

/// C is built on a transaction the store holds in two rows, one that ended and
/// one that stands or is mined: whichever way C ends, it is not on record as
/// built on an ended payment, and the cause is not known. What is built on C,
/// which is over, is built on an ended payment.
#[tokio::test]
async fn an_end_names_no_payment_that_another_row_of_it_keeps() {
    let (mut wrong, mut kept) = (Vec::new(), 0);
    for other in ["sending", "unproven", "completed"] {
        for road in ROADS {
            let mut line = line("sending", "unsent").await;
            line.ready(road).await;
            let (store, p, c) = (&line.store, &line.p, &line.c);
            received_beside(store, p).await;
            let set = "UPDATE transactions SET status = ? WHERE reference = 'received'";
            sql(store, set, other).await;
            let done = line.take(road).await;
            let rows = rows_and_request(store, p).await;
            let end = end_of(store, c).await;
            let case = format!("{road:?} beside {other}: {done:?} {rows:?} C {end:?}");
            let stands = rows[..2].iter().any(|word| word != "failed");
            if !stands || end.ended.is_none() {
                continue;
            }
            kept += 1;
            let of_u = self::end(store, line.u).await;
            let named = [end.detail("over"), end.detail("because")] != [Value::Null, Value::Null];
            if end.cause() != "notKnown"
                || named
                || end.ended_by_txid.is_some()
                || (of_u.cause(), of_u.detail("over")) != ("builtOnEnded", json!(c))
            {
                wrong.push(format!("{case} U {of_u:?}"));
            }
        }
    }
    assert_eq!(kept, 14, "the ends of C beside a row of P that stands");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The same where a sync brings the end of P's own row and of C; and where the
/// proof of P was checked here, whatever its one row reads.
#[tokio::test]
async fn a_sync_names_no_payment_that_another_row_of_it_keeps() {
    for other in ["sending", "completed", "none, its proof checked"] {
        let line = line("sending", "unsent").await;
        let (from, p, c) = (&line.store, &line.p, &line.c);
        let identity = line.root.public_key().to_hex();
        let (to, _) = open(&line.root, "2").await;
        sync(from, &to, &identity).await;
        if other == "none, its proof checked" {
            // As one above the depth the store asks is: no row of it yet.
            let checked = "INSERT INTO proof_root_checks (txid, height, merkle_root, checked_at) \
                           VALUES (?, 7, 'aa', CURRENT_TIMESTAMP)";
            sql(&to, checked, p).await;
        } else {
            received_beside(&to, p).await;
            let set = "UPDATE transactions SET status = ? WHERE reference = 'received'";
            sql(&to, set, other).await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        line.take(Road::Internalized).await.unwrap();
        sync(from, &to, &identity).await;
        assert_eq!(word(&to, p).await, "failed", "beside {other}");
        let end = end_of(&to, c).await;
        assert_eq!(end.cause(), "notKnown", "beside {other}: {end:?}");
        assert_eq!(end.detail("over"), Value::Null, "beside {other}: {end:?}");
        assert_eq!(end.detail("bySync"), true, "beside {other}: {end:?}");
    }
}

/// A payment the wallet made that ends in any way: two causes are of a received
/// payment alone, and the read of one sent answers neither, whatever is on
/// record of it.
#[tokio::test]
async fn a_sent_payment_is_answered_no_cause_of_a_received_one() {
    let mut recorded = Vec::new();
    for road in ROADS {
        let mut line = line("sending", "unsent").await;
        line.ready(road).await;
        line.take(road).await.unwrap();
        let sent = "UPDATE transactions SET is_outgoing = 1 WHERE txid = ?";
        sql(&line.store, sent, &line.p).await;
        for txid in [&line.p, &line.c] {
            let end = end_of(&line.store, txid).await;
            let cause = match end.cause() {
                "nobodyTookIt" | "postFailed" | "nothing on record" => "notKnown",
                cause => cause,
            };
            let shown = read_sent(&line, txid).await;
            assert_eq!(shown["cause"], cause, "{road:?}: {end:?}");
            recorded.push(end.cause().to_string());
        }
    }
    for cause in ["nobodyTookIt", "postFailed"] {
        assert!(recorded.iter().any(|word| word == cause), "{recorded:?}");
    }
}

// ---- what brings a payment back

/// A road by which a payment that ended stands again.
#[derive(Debug, Clone, Copy)]
enum Back {
    Take,
    Unfail,
    Proof,
    Sync,
}

/// Each clears the record; of an abort, what it closed stays, with when it
/// was undone. Ended again, the record is of the new end.
#[tokio::test]
async fn each_road_back_clears_the_record() {
    for back in [Back::Take, Back::Unfail, Back::Proof, Back::Sync] {
        let root = PrivateKey::random();
        let (store, w) = open(&root, "1").await;
        fund(&root, &w, SUFFIXES[0]).await;
        let p = pay(&w, 1000).await;
        set_words(&store, &p, "sending", "unsent").await;
        let identity = root.public_key().to_hex();
        let (other, _) = open(&root, "2").await;
        sync(&store, &other, &identity).await;
        abort(&w, &p).await;
        let closed = end_of(&store, &p).await.detail("outputs");
        assert_eq!(end_of(&store, &p).await.cause(), "abortedByUser");
        match back {
            Back::Take => seen(&store, &p).await,
            Back::Proof => mined(&store, &p).await,
            Back::Unfail => {
                let known = GetStatusForTxidsResult {
                    heard: Vec::new(),
                    name: "status".into(),
                    status: "success".into(),
                    error: None,
                    results: vec![TxStatusDetail::new(&p, "known", None)],
                };
                let knows = nobody_knows()
                    .get_status_for_txids_response(MockResponse::Success(known))
                    .get_merkle_path_response(MockResponse::Error(
                        MockErrorKind::ServiceError,
                        "no proof".into(),
                    ));
                serve(&store, knows.build());
                pass(&store, 60 * 24).await;
                MonitorStorage::un_fail(&store).await.unwrap();
            }
            Back::Sync => {
                tokio::time::sleep(Duration::from_millis(20)).await;
                seen(&other, &p).await;
                sync(&other, &store, &identity).await;
            }
        }
        assert_ne!(word(&store, &p).await, "failed", "{back:?}");
        let mut left = end_of(&store, &p).await;
        assert_eq!(left.detail("outputs"), closed, "{back:?}");
        assert!(left.detail("undone").is_string(), "{back:?}: {left:?}");
        left.end_detail = None;
        assert_eq!(left, End::default(), "{back:?}");
        if matches!(back, Back::Take) {
            not_yet_answered(&store, &p).await;
            abort(&w, &p).await;
            let end = end_of(&store, &p).await;
            assert_eq!((end.cause(), end.from()), ("abortedByUser", "sending"));
            assert!(end.detail("undone").is_null());
        }
    }
}

// ---- kept

/// The record is there after both purges a year on, and in the store opened
/// again from its file.
#[tokio::test]
async fn the_record_outlives_both_purges_and_a_reopening() {
    let mut line = line("sending", "unsent").await;
    line.ready(Road::Beaten).await;
    line.take(Road::Beaten).await.unwrap();
    let store = &line.store;
    pass(store, 60 * 24 * 365).await;
    let before = [
        end_of(store, &line.p).await,
        end_of(store, &line.c).await,
        end(store, line.u).await,
    ];
    assert_eq!(before[0].cause(), "rivalProven");
    purges(store, &line.root.public_key().to_hex()).await;

    let folder = tempfile::tempdir().unwrap();
    let file = folder.path().join("wallet.db");
    let file = file.to_str().unwrap();
    // `mode`: else the copy of a store in memory is in memory too.
    sqlx::query("VACUUM INTO ?")
        .bind(format!("file:{file}?mode=rwc"))
        .execute(store.writer())
        .await
        .unwrap();
    for _ in 0..2 {
        let again = StorageSqlx::open(file).await.unwrap();
        again.make_available().await.unwrap();
        let after = [
            end_of(&again, &line.p).await,
            end_of(&again, &line.c).await,
            end(&again, line.u).await,
        ];
        assert_eq!(after, before);
    }
}

/// The rows of the broadcast memory about `txid`.
async fn memory(store: &StorageSqlx, txid: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT provider || '=' || status FROM broadcast_seen WHERE txid = ? ORDER BY provider",
    )
    .bind(txid)
    .fetch_all(store.pool())
    .await
    .unwrap()
}

/// Those of them that say a node or a service has it.
async fn says_held(store: &StorageSqlx, txid: &str) -> Vec<String> {
    let mut rows = memory(store, txid).await;
    rows.retain(|row| {
        let word = row.rsplit('=').next().unwrap();
        ["handed", "accepted", "seen", "mined"].contains(&word)
    });
    rows
}

/// One service said it has the payment and then refused it, a second one has
/// it, and a block that held it left the chain. The proof of a rival ends it,
/// on whichever road comes to it first: from then on no row says that a node or
/// a service has it, and its person is told that it is over. The end and the
/// words are one write: where the words cannot go, nothing has ended. The road
/// of an older store's end is not here: that store wrote the end.
#[tokio::test]
async fn on_every_road_the_words_that_held_a_payment_go_when_it_ends() {
    let mut wrong = Vec::new();
    // Bytes that do not read have no rival, so the words hold them.
    let left_out = [Road::LeftByAnOlderStore, Road::Unreadable];
    for road in ROADS.into_iter().filter(|road| !left_out.contains(road)) {
        for cut in [false, true] {
            let mut line = line("sending", "unsent").await;
            line.ready(road).await;
            let (store, p) = (&line.store, line.p.as_str());
            for (by, word) in [
                ("a service", "seen"),
                ("a service", "rejected"),
                ("a second", "accepted"),
                ("replaced-block", "seen"),
            ] {
                store.record_broadcast_status(p, by, word).await.unwrap();
            }
            let held = [
                "a second=accepted",
                "kept:a service=seen",
                "replaced-block=seen",
            ];
            assert_eq!(says_held(store, p).await, held);
            rival_proven(store, p).await;
            if cut {
                let cut = "CREATE TRIGGER cut BEFORE DELETE ON broadcast_seen \
                           BEGIN SELECT RAISE(ABORT, 'cut'); END";
                sqlx::query(cut).execute(store.writer()).await.unwrap();
            }
            let done = line.take(road).await;
            let row = word(store, p).await;
            let left = says_held(store, p).await;
            let case = format!("{road:?}, cut {cut}: {done:?} {row} {left:?}");
            if cut {
                if row == "failed" || left != held {
                    wrong.push(case);
                }
                continue;
            }
            if done.is_err() || row != "failed" || !left.is_empty() {
                wrong.push(case);
            }
            if road == Road::HoldEnds {
                // A received one: the read of a payment sent has none of it.
                continue;
            }
            let auth = AuthId::with_user_id(line.root.public_key().to_hex(), 1);
            let read = store.sent_standing(&auth, p).await.unwrap().unwrap();
            let ended = matches!(&read.state, SentState::Ended(end) if end.beaten);
            if !ended || read.may != SentMay::PayAgain || read.because.is_some() {
                wrong.push(format!("{road:?}: {read:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A received payment its rival's proof ended, whose rival then left the chain, is
/// brought back by the unfail pass on the word that pass hears, and on no word
/// from before its end.
#[tokio::test]
async fn a_payment_brought_back_starts_with_the_words_it_then_hears() {
    let mut line = line("sending", "unsent").await;
    line.ready(Road::HoldEnds).await;
    let (store, p) = (&line.store, line.p.as_str());
    for word in ["seen", "rejected"] {
        let told = store.record_broadcast_status(p, "a service", word);
        told.await.unwrap();
    }
    let rival = rival_proven(store, p).await;
    line.take(Road::HoldEnds).await.unwrap();
    assert_eq!(word(store, p).await, "failed");
    assert!(store.demote_stale_proof(&rival).await.unwrap());
    serve(store, known(p));
    pass(store, 60 * 24).await;
    MonitorStorage::un_fail(store).await.unwrap();
    assert_eq!(word(store, p).await, "unproven");
    assert_eq!(memory(store, p).await, ["a service=rejected", "chain=seen"]);
}

/// The words are of the transaction, not of one row of it: where the payment's
/// own row ends and a received one of the same transaction stands, they stay
/// with that one, and go when it ends too.
#[tokio::test]
async fn the_words_stay_while_another_row_of_the_transaction_stands() {
    let (store, w, _) = funded(1).await;
    let p = pay(&w, 1000).await;
    let received = "INSERT INTO transactions (user_id, txid, raw_tx, status, reference, \
         is_outgoing, satoshis, version, lock_time, description, created_at, updated_at) \
         SELECT user_id, txid, raw_tx, 'sending', 'received', 0, 0, 1, 0, 'received', \
         created_at, updated_at FROM transactions WHERE txid = ?";
    sql(&store, received, &p).await;
    for word in ["seen", "rejected"] {
        let told = store.record_broadcast_status(&p, "a service", word);
        told.await.unwrap();
    }
    rival_proven(&store, &p).await;
    let own = "SELECT reference FROM transactions WHERE txid = ? AND is_outgoing = 1";
    let own: String = sqlx::query_scalar(own)
        .bind(&p)
        .fetch_one(store.pool())
        .await
        .unwrap();
    abort(&w, &own).await;
    let rows = "SELECT status FROM transactions WHERE txid = ? ORDER BY is_outgoing DESC";
    let rows: Vec<String> = sqlx::query_scalar(rows)
        .bind(&p)
        .fetch_all(store.pool())
        .await
        .unwrap();
    assert_eq!(rows, ["failed", "sending"]);
    assert_eq!(says_held(&store, &p).await, ["kept:a service=seen"]);
    WalletStorageWriter::mark_internalized_tx_failed(&store, &p)
        .await
        .unwrap();
    assert_eq!(memory(&store, &p).await, ["a service=rejected"]);
}

/// The last offer of a received payment that no source knows was made. Beside
/// a word kept of a service that had it, its hold does not end: it stays, with
/// the word. Where no service ever said so, it ends.
#[tokio::test]
async fn a_kept_word_keeps_the_hold_of_a_received_payment() {
    for first in [None, Some("accepted"), Some("seen")] {
        let mut line = line("failed", "invalid").await;
        line.ready(Road::HoldEnds).await;
        let (store, p) = (&line.store, line.p.as_str());
        for word in first.into_iter().chain(["rejected"]) {
            let told = store.record_broadcast_status(p, "a service", word);
            told.await.unwrap();
        }
        let before = memory(store, p).await;
        line.take(Road::HoldEnds).await.unwrap();
        let read = (word(store, p).await, request(store, p).await.unwrap());
        let read = (read.0.as_str(), read.1.as_str());
        match first {
            None => assert_eq!(read, ("failed", "invalid")),
            Some(first) => {
                assert_eq!(read, ("sending", "unsent"), "{first}");
                assert_eq!(memory(store, p).await, before, "{first}");
                let kept = format!("kept:a service={first}");
                assert_eq!(says_held(store, p).await, [kept]);
            }
        }
    }
}

/// A received row of the payment `txid` stands beside the wallet's own, with a
/// coin of its own: the payment's change, as a payer's would be stored.
async fn received_beside(store: &StorageSqlx, txid: &str) {
    let row = "INSERT INTO transactions (user_id, txid, raw_tx, status, reference, \
         is_outgoing, satoshis, version, lock_time, description, created_at, updated_at) \
         SELECT user_id, txid, raw_tx, 'sending', 'received', 0, 0, 1, 0, 'received', \
         created_at, updated_at FROM transactions WHERE txid = ?";
    sql(store, row, txid).await;
    let coin = "INSERT INTO outputs (user_id, transaction_id, basket_id, spendable, change, \
         vout, satoshis, provided_by, purpose, type, txid, locking_script, \
         derivation_prefix, derivation_suffix) \
         SELECT o.user_id, t.transaction_id, o.basket_id, 1, 1, o.vout, o.satoshis, \
         'storage', 'receive', o.type, o.txid, o.locking_script, \
         o.derivation_prefix, o.derivation_suffix \
         FROM outputs o JOIN transactions t ON t.txid = o.txid AND t.reference = 'received' \
         WHERE o.txid = ? AND o.change = 1 AND o.transaction_id <> t.transaction_id";
    sql(store, coin, txid).await;
}

/// The words of every row of `txid`, the wallet's own first, and its request's.
async fn rows_and_request(store: &StorageSqlx, txid: &str) -> Vec<String> {
    let rows = "SELECT status FROM transactions WHERE txid = ? ORDER BY is_outgoing DESC";
    let rows = sqlx::query_scalar(rows).bind(txid).fetch_all(store.pool());
    let mut rows: Vec<String> = rows.await.unwrap();
    rows.push(request(store, txid).await.unwrap());
    rows
}

/// A payment the wallet posted, beaten at the depth, is aborted while a received
/// row of the same transaction stands. That row keeps the node's word; once the rival's proof is taken back it stands on that word and is
/// counted.
#[tokio::test]
async fn the_abort_of_a_posted_payment_leaves_a_standing_row_its_words() {
    let (store, w, _) = funded(1).await;
    let p = pay(&w, 1000).await;
    set_words(&store, &p, "sending", "unsent").await;
    received_beside(&store, &p).await;
    let taken = "UPDATE transactions SET status = 'unproven' \
                 WHERE txid = ? AND reference = 'received'";
    sql(&store, taken, &p).await;
    for word in ["seen", "rejected"] {
        let told = store.record_broadcast_status(&p, "a service", word);
        told.await.unwrap();
    }
    let words = memory(&store, &p).await;
    assert_eq!(words, ["a service=rejected", "kept:a service=seen"]);
    let rival = rival_proven(&store, &p).await;
    try_abort(&w, &p).await.unwrap();
    assert_eq!(
        rows_and_request(&store, &p).await,
        ["failed", "unproven", "invalid"]
    );
    assert_eq!(memory(&store, &p).await, words);

    let auth = AuthId::with_user_id(w.identity_key(), 1);
    assert!(store.demote_stale_proof(&rival).await.unwrap());
    let read = store.received_standing(&auth, &p).await.unwrap().unwrap();
    assert_eq!(
        format!("{:?} on {:?}", read.state, read.word),
        "Taken on Node"
    );
    assert_eq!(w.balance().await.unwrap().total, 8477);
    assert_eq!(
        rows_and_request(&store, &p).await,
        ["failed", "unproven", "invalid"]
    );
}

/// A sync brings a payment `failed`, and nothing of what is built on it here,
/// which has one row that ended before and one a service holds: that one keeps
/// its words.
#[tokio::test]
async fn the_words_of_a_held_row_stay_when_a_sync_ends_what_it_is_built_on() {
    let mut line = line("sending", "unsent").await;
    line.ready(Road::Sync).await;
    let (store, p, c) = (&line.store, line.p.as_str(), line.c.as_str());
    received_beside(store, c).await;
    let own = "UPDATE transactions SET status = 'failed' WHERE txid = ? AND is_outgoing = 1";
    sql(store, own, c).await;
    for word in ["seen", "rejected"] {
        let told = store.record_broadcast_status(c, "a service", word);
        told.await.unwrap();
    }
    let words = memory(store, c).await;
    assert_eq!(words, ["a service=rejected", "kept:a service=seen"]);

    let other = line.other.as_ref().unwrap();
    let names = "provenTx outputBasket transaction output provenTxReq";
    let offsets = names.split_whitespace().map(|name| SyncOffset {
        name: name.into(),
        offset: 0,
    });
    let args = RequestSyncChunkArgs {
        from_storage_identity_key: other.storage_identity_key().to_string(),
        to_storage_identity_key: store.storage_identity_key().to_string(),
        identity_key: line.root.public_key().to_hex(),
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1000,
        offsets: offsets.collect(),
    };
    let mut chunk = other.get_sync_chunk(args.clone()).await.unwrap();
    let brought = chunk.transactions.as_mut().unwrap();
    brought.retain(|tx| tx.txid.as_deref() == Some(p));
    assert_eq!(brought.len(), 1);
    chunk.outputs = None;
    chunk.proven_tx_reqs = None;
    store.process_sync_chunk(args, chunk).await.unwrap();

    assert_eq!(word(store, p).await, "failed");
    assert_eq!(
        rows_and_request(store, c).await,
        ["failed", "sending", "unsent"]
    );
    assert_eq!(memory(store, c).await, words);
}

/// A broadcaster refuses a payment whose one row was never sent: the refusal
/// ends no row, and the words stay with the one that stands.
#[tokio::test]
async fn a_refusal_that_ends_no_row_leaves_the_words() {
    let (store, w, _) = funded(1).await;
    let p = pay(&w, 1000).await;
    for word in ["seen", "rejected"] {
        let told = store.record_broadcast_status(&p, "a service", word);
        told.await.unwrap();
    }
    let words = memory(&store, &p).await;
    rival_proven(&store, &p).await;
    let told = MonitorStorage::mark_transaction_rejected(&store, &p, false).await;
    assert!(told.unwrap());
    assert_eq!(word(&store, &p).await, "nosend");
    assert_eq!(memory(&store, &p).await, words);
}

/// A node's word is pushed right behind the abort, ahead of whatever the abort
/// does after its commit: it brings the payment back, and it stays on record.
#[tokio::test]
async fn a_word_pushed_right_behind_the_abort_stays() {
    let (store, w, _) = funded(1).await;
    let p = pay(&w, 1000).await;
    set_words(&store, &p, "sending", "unsent").await;
    let auth = AuthId::with_user_id(w.identity_key(), 1);
    // The writer is one connection and serves in turn: the abort first, the
    // push next, and any other write of the abort's after both.
    let held = store.write_tx().await.unwrap();
    let args = AbortActionArgs {
        reference: p.clone(),
    };
    let (aborted, pushed, ()) = tokio::join!(
        biased;
        store.abort_action(&auth, args),
        MonitorStorage::mark_transaction_seen_on_network_by(&store, &p, "a second"),
        async {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            held.rollback().await.unwrap();
        },
    );
    assert!(aborted.unwrap().aborted && pushed.unwrap());
    assert_eq!(rows_and_request(&store, &p).await, ["unproven", "unmined"]);
    assert_eq!(says_held(&store, &p).await, ["a second=seen"]);
}

/// A payment had a checked proof and its block left; a service then says that it
/// is mined, and the checked proof of a rival ends it. What each reader answers
/// of it once it has ended, and once the rival's block has left too and a source
/// knows it again: the same as of one no service ever called mined.
///
/// The scenes run beside each other on this one thread, each over a store of its
/// own, so the unfail pass's pause between two questions is waited out once.
#[tokio::test]
async fn what_a_mined_word_leaves_of_an_ended_payment() {
    let roads = [
        (Road::AbortSending, false),
        (Road::Beaten, false),
        (Road::Retire, false),
        (Road::Poisoned, false),
        (Road::Rejected, false),
        (Road::InvalidWord, false),
        (Road::Sync, false),
        (Road::Beaten, true),
        (Road::HoldEnds, true),
        (Road::Internalized, true),
    ];
    let scenes = roads.iter().flat_map(|&(road, received)| {
        // Boxed: a scene is a large future.
        [None, Some("mined")].map(|says| Box::pin(ended_and_back(road, received, says)))
    });
    let read = futures::future::join_all(scenes).await;
    let mut wrong: Vec<String> = Vec::new();
    for ((road, received), read) in roads.iter().zip(read.chunks(2)) {
        for (without, with) in read[0].iter().zip(&read[1]) {
            println!("{road:?} received {received}\n  without: {without}\n  mined:   {with}");
        }
        wrong.extend((read[0] != read[1]).then(|| format!("{road:?} {received}")));
    }
    assert!(wrong.is_empty(), "a mined word is read on: {wrong:?}");
}

/// What is read of a payment that ends by `road`, a service having said `says`
/// of it: ended, brought back, and two days on.
async fn ended_and_back(road: Road, received: bool, says: Option<&str>) -> Vec<String> {
    let mut told_of = Vec::new();
    let mut line = line("failed", "invalid").await;
    let p = line.p.clone();
    mined(&line.store, &p).await;
    assert!(line.store.demote_stale_proof(&p).await.unwrap());
    set_words(&line.store, &p, "sending", "unsent").await;
    if received {
        let row = "UPDATE transactions SET is_outgoing = 0 WHERE txid = ?";
        sql(&line.store, row, &p).await;
    }
    line.ready(road).await;
    let store = &line.store;
    if let Some(says) = says {
        let told = store.record_broadcast_status(&p, "a service", says);
        told.await.unwrap();
    }
    let rival = rival_proven(store, &p).await;
    let done = line.take(road).await;
    done.unwrap();
    let auth = AuthId::with_user_id(line.root.public_key().to_hex(), 1);
    for step in ["ended", "brought back"] {
        if step == "brought back" {
            store.demote_stale_proof(&rival).await.unwrap();
            serve(store, known(&p));
            pass(store, 60 * 24).await;
            MonitorStorage::un_fail(store).await.unwrap();
        }
        let rows = rows_and_request(store, &p).await;
        let any = store.broadcast_seen_any(std::slice::from_ref(&p)).await;
        // Brought back, the service's own refusal has the payment sent
        // to it whole, whatever another says.
        let left_out = store.broadcast_seen_for("a service", std::slice::from_ref(&p));
        let left_out = match step {
            "ended" => left_out.await.unwrap().len(),
            _ => 0,
        };
        let standing = if received {
            let read = store.received_standing(&auth, &p).await.unwrap().unwrap();
            format!("{:?} on {:?}", read.state, read.word)
        } else {
            let read = store.sent_standing(&auth, &p).await.unwrap().unwrap();
            let ended = matches!(read.state, SentState::Ended(_));
            format!("ended {ended} {:?} {:?}", read.may, read.because)
        };
        told_of.push(format!(
            "{step}: {rows:?} held {} left out of a send {left_out}; \
             balance {}, offered {}; {standing}",
            any.unwrap().len(),
            line.w.balance().await.unwrap().total,
            offered(store, &line.w, &p).await,
        ));
    }
    // Two days on no source knows it.
    serve(store, absent(&p));
    pass(store, 60 * 48).await;
    let services = Arc::new(absent(&p));
    store.set_services(services.clone());
    let gate = store.set_max_acceptable_proof_height(800_001);
    gate.await.unwrap();
    let asked = MonitorStorage::synchronize_transaction_statuses(store).await;
    asked.unwrap();
    told_of.push(format!(
        "two days on: asked {} posted {}",
        (services.call_history().iter())
            .filter(|c| c.method == "get_status_for_txids" && c.args[0].contains(&p))
            .count(),
        services.call_count("post_beef"),
    ));
    if !received {
        told_of.push(format!("abort: {:?}", try_abort(&line.w, &p).await));
    }
    told_of
}

/// Every status source knows `txid`, and none has a proof of it.
fn known(txid: &str) -> MockWalletServices {
    answered(txid, "known")
}

/// Every status source answers `word` of `txid`, and none has a proof of it.
fn answered(txid: &str, word: &str) -> MockWalletServices {
    let known = GetStatusForTxidsResult {
        heard: Vec::new(),
        name: "status".into(),
        status: "success".into(),
        error: None,
        results: vec![TxStatusDetail::new(txid, word, None)],
    };
    nobody_knows()
        .get_status_for_txids_response(MockResponse::Success(known))
        .get_merkle_path_response(MockResponse::Error(
            MockErrorKind::ServiceError,
            "no proof".into(),
        ))
        .build()
}

/// An abort beside a received row of the same transaction that stands, with no
/// service's word: the request ends, since nothing may post the transaction
/// again (where the standing row's bytes are held, the abort's coin is closed
/// again as spent by that row). The standing row waits, and
/// the transaction is still asked about: a source that knows it brings both
/// rows back.
#[tokio::test]
async fn an_abort_beside_a_standing_row_posts_nothing_and_still_asks() {
    let (store, w, _) = funded(1).await;
    let p = pay(&w, 1000).await;
    set_words(&store, &p, "sending", "unsent").await;
    received_beside(&store, &p).await;
    try_abort(&w, &p).await.unwrap();
    for word in ["unknown", "known"] {
        assert_eq!(
            rows_and_request(&store, &p).await,
            ["failed", "sending", "invalid"]
        );
        MonitorStorage::review_status(&store).await.unwrap();
        pass(&store, 60 * 48).await;
        let services = Arc::new(answered(&p, word));
        store.set_services(services.clone());
        let send = store.send_waiting_transactions(Duration::from_secs(1));
        send.await.unwrap();
        store.synchronize_transaction_statuses().await.unwrap();
        MonitorStorage::un_fail(&store).await.unwrap();
        assert_eq!(services.call_count("post_beef"), 0, "{word}");
        assert!(services.call_count("get_status_for_txids") > 0, "{word}");
    }
    assert_eq!(
        rows_and_request(&store, &p).await,
        ["unproven", "unproven", "unmined"]
    );
}
