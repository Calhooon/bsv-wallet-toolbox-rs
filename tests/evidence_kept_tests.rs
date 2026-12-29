//! What a purge leaves of a payment: its signed bytes, its bundle, what was
//! said of it, and why it ended. The Monitor's purge and the user's own, in
//! both orders.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/end_roads.rs"]
mod end_roads;
#[path = "common/standing.rs"]
mod standing;

use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::GetStatusForTxidsResult;
use bsv_wallet_toolbox_rs::storage::PurgeParams;
use bsv_wallet_toolbox_rs::{AuthId, MonitorStorage, StorageSqlx, WalletStorageWriter};
use end_roads::*;
use standing::*;

const YEAR: i64 = 60 * 24 * 365;

/// Which purge runs first.
#[derive(Debug, Clone, Copy)]
enum First {
    Monitors,
    Users,
}

const ORDERS: [First; 2] = [First::Monitors, First::Users];

fn params(max_age_days: u32) -> PurgeParams {
    PurgeParams {
        max_age_days,
        purge_completed: true,
        purge_failed: true,
    }
}

async fn monitors(store: &StorageSqlx, days: u32) {
    MonitorStorage::purge_data(store, params(days))
        .await
        .unwrap();
}

async fn users(store: &StorageSqlx, days: u32) {
    let (id, identity): (i64, String) = sqlx::query_as("SELECT user_id, identity_key FROM users")
        .fetch_one(store.pool())
        .await
        .unwrap();
    let user = AuthId::with_user_id(identity, id);
    WalletStorageWriter::purge_data(store, &user, params(days))
        .await
        .unwrap();
}

/// Both purges of what is over `days` old.
async fn purges(store: &StorageSqlx, first: First, days: u32) {
    // A purge of what is over 0 days old leaves what was stamped just now.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    match first {
        First::Monitors => {
            monitors(store, days).await;
            users(store, days).await;
        }
        First::Users => {
            users(store, days).await;
            monitors(store, days).await;
        }
    }
}

// ---- a request stays as long as an ended row of its transaction does

/// Services by which no source knows any transaction or holds a proof.
fn knows_nothing() -> MockWalletServices {
    nobody_knows()
        .get_merkle_path_response(MockResponse::Error(
            MockErrorKind::ServiceError,
            "no proof".into(),
        ))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            name: "status".into(),
            status: "success".into(),
            error: None,
            results: Vec::new(),
            heard: Vec::new(),
        }))
        .build()
}

/// How the payment ended.
#[derive(Debug, Clone, Copy)]
enum Ended {
    Aborted,
    Beaten,
    ReceivedAndLost,
}

/// A store with one payment that ended so, and its txid.
async fn ended(how: Ended) -> (StorageSqlx, String) {
    match how {
        Ended::Aborted | Ended::Beaten => {
            let road = match how {
                Ended::Aborted => Road::AbortSending,
                _ => Road::Beaten,
            };
            let mut line = line("sending", "unsent").await;
            line.ready(road).await;
            line.take(road).await.unwrap();
            (line.store, line.p)
        }
        Ended::ReceivedAndLost => received_and_lost().await,
    }
}

/// What the request holds: its word, the bytes, the bundle, the history.
type Held = (String, Vec<u8>, Option<Vec<u8>>, serde_json::Value);

async fn held(store: &StorageSqlx, txid: &str) -> Option<Held> {
    let row: Option<(String, Vec<u8>, Option<Vec<u8>>, String)> = sqlx::query_as(
        "SELECT status, raw_tx, input_beef, history FROM proven_tx_reqs WHERE txid = ?",
    )
    .bind(txid)
    .fetch_optional(store.pool())
    .await
    .unwrap();
    row.map(|(word, raw, bundle, history)| {
        (word, raw, bundle, serde_json::from_str(&history).unwrap())
    })
}

/// A year on, with the unfail pass run or not: the request of an ended
/// payment is there after both purges, whatever its word, with all it held.
#[tokio::test]
async fn both_purges_leave_the_request_of_an_ended_payment_whole() {
    let mut lost = Vec::new();
    for how in [Ended::Aborted, Ended::Beaten, Ended::ReceivedAndLost] {
        for word in [
            "as it ended",
            "failed",
            "invalid",
            "doubleSpend",
            "completed",
        ] {
            for (first, unfail) in [
                (First::Monitors, false),
                (First::Users, false),
                (First::Monitors, true),
            ] {
                let (store, txid) = ended(how).await;
                assert_eq!(standing::word(&store, &txid).await, "failed", "{how:?}");
                let posts = "UPDATE proven_tx_reqs SET history = json_set(history, '$.posts', \
                     json('{\"words\":{\"arc\":{\"status\":\"refused\"}}}')) WHERE txid = ?";
                sql(&store, posts, &txid).await;
                if word != "as it ended" {
                    sqlx::query("UPDATE proven_tx_reqs SET status = ? WHERE txid = ?")
                        .bind(word)
                        .bind(&txid)
                        .execute(store.writer())
                        .await
                        .unwrap();
                }
                pass(&store, YEAR).await;
                let before = held(&store, &txid).await.unwrap();
                assert!(before.2.is_some(), "{how:?}: a bundle");
                if unfail {
                    serve(&store, knows_nothing());
                    MonitorStorage::un_fail(&store).await.unwrap();
                    pass(&store, YEAR).await;
                }
                purges(&store, first, 30).await;
                let cell = format!("{how:?}, {word}, {first:?} first, unfail {unfail}");
                match held(&store, &txid).await {
                    None => lost.push(cell),
                    Some(after) => {
                        assert_eq!((&after.0, &after.1), (&before.0, &before.1), "{cell}");
                        assert_eq!(after.2, before.2, "{cell}");
                        for key in ["posts", "abort"] {
                            assert_eq!(after.3.get(key), before.3.get(key), "{cell}: {key}");
                        }
                        let notes = |of: &Held| of.3["notes"].as_array().cloned();
                        let (was, is) = (notes(&before).unwrap_or_default(), notes(&after));
                        let is = is.unwrap_or_default();
                        assert_eq!(is[..was.len()], was, "{cell}: the notes");
                    }
                }
            }
        }
    }
    assert!(lost.is_empty(), "requests deleted:\n{}", lost.join("\n"));
}
