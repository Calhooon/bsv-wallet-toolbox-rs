//! What the re-post loop (`send_waiting_transactions`) writes over a word
//! another write set: a request retired after the loop picked it is not
//! posted and keeps its word; a take moves a row the store ended or proved
//! only where the take recovers it (`held_answer_abort_take_tests.rs`), it
//! reopens no ended request but, on a node's word, a received payment's, which
//! comes back whole; and the caller is told what the row reads.
//! Real SQLite, mock services; nothing is sent.

#![cfg(feature = "sqlite")]

#[path = "common/abort_take.rs"]
mod abort_take;
#[path = "common/internalize_payment.rs"]
mod common;

use std::sync::Arc;
use std::time::Duration;

use abort_take::{seed, AbortsInFlight, Cause, Fixture, Headers};
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{TakenBy, TxStatusDetail};
use bsv_wallet_toolbox_rs::{
    GetStatusForTxidsResult, MonitorStorage, PostBeefResult, StorageSqlx, WalletStorageProvider,
    WalletStorageWriter,
};

/// The road a take reaches the loop by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Road {
    /// The post accepted by name, on a node's word.
    Accepted,
    /// The same on a broadcaster's receipt of the bytes.
    Receipt,
    /// An orphan word, and a status source that holds the transaction.
    Orphan,
    /// A refusal, and a status source that holds the transaction.
    Refused,
}

const ROADS: [Road; 4] = [Road::Accepted, Road::Receipt, Road::Orphan, Road::Refused];

fn answer(road: Road, txids: &[String]) -> PostBeefResult {
    let mut result = common::accepted(&txids[0]);
    result.name = "arcade".to_string();
    result.txid_results = txids
        .iter()
        .map(|t| common::accepted(t).txid_results.remove(0))
        .collect();
    if road == Road::Receipt {
        for entry in &mut result.txid_results {
            entry.taken_by = TakenBy::Broadcaster;
        }
    } else if road != Road::Accepted {
        result.status = "error".to_string();
        for entry in &mut result.txid_results {
            entry.status = if road == Road::Refused {
                "465"
            } else {
                "error"
            }
            .to_string();
            entry.orphan_mempool = road == Road::Orphan;
        }
    }
    result
}

/// A store with `count` actions `sending`, their requests `sending`, the
/// earlier ones older; services answering every post by `road`.
async fn scene(road: Road, count: usize) -> (Vec<Arc<Fixture>>, Arc<AbortsInFlight>) {
    let store = StorageSqlx::in_memory().await.unwrap();
    store
        .migrate("send-waiting-guard", &"1".repeat(64))
        .await
        .unwrap();
    store.make_available().await.unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    let mut fixtures = Vec::new();
    for place in 0..count {
        let key = PrivateKey::random().public_key();
        let parts = common::beef_paying_parts(
            LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap(),
        );
        let fixture = seed(&store, &parts, Cause::AbortFree).await;
        let age = i64::try_from(count - place).unwrap() * 3;
        sqlx::query("UPDATE proven_tx_reqs SET updated_at = ? WHERE txid = ?")
            .bind(chrono::Utc::now() - chrono::Duration::hours(age))
            .bind(&fixture.txid)
            .execute(store.writer())
            .await
            .unwrap();
        fixtures.push(Arc::new(fixture));
    }
    let txids: Vec<String> = fixtures.iter().map(|f| f.txid.clone()).collect();
    let inner = MockWalletServices::builder()
        .post_beef_response(MockResponse::Success(vec![answer(road, &txids)]))
        .get_status_for_txids_response(MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "status".to_string(),
            status: "success".to_string(),
            error: None,
            results: txids
                .iter()
                .map(|t| TxStatusDetail::new(t.clone(), "known", None))
                .collect(),
        }))
        .build();
    let services = Arc::new(AbortsInFlight::new(inner));
    store.set_services(services.clone());
    (fixtures, services)
}

async fn set(f: &Fixture, row: Option<(&str, bool)>, request: &str) {
    if let Some((word, outgoing)) = row {
        sqlx::query("UPDATE transactions SET status = ?, is_outgoing = ? WHERE txid = ?")
            .bind(word)
            .bind(outgoing)
            .bind(&f.txid)
            .execute(f.store.writer())
            .await
            .unwrap();
    }
    sqlx::query("UPDATE proven_tx_reqs SET status = ? WHERE txid = ?")
        .bind(request)
        .bind(&f.txid)
        .execute(f.store.writer())
        .await
        .unwrap();
}

/// The row's word and the request's.
async fn words(f: &Fixture) -> (String, String) {
    let read = |sql: &'static str| sqlx::query_scalar(sql).bind(&f.txid);
    (
        read("SELECT status FROM transactions WHERE txid = ?")
            .fetch_one(f.store.pool())
            .await
            .unwrap(),
        read("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .fetch_one(f.store.pool())
            .await
            .unwrap(),
    )
}

/// One pass of the loop: each posted txid's word, as the caller hears it.
async fn pass(store: &StorageSqlx) -> Vec<(String, String)> {
    store
        .send_waiting_transactions(Duration::ZERO)
        .await
        .unwrap()
        .expect("a request was due")
        .send_with_results
        .unwrap()
        .into_iter()
        .map(|r| (r.txid, r.status))
        .collect()
}

/// (a) A request retired after the loop picked it and ahead of its turn is
/// not posted, not reported, and keeps its word, as its row does.
#[tokio::test]
async fn a_request_retired_ahead_of_its_turn_is_not_posted() {
    for word in ["invalid", "doubleSpend", "completed"] {
        let (fixtures, services) = scene(Road::Accepted, 2).await;
        let (kept, retired) = (fixtures[0].clone(), fixtures[1].clone());
        let row = if word == "completed" { word } else { "failed" };
        let landing = retired.clone();
        *services.during.lock().await = Some(Box::pin(async move {
            set(&landing, Some((row, true)), word).await;
        }));
        let heard = pass(&kept.store).await;
        assert_eq!(*services.posted.lock().unwrap(), vec![kept.txid.clone()]);
        assert_eq!(heard, vec![(kept.txid.clone(), "unproven".to_string())]);
        assert_eq!(words(&retired).await, (row.to_string(), word.to_string()));
    }
}

/// (b) A request still waiting beside a row already ended or proved, every
/// road of a take: the row keeps its word and the caller hears that word.
#[tokio::test]
async fn a_take_beside_an_ended_or_proved_row_leaves_it_and_says_so() {
    for road in ROADS {
        for request in ["unsent", "sending"] {
            // The outgoing `failed` row's inputs are still locked by it.
            for row in [("failed", true), ("failed", false), ("completed", true)] {
                let cell = format!("{road:?} {request} {row:?}");
                let (fixtures, _services) = scene(road, 1).await;
                let f = &fixtures[0];
                set(f, Some(row), request).await;
                let heard = pass(&f.store).await;
                assert_eq!(words(f).await.0, row.0, "{cell}");
                assert_eq!(heard, vec![(f.txid.clone(), row.0.to_string())], "{cell}");
            }
        }
    }
}

/// (b) The same row ended during the post, its request with it: the take
/// reopens no ended request, a received payment's on a broadcaster's receipt
/// among them; on a node's word that one comes back with its row, as no checked
/// proof has beaten it.
#[tokio::test]
async fn a_take_reopens_no_request_ended_during_the_post() {
    for road in ROADS {
        for (row, request) in [
            (("failed", false), "invalid"),
            (("failed", false), "doubleSpend"),
            (("failed", true), "invalid"),
            (("completed", true), "invalid"),
            (("completed", true), "completed"),
        ] {
            let cell = format!("{road:?} {row:?} {request}");
            let (fixtures, services) = scene(road, 1).await;
            let f = fixtures[0].clone();
            let landing = f.clone();
            *services.during.lock().await = Some(Box::pin(async move {
                set(&landing, Some(row), request).await;
            }));
            let heard = pass(&f.store).await;
            let (row, request) = match row {
                ("failed", false) if road != Road::Receipt => ("unproven", "unmined"),
                (word, _) => (word, request),
            };
            assert_eq!(
                words(&f).await,
                (row.to_string(), request.to_string()),
                "{cell}"
            );
            assert_eq!(heard, vec![(f.txid.clone(), row.to_string())], "{cell}");
        }
    }
}
