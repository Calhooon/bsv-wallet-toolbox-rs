//! What the schedule of offers (#943) keeps on a request two users share:
//! one user's post does not move it, and it starts again where the request
//! does.
#![cfg(feature = "sqlite")]

#[path = "common/two_users.rs"]
mod two_users;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::wallet::AbortActionArgs;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::GetStatusForTxidsResult;
use bsv_wallet_toolbox_rs::services::TxStatusDetail;
use bsv_wallet_toolbox_rs::storage::*;
use two_users::{raw, Fixture, Tx};

/// Five posts a broadcaster answered and none took, the last at noon.
const OFFERS: &str =
    r#"{"offers":{"posts":5,"lastAt":"2026-12-01T12:00:00Z","triedAt":"2026-12-01T12:00:00Z"}}"#;

/// Services whose one status source answers `status` for `t`.
fn answering(t: &Tx, status: &str) -> Arc<MockWalletServices> {
    let answer = MockResponse::Success(GetStatusForTxidsResult {
        name: "a-source".into(),
        status: "success".into(),
        error: None,
        results: vec![TxStatusDetail {
            txid: t.0.clone(),
            status: status.into(),
            ..Default::default()
        }],
    });
    let services = MockWalletServices::builder().get_status_for_txids_response(answer);
    Arc::new(services.build())
}

impl Fixture {
    /// A's row of a payment and B's, beside a request that was offered.
    async fn offered(&self, ours: &str, theirs: &str, word: &str) -> Tx {
        let t = raw(Some(&self.coin_a.0), 0x71, 5_000);
        let a = self.tx(self.a, &t, ours, "a-payment", true).await;
        let b = self.tx(self.b, &t, theirs, "b-payment", true).await;
        self.req(&t, word, &[a, b], 1).await;
        ::sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
            .bind(OFFERS)
            .bind(&t.0)
            .execute(self.store.writer())
            .await
            .unwrap();
        let services = Arc::new(MockWalletServices::builder().build());
        self.store.set_services(services);
        t
    }

    /// The request's word, and what its history keeps of its offers.
    async fn kept(&self, t: &Tx) -> (String, serde_json::Value) {
        let (word, mut history) = self.request_history(t).await;
        (word, history["offers"].take())
    }

    /// The request's word and its history.
    async fn request_history(&self, t: &Tx) -> (String, serde_json::Value) {
        let (word, history): (String, String) =
            ::sqlx::query_as("SELECT status, history FROM proven_tx_reqs WHERE txid = ?")
                .bind(&t.0)
                .fetch_one(self.store.pool())
                .await
                .unwrap();
        (word, serde_json::from_str(&history).unwrap())
    }
}

/// A's post is refused while B's payment waits on the request: a note there,
/// and B's next offer comes when it would have.
#[tokio::test]
async fn a_refused_post_leaves_the_other_users_offers() {
    let f = Fixture::new().await;
    let t = f.offered("sending", "sending", "unsent").await;
    let refused = BroadcastOutcome::InvalidTx {
        details: vec!["arcade: 465 fee too low".into()],
    };
    f.store
        .update_transaction_status_after_broadcast(&f.auth_a(), &t.0, &refused)
        .await
        .unwrap();
    let before: serde_json::Value = serde_json::from_str(OFFERS).unwrap();
    let kept = f.kept(&t).await;
    assert_eq!(kept, ("unsent".to_string(), before["offers"].clone()));
}

/// A request kept from sending has left the schedule, and one made to send
/// again starts it at nothing.
#[tokio::test]
async fn a_request_that_stops_or_starts_again_keeps_no_offers() {
    let nothing = serde_json::Value::Null;

    let f = Fixture::new().await;
    let t = f.offered("sending", "nosend", "unsent").await;
    let reference = "a-payment".to_string();
    let abort = AbortActionArgs { reference };
    let gone = f.store.abort_action(&f.auth_a(), abort).await;
    assert!(gone.unwrap().aborted);
    assert_eq!(f.kept(&t).await, ("nosend".to_string(), nothing.clone()));

    let f = Fixture::new().await;
    let t = f.offered("sending", "nosend", "invalid").await;
    // A success that names no taker: the request is one to send.
    f.store
        .update_transaction_status_after_broadcast(&f.auth_a(), &t.0, &BroadcastOutcome::Success)
        .await
        .unwrap();
    assert_eq!(f.kept(&t).await, ("unsent".to_string(), nothing));
}

/// Nine posts a broadcaster answered and none took: a received payment ends.
const ALL_MADE: &str =
    r#"{"offers":{"posts":9,"lastAt":"2026-12-01T12:00:00Z","triedAt":"2026-12-01T12:00:00Z"}}"#;

impl Fixture {
    /// A payment received by each of `users`, every offer made; no source
    /// knows it.
    async fn held(&self, users: &[i64]) -> (Tx, Vec<i64>) {
        let t = raw(None, 0x72, 5_000);
        let mut rows = Vec::new();
        for user in users {
            let reference = format!("received-{user}");
            rows.push(self.tx(*user, &t, "sending", &reference, false).await);
        }
        self.req(&t, "unsent", &rows, 1).await;
        ::sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
            .bind(ALL_MADE)
            .bind(&t.0)
            .execute(self.store.writer())
            .await
            .unwrap();
        self.store.set_services(answering(&t, "unknown"));
        (t, rows)
    }

    /// A's post succeeded, and names no broadcaster.
    async fn bare_success(&self, t: &Tx) {
        let (caller, success) = (self.auth_a(), BroadcastOutcome::Success);
        let store = &self.store;
        let heard = store.update_transaction_status_after_broadcast(&caller, &t.0, &success);
        heard.await.unwrap();
    }

    async fn send_waiting(&self) {
        let sent = self.store.send_waiting_transactions(Duration::ZERO).await;
        sent.unwrap();
    }

    async fn words(&self, rows: &[i64]) -> Vec<String> {
        let mut words = Vec::new();
        for row in rows {
            words.push(self.word(*row).await);
        }
        words
    }
}

/// A received payment of one user after a success that names no broadcaster:
/// it left the schedule of offers, so no pass ends the request beside a
/// transaction that reads `unproven`.
#[tokio::test]
async fn a_bare_success_takes_a_received_payment_off_the_offers() {
    let f = Fixture::new().await;
    let (t, rows) = f.held(&[f.a]).await;
    f.bare_success(&t).await;
    f.send_waiting().await;
    assert_eq!(f.words(&rows).await, ["unproven"]);
    let off = ("unmined".to_string(), serde_json::Value::Null);
    assert_eq!(f.kept(&t).await, off);
}

/// A request's history with a take on it, by a broadcaster that has pushed its
/// word since, and the first block after it.
const TAKEN: &str =
    r#"{"reasks":{"reasks":3,"from":899000},"lastTake":{"by":["arc"],"pushedBy":"arc"}}"#;

/// One user's success that names no broadcaster asks no status source, and
/// writes the same whether one holds the transaction or not: the request
/// `unmined`, a last take that names nobody, and the blocks counted anew.
#[tokio::test]
async fn a_bare_success_of_one_user_asks_no_source() {
    let mut wrong = Vec::new();
    for row in ["sending", "unproven", "nosend", "failed", "completed"] {
        for request in ["unsent", "sending", "invalid", "unmined", "unknown"] {
            for source in ["known", "mined", "unknown"] {
                let f = Fixture::new().await;
                let t = raw(None, 0x73, 5_000);
                let ours = f.tx(f.a, &t, row, "a-payment", false).await;
                f.req(&t, request, &[ours], 1).await;
                ::sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
                    .bind(TAKEN)
                    .bind(&t.0)
                    .execute(f.store.writer())
                    .await
                    .unwrap();
                let services = answering(&t, source);
                f.store.set_services(services.clone());
                f.bare_success(&t).await;

                // A payment already waiting for its proof keeps its re-asks.
                let history = if matches!(request, "unmined" | "unknown") {
                    serde_json::json!({ "reasks": { "reasks": 3 }, "lastTake": { "by": [] } })
                } else {
                    serde_json::json!({ "lastTake": { "by": [] } })
                };
                let ours = match f.word(ours).await {
                    word if matches!(row, "failed" | "completed") => word == row,
                    word => word == "unproven",
                };
                let reads = services.call_count("get_status_for_txids");
                let kept = f.request_history(&t).await;
                if !ours || reads != 0 || kept != ("unmined".to_string(), history) {
                    wrong.push(format!(
                        "{row}, {request}, {source}: {reads} reads, {kept:?}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A bare success on a payment already ended leaves a request beside no live
/// row: the proof pass reads its status at every pass, and nothing ends it.
#[tokio::test]
#[ignore = "states a history that is not handled yet: a request `unmined` beside ended rows alone is asked after for ever"]
async fn a_request_beside_no_live_payment_is_not_asked_after_for_ever() {
    let f = Fixture::new().await;
    let t = raw(None, 0x74, 5_000);
    let ours = f.tx(f.a, &t, "failed", "a-received", false).await;
    f.req(&t, "invalid", &[ours], 1).await;
    f.bare_success(&t).await;
    let services = answering(&t, "unknown");
    f.store.set_services(services.clone());
    for block in 0..12 {
        let height = f.store.set_max_acceptable_proof_height(901_000 + block);
        height.await.unwrap();
        f.store.synchronize_transaction_statuses().await.unwrap();
        f.send_waiting().await;
        f.store.un_fail().await.unwrap();
        MonitorStorage::review_status(&f.store).await.unwrap();
    }
    assert!(services.call_count("get_status_for_txids") < 12);
}

/// A bare success on a received payment whose hold ended, one user's or two
/// users', does not start its offers again.
#[tokio::test]
async fn a_bare_success_offers_no_ended_payment_again() {
    for both in [false, true] {
        let f = Fixture::new().await;
        let users = if both { vec![f.a, f.b] } else { vec![f.a] };
        let (t, rows) = f.held(&users).await;
        f.send_waiting().await;
        assert_eq!(f.kept(&t).await.0, "invalid");
        f.bare_success(&t).await;
        f.send_waiting().await;
        assert!(f.words(&rows).await.iter().all(|word| word == "failed"));
        let off = ("unmined".to_string(), serde_json::Value::Null);
        assert_eq!(f.kept(&t).await, off, "both {both}");
    }
}

/// A's bare success while B still waits: B's payment keeps its offers and
/// their end, and A's transaction keeps a request that asks for its proof.
#[tokio::test]
async fn an_end_leaves_the_request_of_another_users_unproven_payment() {
    let f = Fixture::new().await;
    let (t, rows) = f.held(&[f.a, f.b]).await;
    f.bare_success(&t).await;
    assert_eq!(f.words(&rows).await, ["unproven", "sending"]);
    assert_eq!(f.kept(&t).await.0, "unsent");
    f.send_waiting().await;
    assert_eq!(f.words(&rows).await, ["unproven", "failed"]);
    let off = ("unmined".to_string(), serde_json::Value::Null);
    assert_eq!(f.kept(&t).await, off);
}
