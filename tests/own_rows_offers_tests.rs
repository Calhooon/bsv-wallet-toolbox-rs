//! What the schedule of offers (#943) keeps on a request two users share:
//! one user's post does not move it, and it starts again where the request
//! does.
#![cfg(feature = "sqlite")]

#[path = "common/two_users.rs"]
mod two_users;

use std::sync::Arc;

use bsv_rs::wallet::AbortActionArgs;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::*;
use two_users::{raw, Fixture, Tx};

/// Five posts a broadcaster answered and none took, the last at noon.
const OFFERS: &str =
    r#"{"offers":{"posts":5,"lastAt":"2026-12-01T12:00:00Z","triedAt":"2026-12-01T12:00:00Z"}}"#;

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
        let (word, history): (String, String) =
            ::sqlx::query_as("SELECT status, history FROM proven_tx_reqs WHERE txid = ?")
                .bind(&t.0)
                .fetch_one(self.store.pool())
                .await
                .unwrap();
        let mut history: serde_json::Value = serde_json::from_str(&history).unwrap();
        (word, history["offers"].take())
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
