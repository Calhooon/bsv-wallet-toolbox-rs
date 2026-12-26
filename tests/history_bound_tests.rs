//! A request keeps a bounded number of notes, and never at the cost of one a
//! rule reads: a payment a broadcaster took is one however many refused
//! offers of it follow.
#![cfg(feature = "sqlite")]
#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_wallet_toolbox_rs::services::mock::*;
use bsv_wallet_toolbox_rs::services::PostBeefResult;
use bsv_wallet_toolbox_rs::storage::StorageProcessActionArgs;
use bsv_wallet_toolbox_rs::{AuthId, StorageSqlx, WalletStorageProvider, WalletStorageWriter};
use standing::*;

const RIVAL: &str = "abababababababababababababababababababababababababababababababab";

/// The user posts `txid`, a payment made and kept, and is answered `words`.
async fn post(store: &StorageSqlx, txid: &str, words: Vec<PostBeefResult>) {
    let services = MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(true))
        .post_beef_response(MockResponse::Success(words))
        .build();
    store.set_services(Arc::new(services));
    let (id, identity): (i64, String) = sqlx::query_as("SELECT user_id, identity_key FROM users")
        .fetch_one(store.pool())
        .await
        .unwrap();
    let args = StorageProcessActionArgs {
        is_new_tx: false,
        is_send_with: true,
        is_no_send: false,
        is_delayed: false,
        reference: None,
        txid: None,
        raw_tx: None,
        send_with: vec![txid.to_string()],
    };
    let auth = AuthId::with_user_id(identity, id);
    store.process_action(&auth, args).await.unwrap();
}

fn refused(txid: &str) -> Vec<PostBeefResult> {
    vec![
        error_post_beef_result("A", "timeout"),
        double_spend_post_beef_result("B", txid, RIVAL),
    ]
}

async fn notes(store: &StorageSqlx, txid: &str) -> Vec<serde_json::Value> {
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let history: serde_json::Value = serde_json::from_str(&history).unwrap();
    history["notes"].as_array().unwrap().clone()
}

#[tokio::test]
async fn a_payment_a_broadcaster_took_is_not_given_up_however_many_refusals_follow() {
    for refusals in [1, 14, 15, 16, 17, 40, 100] {
        let (store, w, funds) = funded(1).await;
        let paid = pay(&w, 1000).await;
        let mut taken = refused(&paid);
        taken[0] = success_post_beef_result("A", &[&paid]);
        post(&store, &paid, taken).await;
        for _ in 0..refusals {
            post(&store, &paid, refused(&paid)).await;
        }
        let kept = notes(&store, &paid).await.len();
        assert!(kept <= 32, "{refusals} refusals: {kept} notes kept");
        let answer = try_abort(&w, &paid).await;
        let coin = coin(&store, &funds[0]).await;
        println!("{refusals} refusals, {kept} notes: abort {answer:?}, coin {coin:?}");
        assert!(answer.is_err(), "{refusals} refusals: abort {answer:?}");
        assert_eq!(coin, (false, Some(paid)));
    }
}

/// The other side: a payment both broadcasters refused definitively, any
/// number of times, is its user's to give up; one a broadcaster only failed
/// to answer, or called a double spend, is not (#945).
#[tokio::test]
async fn a_payment_nobody_took_is_given_up_after_any_number_of_refusals() {
    let definitive = |txid: &str| {
        let mut words = refused(txid);
        for (word, code) in words.iter_mut().zip(["465", "461"]) {
            *word = double_spend_post_beef_result(&word.name, txid, RIVAL);
            word.txid_results[0].status = code.to_string();
            word.txid_results[0].double_spend = false;
            word.txid_results[0].holding = bsv_wallet_toolbox_rs::Holding::DoesNotHold;
        }
        words
    };
    for refusals in [1, 40] {
        let (store, w, funds) = funded(1).await;
        let paid = pay(&w, 1000).await;
        for _ in 0..refusals {
            post(&store, &paid, refused(&paid)).await;
        }
        assert!(try_abort(&w, &paid).await.is_err(), "one did not answer");
        assert_eq!(coin(&store, &funds[0]).await, (false, Some(paid.clone())));
        for _ in 0..refusals {
            post(&store, &paid, definitive(&paid)).await;
        }
        try_abort(&w, &paid).await.unwrap();
        assert_eq!(coin(&store, &funds[0]).await, (true, None));
    }
}
