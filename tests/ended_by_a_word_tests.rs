//! A PAYMENT ENDED BY A WORD THAT THE NETWORK MAY HOLD (#967): the coin of one
//! the network was seen to have is not opened by another action's abort.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_rs::primitives::to_base64;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, WalletStorageProvider};
use standing::*;

/// Services by which every coin reads unspent, or none does.
fn unspent_is(answer: bool) -> MockWalletServices {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(answer))
        .build()
}

/// A is aborted, B takes its coin, the network is seen to hold A, then
/// `doubled` or not a word ends A. The store, the wallet, the coin, A, B.
async fn seen_then_ended(doubled: bool) -> (StorageSqlx, W, String, String, String) {
    let (store, w, funds) = funded(1).await;
    let a = pay(&w, 1000).await;
    abort(&w, &a).await;
    let b = to_base64(&unsigned(&w, 1000).await);
    seen(&store, &a).await;
    MonitorStorage::mark_transaction_rejected(&store, &a, doubled)
        .await
        .unwrap();
    assert_eq!(word(&store, &a).await, "failed");
    (store, w, funds[0].clone(), a, b)
}

/// B's abort leaves the coin to A, and the review opens it once a provider
/// answers it unspent.
#[tokio::test]
async fn the_coin_of_a_payment_seen_and_then_refused_is_asked_of_before_it_opens() {
    for doubled in [true, false] {
        let (store, w, fund, a, b) = seen_then_ended(doubled).await;
        abort(&w, &b).await;
        assert_eq!(coin(&store, &fund).await, (false, Some(a.clone())));
        assert!(!listed(&w).await.contains(&fund));
        assert!(!offered(&store, &w, &fund).await);

        // The network took the coin: the review leaves it.
        store.set_services(Arc::new(unspent_is(false)));
        MonitorStorage::un_fail(&store).await.unwrap();
        assert_eq!(coin(&store, &fund).await, (false, Some(a)));

        sql(
            &store,
            "UPDATE locked_input_checks SET next_check_at = datetime('now', ?)",
            "-1 minutes",
        )
        .await;
        store.set_services(Arc::new(unspent_is(true)));
        MonitorStorage::un_fail(&store).await.unwrap();
        assert_eq!(coin(&store, &fund).await, (true, None), "{doubled}");
    }
}

/// A given up and never seen holds nothing: the coin is free at once.
#[tokio::test]
async fn the_coin_of_a_payment_given_up_opens_at_once() {
    let (store, w, funds) = funded(1).await;
    let a = pay(&w, 1000).await;
    abort(&w, &a).await;
    let b = to_base64(&unsigned(&w, 1000).await);
    abort(&w, &b).await;
    assert_eq!(coin(&store, &funds[0]).await, (true, None));
}

/// A spent two coins; C, which took one of them, is proven: A cannot be
/// mined, whatever a word said, and the coin B gives back is free at once.
#[tokio::test]
async fn a_checked_proof_against_the_payment_leaves_its_other_coin_free() {
    for proven in [false, true] {
        let (store, w, funds) = funded(2).await;
        let a = pay(&w, 12000).await;
        abort(&w, &a).await;
        // A payment takes every coin it finds: the first is set aside.
        let set = "UPDATE outputs SET spendable = 0 WHERE txid = ?";
        sql(&store, set, &funds[0]).await;
        let c = pay(&w, 100).await;
        let back = "UPDATE outputs SET spendable = 1 WHERE txid = ?";
        sql(&store, back, &funds[0]).await;
        let b = to_base64(&unsigned(&w, 100).await);
        seen(&store, &a).await;
        MonitorStorage::mark_transaction_rejected(&store, &a, true)
            .await
            .unwrap();
        if proven {
            mined(&store, &c).await;
        }
        abort(&w, &b).await;
        assert_eq!(coin(&store, &funds[0]).await.0, proven);
    }
}

/// A payment given up in a store of several and copied out of it: whether the
/// network was seen to have it stayed there, so the coin is asked of first.
#[tokio::test]
async fn the_coin_of_a_payment_given_up_before_its_copy_is_asked_of_before_it_opens() {
    let (store, w, funds) = funded(1).await;
    let a = pay(&w, 1000).await;
    abort(&w, &a).await;
    let b = to_base64(&unsigned(&w, 1000).await);
    let copied = r#"UPDATE proven_tx_reqs SET history = '{"notes":[{"what":"copiedOutOfSeveral"}]}' WHERE txid = ?"#;
    sql(&store, copied, &a).await;
    abort(&w, &b).await;
    assert_eq!(coin(&store, &funds[0]).await, (false, Some(a)));
    store.set_services(Arc::new(unspent_is(true)));
    MonitorStorage::un_fail(&store).await.unwrap();
    assert_eq!(coin(&store, &funds[0]).await, (true, None));
}
