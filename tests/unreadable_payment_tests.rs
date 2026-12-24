//! A PAYMENT THAT STANDS AND WHOSE STORED BYTES CANNOT BE READ (#967) holds
//! what a release would open, for it may spend it; and the hold ends, with
//! the payment's bytes or with the payment.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::Beef;
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{GetRawTxResult, GetStatusForTxidsResult, TxStatusDetail};
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, WalletStorageProvider};
use standing::*;

/// The bytes of `txid` read as nothing, in every place that holds them, as
/// the store is opened; what they were.
async fn unreadable(store: &StorageSqlx, txid: &str) -> Vec<u8> {
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    for statement in [
        "UPDATE transactions SET raw_tx = x'010203' WHERE txid = ?",
        "UPDATE proven_tx_reqs SET raw_tx = x'010203' WHERE txid = ?",
    ] {
        sql(store, statement, txid).await;
    }
    index_again(store).await;
    raw
}

/// X stands and spends the coin, whose row names Y, kept after X was given
/// up. X's bytes cannot be read.
async fn beside_an_unreadable() -> (StorageSqlx, W, String, [String; 2], Vec<u8>) {
    let (store, w, funds) = funded(1).await;
    let x = pay(&w, 1000).await;
    abort(&w, &x).await;
    let y = pay(&w, 3000).await;
    seen(&store, &x).await;
    let raw = unreadable(&store, &x).await;
    (store, w, funds[0].clone(), [x, y], raw)
}

/// The answer of every provider asked for a transaction's bytes.
fn answers(raw_tx: Option<Vec<u8>>, could_not_look: bool) -> MockResponse<GetRawTxResult> {
    MockResponse::Success(GetRawTxResult {
        name: "explorers".into(),
        txid: String::new(),
        raw_tx,
        error: None,
        could_not_look,
    })
}

/// Services that read every coin unspent, hold no proof, answer `raw` for a
/// transaction's bytes and know the txids of `known`.
fn network(raw: MockResponse<GetRawTxResult>, known: &[&String]) -> Arc<MockWalletServices> {
    let known = known.iter().map(|txid| (*txid).clone());
    let statuses = GetStatusForTxidsResult {
        name: "status".into(),
        status: "success".into(),
        error: None,
        results: known
            .map(|txid| TxStatusDetail::new(txid, "known", Some(0)))
            .collect(),
    };
    let none = MockResponse::Error(MockErrorKind::ServiceError, "no proof".into());
    Arc::new(
        MockWalletServices::builder()
            .is_utxo_response(MockResponse::Success(true))
            .get_merkle_path_response(none)
            .get_status_for_txids_response(MockResponse::Success(statuses))
            .get_raw_tx_response(raw)
            .build(),
    )
}

/// One pass of the unfail task, everything due, over services that read every
/// coin unspent, know no txid and answer `raw` for bytes.
async fn review(store: &StorageSqlx, raw: MockResponse<GetRawTxResult>) -> Arc<MockWalletServices> {
    review_over(store, network(raw, &[])).await
}

async fn review_over(
    store: &StorageSqlx,
    services: Arc<MockWalletServices>,
) -> Arc<MockWalletServices> {
    sql(
        store,
        "UPDATE locked_input_checks SET next_check_at = datetime('now', ?)",
        "-1 minutes",
    )
    .await;
    store.set_services(services.clone());
    MonitorStorage::un_fail(store).await.unwrap();
    services
}

async fn history(store: &StorageSqlx, txid: &str) -> String {
    sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

/// Y's abort leaves the coin closed, and says beside what on Y's request.
async fn held_beside_x(store: &StorageSqlx, w: &W, fund: &str, x: &str, y: &str) {
    abort(w, y).await;
    assert_eq!(coin(store, fund).await, (false, None));
    assert!(!offered(store, w, fund).await);
    let history = history(store, y).await;
    assert!(history.contains("heldBesideUnreadable") && history.contains(x));
}

/// No service answers, or one answers other bytes: the hold stands, whatever
/// a provider reads of the coin, however long.
#[tokio::test]
async fn the_hold_waits_while_no_service_answers() {
    let (store, w, fund, [x, y], _) = beside_an_unreadable().await;
    held_beside_x(&store, &w, &fund, &x, &y).await;
    pass(&store, 60 * 24).await;
    for raw in [
        MockResponse::Error(MockErrorKind::NetworkError, "down".into()),
        answers(None, true),
        answers(Some(vec![1, 2, 3]), false),
    ] {
        let services = review(&store, raw).await;
        assert_eq!(services.call_count("get_raw_tx"), 1);
        assert_eq!(coin(&store, &fund).await, (false, None));
        assert_eq!(word(&store, &x).await, "unproven");
    }
}

/// The first end: a service has the bytes. They are stored in every place,
/// the coin X spends is X's, and one it does not spend is free.
#[tokio::test]
async fn the_hold_ends_when_a_service_has_the_bytes() {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let spent = fund(&root, &w, SUFFIXES[0]).await;
    let x = pay(&w, 1000).await;
    abort(&w, &x).await;
    let y = pay(&w, 3000).await;
    seen(&store, &x).await;
    let raw = unreadable(&store, &x).await;
    let other = fund(&root, &w, SUFFIXES[1]).await;
    let z = pay(&w, 100).await;
    for ended in [&y, &z] {
        abort(&w, ended).await;
    }
    for held in [&spent, &other] {
        assert_eq!(coin(&store, held).await, (false, None));
    }

    review(&store, answers(Some(raw.clone()), false)).await;
    assert_eq!(coin(&store, &spent).await, (false, Some(x.clone())));
    assert_eq!(coin(&store, &other).await, (true, None));
    for table in ["transactions", "proven_tx_reqs"] {
        let read = format!("SELECT raw_tx FROM {table} WHERE txid = ?");
        let read: Vec<u8> = sqlx::query_scalar(sqlx::AssertSqlSafe(read))
            .bind(&x)
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(read, raw, "{table}");
    }
    assert_eq!(word(&store, &x).await, "unproven");
    let services = review(&store, answers(None, false)).await;
    assert_eq!(services.call_count("get_raw_tx"), 0, "read once");
}

/// The second end: no service holds X. It is ended, and what was held for it
/// is free in the same write; the coins its row still names are asked of.
#[tokio::test]
async fn the_hold_ends_with_a_payment_the_network_does_not_have() {
    for sent in [true, false] {
        let root = PrivateKey::random();
        let (store, w) = open(&root, "1").await;
        let own = fund(&root, &w, SUFFIXES[0]).await;
        let x = pay(&w, 1000).await;
        if sent {
            seen(&store, &x).await;
        }
        unreadable(&store, &x).await;
        let other = fund(&root, &w, SUFFIXES[1]).await;
        let y = pay(&w, 100).await;
        held_beside_x(&store, &w, &other, &x, &y).await;

        // Written this minute: the network may not have heard of it yet.
        review(&store, answers(None, false)).await;
        assert_ne!(word(&store, &x).await, "failed", "sent {sent}");
        assert_eq!(coin(&store, &other).await, (false, None));

        pass(&store, 60).await;
        review(&store, answers(None, false)).await;
        assert_eq!(word(&store, &x).await, "failed", "sent {sent}");
        assert_eq!(request(&store, &x).await.as_deref(), Some("invalid"));
        assert!(history(&store, &x).await.contains("unreadableAndAbsent"));
        assert_eq!(coin(&store, &other).await, (true, None), "sent {sent}");
        assert!(!listed(&w).await.contains(&x));
        // Its own coin was asked of by the same pass: a provider reads it
        // unspent.
        assert_eq!(coin(&store, &own).await, (true, None), "sent {sent}");
    }
}

/// A payment of the store's that no service could read, but that a status
/// source knows, does not end.
#[tokio::test]
async fn a_payment_a_status_source_knows_is_not_ended() {
    let (store, w, fund, [x, y], _) = beside_an_unreadable().await;
    held_beside_x(&store, &w, &fund, &x, &y).await;
    pass(&store, 60).await;
    review_over(&store, network(answers(None, false), &[&x])).await;
    assert_eq!(word(&store, &x).await, "unproven");
    assert_eq!(coin(&store, &fund).await, (false, None));
}

/// However it ends, the hold ends with it: here by the wallet's own abort.
#[tokio::test]
async fn the_hold_ends_with_the_payments_abort() {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    fund(&root, &w, SUFFIXES[0]).await;
    let x = pay(&w, 1000).await;
    unreadable(&store, &x).await;
    let other = fund(&root, &w, SUFFIXES[1]).await;
    let y = pay(&w, 100).await;
    held_beside_x(&store, &w, &other, &x, &y).await;
    abort(&w, &x).await;
    assert_eq!(coin(&store, &other).await, (true, None));
}

/// A coin held is not lost to the payment that gave it back, taken after all.
#[tokio::test]
async fn a_payment_taken_after_its_abort_has_its_held_coin_back() {
    let (store, w, fund, [x, y], _) = beside_an_unreadable().await;
    held_beside_x(&store, &w, &fund, &x, &y).await;
    seen(&store, &y).await;
    assert_eq!(word(&store, &y).await, "unproven");
    assert_eq!(coin(&store, &fund).await, (false, Some(y.clone())));
    pass(&store, 60).await;
    review(&store, answers(None, false)).await;
    assert_eq!(word(&store, &x).await, "failed");
    assert_eq!(coin(&store, &fund).await, (false, Some(y)));
}

/// A store all of whose payments can be read asks nobody for their bytes.
#[tokio::test]
async fn a_store_with_no_unreadable_payment_never_asks() {
    let (store, w, _) = funded(2).await;
    let x = pay(&w, 1000).await;
    abort(&w, &x).await;
    let y = pay(&w, 3000).await;
    seen(&store, &x).await;
    pass(&store, 60 * 24).await;
    abort(&w, &y).await;
    for _ in 0..3 {
        let services = review(&store, answers(None, false)).await;
        assert_eq!(services.call_count("get_raw_tx"), 0);
    }
}

/// It holds no more than what an abort would have opened, and nothing once
/// the unreadable payment itself has ended.
#[tokio::test]
async fn an_unreadable_payment_holds_nothing_else() {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    fund(&root, &w, SUFFIXES[0]).await;
    let x = pay(&w, 1000).await;
    unreadable(&store, &x).await;
    let other = fund(&root, &w, SUFFIXES[1]).await;
    assert!(listed(&w).await.contains(&other));
    abort(&w, &x).await;
    let z = pay(&w, 12_000).await;
    abort(&w, &z).await;
    assert_eq!(coin(&store, &other).await, (true, None));
}

#[tokio::test]
async fn a_payment_whose_bytes_a_bundle_carries_is_read_from_it() {
    let (store, w, fund, [x, y], raw) = beside_an_unreadable().await;
    let mut bundle = Beef::new();
    bundle.merge_raw_tx(raw.clone(), None).unwrap();
    sqlx::query("UPDATE transactions SET input_beef = ? WHERE txid = ?")
        .bind(bundle.to_binary().unwrap())
        .bind(&x)
        .execute(store.writer())
        .await
        .unwrap();
    index_again(&store).await;
    abort(&w, &y).await;
    assert_eq!(coin(&store, &fund).await, (false, Some(x.clone())));
    let read: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
        .bind(&x)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(read, raw, "the row holds its own bytes again");
}
