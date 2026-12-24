//! THE INDEX OF INPUTS AFTER AN OLDER VERSION WROTE (#967): stores this line
//! made and the published 0.13.10 then wrote to, as it left them
//! (`fixtures/data/older_version/README.md`), opened by this line again.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, Wallet, WalletStorageWriter};
use standing::*;

/// The store of `dump`, not made available yet.
async fn left_as(dump: &'static str) -> StorageSqlx {
    let store = StorageSqlx::in_memory().await.unwrap();
    let mut conn = store.writer().acquire().await.unwrap();
    sqlx::raw_sql(dump).execute(&mut *conn).await.unwrap();
    drop(conn);
    store
}

async fn wallet(store: &StorageSqlx) -> W {
    let root = PrivateKey::from_hex(&"11".repeat(32)).unwrap();
    let w: W = Wallet::new(Some(root), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    MonitorStorage::set_max_acceptable_proof_height(store, u32::MAX)
        .await
        .unwrap();
    w
}

async fn missing(store: &StorageSqlx) -> usize {
    not_indexed(store).await.0.len()
}

/// 0.13.10 paid X from the coin, aborted it and paid Y from the same coin.
/// The network turns out to hold X; Y's abort leaves the coin X's.
#[tokio::test]
async fn a_coin_two_payments_of_an_older_version_spend_stays_closed() {
    let store = left_as(include_str!("fixtures/data/older_version/payments.sql")).await;
    assert_eq!(missing(&store).await, 2, "0.13.10 indexes nothing");
    store.make_available().await.unwrap();
    assert_eq!(missing(&store).await, 0);

    let w = wallet(&store).await;
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT txid, reference FROM transactions ORDER BY transaction_id")
            .fetch_all(store.pool())
            .await
            .unwrap();
    let [(source, _), (x, _), (_, y)] = &rows[..] else {
        panic!("{rows:?}")
    };
    seen(&store, x).await;
    assert_eq!(word(&store, x).await, "unproven");
    abort(&w, y).await;
    assert_eq!(coin(&store, source).await, (false, Some(x.clone())));
    assert!(!listed(&w).await.contains(source));
    assert!(!offered(&store, &w, source).await);
}

/// 0.13.10's sync put bytes in a row that was there, stamped before this
/// line's last look: the request they came with tells of them. With no request
/// nothing does, THE KNOWN LIMIT, and `index_inputs_again` mends it.
#[tokio::test]
async fn bytes_an_older_sync_puts_in_place_are_told_by_their_request() {
    for with_request in [true, false] {
        let store = left_as(include_str!("fixtures/data/older_version/pull.sql")).await;
        let mut statements = vec![
            // This line looked, and moved its marks, after the other store had
            // signed it: by the store's own stamps, not this machine's clock.
            "UPDATE monitor_state SET updated_at = \
               (SELECT datetime(MAX(updated_at), '+1 day') FROM transactions) \
             WHERE key = 'tx_inputs_whole'",
            "INSERT INTO monitor_state (key, value) VALUES ('tx_inputs_read_to:transactions', 2)",
        ];
        if !with_request {
            // As where the other store had purged it.
            statements.push("DELETE FROM proven_tx_reqs WHERE proven_tx_req_id > 1");
        }
        for statement in statements {
            let done = sqlx::query(statement).execute(store.writer()).await;
            assert_eq!(done.unwrap().rows_affected(), 1, "{statement}");
        }
        assert_eq!(missing(&store).await, 1);
        store.make_available().await.unwrap();
        assert_eq!(missing(&store).await, usize::from(!with_request));
        store.index_inputs_again().await.unwrap();
        assert_eq!(missing(&store).await, 0);
    }
}

/// 0.13.10 aborted Y, this line's payment of a coin that X, which stands,
/// spends too. It opened the coin and stored no bytes, so the index lacks
/// nothing: the opening looks at the coins all the same.
#[tokio::test]
async fn a_coin_an_older_version_opened_is_closed_with_nothing_to_index() {
    let store = left_as(include_str!("fixtures/data/older_version/aborted.sql")).await;
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT txid, status FROM transactions ORDER BY transaction_id")
            .fetch_all(store.pool())
            .await
            .unwrap();
    let [(source, _), (x, stands), (_, ended)] = &rows[..] else {
        panic!("{rows:?}")
    };
    assert_eq!((&stands[..], &ended[..]), ("unproven", "failed"));
    assert_eq!(missing(&store).await, 0);
    assert_eq!(coin(&store, source).await, (true, None));

    store.make_available().await.unwrap();
    assert_eq!(coin(&store, source).await, (false, Some(x.clone())));
    let w = wallet(&store).await;
    assert!(!listed(&w).await.contains(source));
    assert!(!offered(&store, &w, source).await);
}

/// 0.13.10's `destroy()` leaves this line's marks, and the rows a sync then
/// brings are numbered from 1: the marks say nothing of them.
#[tokio::test]
async fn a_store_an_older_version_made_anew_is_read_from_the_start() {
    let store = left_as(include_str!("fixtures/data/older_version/remade.sql")).await;
    assert_eq!(missing(&store).await, 11);
    store.make_available().await.unwrap();
    assert_eq!(missing(&store).await, 0);
}
