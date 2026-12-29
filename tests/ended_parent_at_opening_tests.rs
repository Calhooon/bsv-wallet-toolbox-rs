//! A STORE AN OLDER VERSION LEFT WITH A PAYMENT BUILT ON AN ENDED ONE, from
//! this version's first call: P reads `failed`, C, which a broadcaster took,
//! spends P's change, and G is a good coin beside them. The stores are those
//! the published 0.13.10 wrote (`fixtures/data/older_version/README.md`,
//! `ended_parent_*.sql`). The opening alone withholds C's change; no monitor
//! pass is run here.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/ended_parent.rs"]
mod ended_parent;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, Wallet, WalletStorageWriter};
use ended_parent::*;
use sqlx::Connection;
use standing::*;

/// After the opening alone an action at once takes the good coin that covers
/// it.
#[tokio::test]
async fn an_action_at_once_after_the_opening_takes_the_good_coin() {
    for dump in [PROVEN, WAITING] {
        let file = File::left_as(dump).await;
        let store = file.opened().await;
        let [_, p, c, g] = names(&store).await;
        assert_eq!(word(&store, &p).await, "failed");
        assert_eq!(word(&store, &c).await, "unproven");
        assert_eq!(pays_from(&store).await, [g]);
        close(store).await;
    }
}

/// The opening writes the two records and nothing else; the review that comes
/// after it adds none. The next opening writes nothing at all.
#[tokio::test]
async fn the_opening_writes_the_records_alone_and_once() {
    for dump in [PROVEN, WAITING] {
        // As an opening by a version that wrote no such record left it.
        let file = File::left_as(dump).await;
        let store = file.opened().await;
        let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
        let deleted = sqlx::query(delete).execute(store.writer()).await.unwrap();
        println!("records of the first opening: {}", deleted.rows_affected());
        let before = rows(&store).await;
        close(store).await;

        let store = file.opened().await;
        let mut after = rows(&store).await;
        let written = records(&store).await;
        println!("written: {written:?}");
        assert_eq!(written.len(), 2, "one for each coin of P that C spends");
        for table in ["transactions", "proven_tx_reqs", "outputs"] {
            println!("{table}: {} rows, the same", before[table].len());
        }
        after.insert("monitor_events".into(), before["monitor_events"].clone());
        assert_eq!(after, before);

        let opened = rows(&store).await;
        MonitorStorage::review_status(&store).await.unwrap();
        assert_eq!(records(&store).await, written);
        close(store).await;
        let store = file.opened_beside_a_writer().await;
        assert_eq!(rows(&store).await, opened);
        close(store).await;
    }
}

/// Where a broadcaster calls C mined, the chain disagrees with P's end: the
/// opening leaves C's change as the status review does.
#[tokio::test]
async fn a_payment_called_mined_is_given_no_record() {
    let file = File::left_as(PROVEN).await;
    let mut raw = file.raw().await;
    let mined = "UPDATE broadcast_seen SET status = 'mined' \
                 WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 3)";
    let mined = sqlx::query(mined).execute(&mut raw).await.unwrap();
    assert!(mined.rows_affected() > 0);
    raw.close().await.unwrap();
    let store = file.opened().await;
    assert!(records(&store).await.is_empty());
    MonitorStorage::review_status(&store).await.unwrap();
    assert!(records(&store).await.is_empty());
    close(store).await;
}

/// A store opened read-only is left as it is, and opens.
#[tokio::test]
async fn a_store_opened_read_only_is_given_no_record() {
    let file = File::left_as(PROVEN).await;
    let store = file.opened().await;
    let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
    sqlx::query(delete).execute(store.writer()).await.unwrap();
    let before = rows(&store).await;
    close(store).await;
    let url = format!("sqlite:{}?mode=ro", file.path);
    let store = StorageSqlx::new(&url).await.unwrap();
    make_available_asking_nobody(&store).await;
    assert_eq!(rows(&store).await, before);
    close(store).await;
}

/// The same three payments made by this version: the records were written
/// when C came to stand, and an opening writes nothing.
#[tokio::test]
async fn a_store_of_this_version_is_given_nothing() {
    let file = File::new();
    let root = PrivateKey::from_hex(&"11".repeat(32)).unwrap();
    let store = StorageSqlx::open(&file.path).await.unwrap();
    store.migrate("standing", &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    let w: W = Wallet::new(Some(root.clone()), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    let gate = MonitorStorage::set_max_acceptable_proof_height(&store, u32::MAX);
    gate.await.unwrap();
    let fund = fund(&root, &w, SUFFIXES[0]).await;
    mined(&store, &fund).await;
    let p = pay(&w, 1_000).await;
    seen(&store, &p).await;
    let c = pay(&w, 1_100).await;
    // Both are given up; then the network turns out to hold C.
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    abort(&w, &p).await;
    seen(&store, &c).await;
    let g = standing::fund(&root, &w, SUFFIXES[1]).await;
    mined_at(&store, &g, HEIGHT + 1).await;
    assert_eq!(word(&store, &p).await, "failed");
    assert_eq!(word(&store, &c).await, "unproven");
    assert!(!records(&store).await.is_empty());
    let before = rows(&store).await;
    drop(w);
    close(store).await;

    let store = file.opened_beside_a_writer().await;
    assert_eq!(rows(&store).await, before);
    // P's own coin is free again and good too.
    for from in pays_from(&store).await {
        assert!([&fund, &g].contains(&&from), "{from}");
    }
    close(store).await;
}
