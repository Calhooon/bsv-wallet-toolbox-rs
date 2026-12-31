//! What follows a transaction that failed in this wallet and is mined (#942):
//! the daily task keeps the proof it finds; nothing is completed from bytes that
//! are not the transaction's; its coins, its later rival and what is built on
//! that one; the reads of it; the same proof again; and `internalizeAction`
//! naming it. The scene is `common/mined_scene.rs`, whose T, A, B and L these
//! are; every status and road is in `proof_of_every_status_tests.rs`.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/mined_net.rs"]
mod mined_net;
#[path = "common/mined_scene.rs"]
mod mined_scene;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_rs::primitives::to_base64;
use bsv_rs::transaction::Beef;
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::storage::{SentMay, SentState};
use bsv_wallet_toolbox_rs::{
    AuthId, MonitorStorage, ProofIngestOutcome, WalletStorageProvider, WalletStorageReader,
    WalletStorageWriter,
};
use mined_net::Mined;
use mined_scene::{scene, Scene};
use standing::*;

/// T failed, and its request reads `nosend`.
async fn failed() -> Scene {
    let s = scene().await;
    s.reads("failed", "nosend").await;
    s
}

async fn push(s: &Scene) -> ProofIngestOutcome {
    push_at(s, HEIGHT, "cc").await
}

/// T's proof in the block at `height`, whose hash is `byte` over again.
async fn push_at(s: &Scene, height: u32, byte: &str) -> ProofIngestOutcome {
    let path = mined_net::path(&s.t, height).to_binary().unwrap();
    let hash = byte.repeat(32);
    let kept = s.store.ingest_push_proof(&s.t, &path, height, &hash);
    kept.await.unwrap().unwrap()
}

/// Every row that says something of a payment or a coin, but the time it was
/// last written.
async fn rows(s: &Scene) -> Vec<String> {
    let all =
        "SELECT 't' || transaction_id || status || COALESCE(proven_tx_id, '-') FROM transactions \
        UNION ALL SELECT 'o' || output_id || spendable || COALESCE(spent_by, '-') FROM outputs \
        UNION ALL SELECT 'r' || txid || status || history FROM proven_tx_reqs \
        UNION ALL SELECT 'p' || txid || height || block_hash FROM proven_txs \
        UNION ALL SELECT 'e' || event || details FROM monitor_events";
    let read = sqlx::query_scalar(all).fetch_all(s.store.pool());
    read.await.unwrap()
}

/// T's balance is its change and B, each once.
async fn counted(s: &Scene) -> (i64, u64) {
    let change = "SELECT satoshis FROM outputs WHERE txid = ? AND change = 1";
    let change: Vec<i64> = sqlx::query_scalar(change)
        .bind(&s.t)
        .fetch_all(s.store.pool())
        .await
        .unwrap();
    let balance = s.w.balance().await.unwrap().total;
    (change.iter().sum(), balance)
}

/// A payment a day is asked about once by the daily task, and no more once its
/// proof is kept.
#[tokio::test]
async fn the_daily_task_asks_once_a_day_and_keeps_what_it_finds() {
    let s = failed().await;
    s.store.set_services(s.net.clone());
    s.two_days().await;
    assert_eq!(s.net.asked(&s.t), 1, "kept at the first of two asks");
    assert_eq!(word(&s.store, &s.t).await, "completed");

    let mut s = failed().await;
    s.net = Arc::new(Mined::with([]));
    s.store.set_services(s.net.clone());
    s.two_days().await;
    assert_eq!(s.net.asked(&s.t), 2, "asked for once a day");
    assert_eq!(word(&s.store, &s.t).await, "failed");
    assert_eq!(s.holder(&s.a).await, "free");
}

/// With no copy of T that hashes to its txid the proof is kept and completes
/// nothing, by the push and by the daily task; with one right copy, whichever
/// row holds it, the same proof completes T.
#[tokio::test]
async fn a_proof_is_kept_and_nothing_is_completed_from_other_bytes() {
    let other: &[&str] = &["transactions", "proven_tx_reqs"];
    for right in other {
        let s = failed().await;
        s.store.set_services(s.net.clone());
        let b = "(SELECT raw_tx FROM proven_txs WHERE txid <> ?1 LIMIT 1)";
        for table in other {
            let wrong = format!("UPDATE {table} SET raw_tx = {b} WHERE txid = ?1");
            let wrong = sqlx::query(sqlx::AssertSqlSafe(wrong)).bind(&s.t);
            let done = wrong.execute(s.store.writer()).await.unwrap();
            assert_eq!(done.rows_affected(), 1);
        }
        let before = s.read().await;
        let ProofIngestOutcome::InvalidProof(why) = push(&s).await else {
            panic!("completed from other bytes");
        };
        assert!(why.contains("is kept and nothing is completed"), "{why}");
        let kept = "SELECT COUNT(*) FROM proven_txs WHERE txid = ?";
        let kept: i64 = sqlx::query_scalar(kept)
            .bind(&s.t)
            .fetch_one(s.store.pool())
            .await
            .unwrap();
        assert_eq!(kept, 1, "the proof is kept");
        assert_eq!(s.read().await, before, "nothing else is written");

        let heal = format!("UPDATE {right} SET raw_tx = ? WHERE txid = ?");
        sqlx::query(sqlx::AssertSqlSafe(heal))
            .bind(&s.raw)
            .bind(&s.t)
            .execute(s.store.writer())
            .await
            .unwrap();
        s.two_days().await;
        assert_eq!(
            s.read().await,
            "T completed/completed, change counted, A T",
            "{right}"
        );
    }
}
