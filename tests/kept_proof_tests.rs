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

/// T's input reads spent by it, its change is counted once and a payment is
/// given it, and the reads answer as for any completed payment.
#[tokio::test]
async fn a_failed_payment_that_is_mined_reads_as_any_completed_one() {
    let s = failed().await;
    assert_eq!(counted(&s).await.1, 2 * 9500, "A and B");
    assert!(matches!(push(&s).await, ProofIngestOutcome::Ingested(_)));

    assert_eq!(coin(&s.store, &s.a).await, (false, Some(s.t.clone())));
    let (change, balance) = counted(&s).await;
    assert!(change > 0);
    assert_eq!(balance, 9500 + change as u64, "B and T's change, once");
    assert_eq!(listed(&s.w).await, only(&[&s.t, &s.b]));

    let args: ListActionsArgs =
        serde_json::from_str(r#"{"labels":["underReceivedRule"],"includeInputs":true}"#).unwrap();
    let actions = s.w.list_actions(args, APP).await.unwrap().actions;
    let t = actions.iter().find(|a| a.txid == s.t).unwrap();
    assert_eq!(t.status, ActionStatus::Completed);
    let inputs = t.inputs.as_ref().unwrap();
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0].source_outpoint.txid.to_string(), s.a);

    let key: String = sqlx::query_scalar("SELECT identity_key FROM users")
        .fetch_one(s.store.pool())
        .await
        .unwrap();
    let (user, _) = s.store.find_or_insert_user(&key).await.unwrap();
    let auth = AuthId::with_user_id(&key, user.user_id);
    let sent = s.store.sent_standing(&auth, &s.t).await.unwrap().unwrap();
    assert_eq!(sent.state, SentState::Mined);
    assert_eq!(sent.may, SentMay::Wait);
    assert!(offered(&s.store, &s.w, &s.t).await);
}

/// The same proof again, by the store's door, by the daily task's or by
/// `internalizeAction`, changes nothing; one of another block moves the proof
/// alone.
#[tokio::test]
async fn a_second_proof_of_it_changes_nothing() {
    let s = failed().await;
    s.store.set_services(s.net.clone());
    push(&s).await;
    let first = rows(&s).await;
    assert!(matches!(push(&s).await, ProofIngestOutcome::Ingested(_)));
    s.store.synchronize_transaction_statuses().await.unwrap();
    assert_eq!(rows(&s).await, first);

    push_at(&s, HEIGHT + 7, "dd").await;
    let after = rows(&s).await;
    let differ: Vec<&String> = after.iter().filter(|r| !first.contains(r)).collect();
    assert_eq!(differ.len(), 1, "{differ:?}");
    assert!(differ[0].starts_with('p'), "{differ:?}");
}

/// L is on its way when T's proof comes: its change is given to no action from
/// then on, the pass that ends it gives B back, and A stays T's.
#[tokio::test]
async fn a_later_payment_of_its_coin_ends_and_its_other_coin_comes_back() {
    for word_of_l in ["sending", "unproven"] {
        let mut s = failed().await;
        s.store.set_services(s.net.clone());
        s.pay_later(word_of_l).await;
        let l = s.row_of_later().await.2.unwrap();
        push(&s).await;
        assert!(!offered(&s.store, &s.w, &l).await, "L's change");
        s.store.synchronize_transaction_statuses().await.unwrap();
        assert_eq!(word(&s.store, &l).await, "failed");
        assert_eq!(request(&s.store, &l).await.unwrap(), "doubleSpend");
        assert!(!offered(&s.store, &s.w, &l).await, "L's change");
        s.two_days().await;
        assert_eq!(s.holder(&s.b).await, "free", "L's other coin");
        assert_ne!(s.holder(&s.a).await, "free", "the coin T spends");
        assert_eq!(listed(&s.w).await, only(&[&s.t, &s.b]));
    }
}

/// M, not signed, is built on L's change when T's proof comes: the pass that ends
/// L ends M, which is not signed after it.
#[tokio::test]
async fn what_is_built_on_a_later_payment_of_its_coin_is_not_signed() {
    let mut s = failed().await;
    s.store.set_services(s.net.clone());
    s.pay_later("unproven").await;
    let l = s.row_of_later().await.2.unwrap();
    let m = to_base64(&unsigned(&s.w, 3000).await);
    let on = "SELECT o.txid FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by \
              WHERE t.reference = ?";
    let on: String = sqlx::query_scalar(on)
        .bind(&m)
        .fetch_one(s.store.pool())
        .await
        .unwrap();
    assert_eq!(on, l, "M is built on L");
    push(&s).await;
    s.store.synchronize_transaction_statuses().await.unwrap();
    assert_eq!(word(&s.store, &l).await, "failed");
    let status = "SELECT status FROM transactions WHERE reference = ?";
    let status: String = sqlx::query_scalar(status)
        .bind(&m)
        .fetch_one(s.store.pool())
        .await
        .unwrap();
    assert_eq!(status, "failed", "M ends with L");
    let args = SignActionArgs {
        spends: Default::default(),
        reference: m,
        options: None,
    };
    assert!(s.w.sign_action(args, APP).await.is_err());
}

/// A later payment signed and never sent is its caller's to abort, as beside
/// any mined rival: its change is given to nobody, and its abort gives back B
/// and leaves A to T.
#[tokio::test]
async fn a_later_payment_kept_by_its_caller_is_aborted_by_them() {
    let mut s = failed().await;
    s.store.set_services(s.net.clone());
    s.pay_later("nosend").await;
    let l = s.row_of_later().await.2.unwrap();
    push(&s).await;
    s.two_days().await;
    assert_eq!(word(&s.store, &l).await, "nosend");
    assert!(!offered(&s.store, &s.w, &l).await);
    abort(&s.w, &l).await;
    s.two_days().await;
    assert_eq!(s.holder(&s.b).await, "free");
    assert_ne!(s.holder(&s.a).await, "free");
    assert_eq!(listed(&s.w).await, only(&[&s.t, &s.b]));
}

/// `internalizeAction` naming T, which failed: with a proof this store has
/// checked it is taken; with no proof, or one of a block that has not aged, it is
/// refused by its status and no row changes.
#[tokio::test]
async fn internalize_action_takes_a_failed_payment_on_a_checked_proof_alone() {
    for request in ["nosend", "invalid", "none"] {
        let s = scene().await;
        s.reads("failed", request).await;
        let before = rows(&s).await;

        let mut bare = Beef::new();
        let mined = bare.merge_bump(mined_net::path(&s.a, HEIGHT + 1));
        let a: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM proven_txs WHERE txid = ?")
            .bind(&s.a)
            .fetch_one(s.store.pool())
            .await
            .unwrap();
        bare.merge_raw_tx(a, Some(mined)).unwrap();
        bare.merge_raw_tx(s.raw.clone(), None).unwrap();
        assert_eq!(s.internalized_by(bare).await, "refused by its status");
        assert_eq!(rows(&s).await, before);

        let gate = |height| MonitorStorage::set_max_acceptable_proof_height(&s.store, height);
        gate(HEIGHT - 1).await.unwrap();
        assert_eq!(s.internalized().await, "refused by its status");
        assert_eq!(rows(&s).await, before);

        gate(HEIGHT).await.unwrap();
        assert_eq!(s.internalized().await, "accepted");
        assert_eq!(word(&s.store, &s.t).await, "completed");
        assert_eq!(coin(&s.store, &s.a).await, (false, Some(s.t.clone())));
        assert_eq!(listed(&s.w).await, only(&[&s.t, &s.b]));
        let once = rows(&s).await;
        assert_eq!(s.internalized().await, "accepted");
        assert_eq!(rows(&s).await, once, "a second time changes nothing");
    }
}

/// A received payment that failed here, presented again with its checked proof,
/// is counted once.
#[tokio::test]
async fn internalize_action_takes_a_received_payment_that_failed_here() {
    let s = scene().await;
    let spent = "UPDATE outputs SET spendable = 0 WHERE txid = ?";
    sql(&s.store, spent, &s.b).await;
    let unlinked = "UPDATE transactions SET status = 'failed', proven_tx_id = NULL WHERE txid = ?";
    sql(&s.store, unlinked, &s.b).await;
    let (sender, raw): (String, Vec<u8>) = sqlx::query_as(
        "SELECT o.sender_identity_key, p.raw_tx FROM outputs o \
         JOIN proven_txs p ON p.txid = o.txid WHERE o.txid = ?",
    )
    .bind(&s.b)
    .fetch_one(s.store.pool())
    .await
    .unwrap();
    assert!(!listed(&s.w).await.contains(&s.b));
    let mut beef = Beef::new();
    let bump = beef.merge_bump(mined_net::path(&s.b, HEIGHT + 2));
    beef.merge_raw_tx(raw, Some(bump)).unwrap();
    let args = InternalizeActionArgs {
        tx: beef
            .to_binary_atomic(bsv_rs::Txid::from_hex(&s.b).unwrap())
            .unwrap(),
        outputs: vec![common::payment(0, PREFIX, SUFFIXES[1], &sender)],
        description: "a payment in".into(),
        labels: None,
        seek_permission: None,
    };
    let balance = s.w.balance().await.unwrap().total;
    assert!(s.w.internalize_action(args, APP).await.unwrap().accepted);
    assert_eq!(word(&s.store, &s.b).await, "completed");
    assert_eq!(s.holder(&s.b).await, "free");
    assert_eq!(s.w.balance().await.unwrap().total, balance + 9500);
}

/// T failed and has no request; its later rival L is posted, refused by the
/// network that names T, and ended on T's checked proof. The write that keeps
/// that proof completes T: its change is counted, and A stays closed.
#[tokio::test]
async fn the_proof_that_ends_a_later_payment_completes_the_one_it_is_of() {
    for status in ["failed", "unfail"] {
        for word_of_l in ["sending", "unproven"] {
            let mut s = scene().await;
            s.store.set_services(s.net.clone());
            s.reads(status, "none").await;
            s.pay_later(word_of_l).await;
            s.two_days().await;
            assert_eq!(
                s.read().await,
                "T completed/none, change counted, A L | L failed/doubleSpend, change closed, B free",
                "T {status}, L {word_of_l}"
            );
            assert_eq!(listed(&s.w).await, only(&[&s.t, &s.b]));
        }
    }
}

/// `internalizeAction` brings T with a checked proof where the store holds a
/// request of it and no row: the write that keeps the proof ends the asking.
#[tokio::test]
async fn internalize_action_completes_a_request_that_was_there() {
    for request_word in ["nosend", "invalid", "unmined"] {
        let s = scene().await;
        s.reads("failed", request_word).await;
        for gone in [
            "DELETE FROM tx_labels_map WHERE transaction_id = \
             (SELECT transaction_id FROM transactions WHERE txid = ?)",
            "DELETE FROM outputs WHERE transaction_id = \
             (SELECT transaction_id FROM transactions WHERE txid = ?)",
            "DELETE FROM transactions WHERE txid = ?",
        ] {
            sql(&s.store, gone, &s.t).await;
        }
        assert_eq!(s.internalized().await, "accepted");
        assert_eq!(word(&s.store, &s.t).await, "completed");
        assert_eq!(request(&s.store, &s.t).await.unwrap(), "completed");
        assert_eq!(s.holder(&s.a).await, "T");
    }
}

/// A store in which an earlier version ended L on T's proof and left T `failed`,
/// with the proof beside it and no request: the next status review completes T.
#[tokio::test]
async fn the_review_completes_a_failed_payment_beside_its_proof() {
    for status in ["failed", "unfail"] {
        let s = scene().await;
        s.reads(status, "none").await;
        push(&s).await;
        let undone =
            "UPDATE transactions SET status = 'failed', proven_tx_id = NULL WHERE txid = ?";
        sql(&s.store, undone, &s.t).await;
        let closed = "UPDATE outputs SET spendable = 0 WHERE transaction_id = \
                      (SELECT transaction_id FROM transactions WHERE txid = ?)";
        sql(&s.store, closed, &s.t).await;
        let free = "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE txid = ?";
        sql(&s.store, free, &s.a).await;
        let set = format!("UPDATE transactions SET status = '{status}' WHERE txid = ?");
        let set = sqlx::query(sqlx::AssertSqlSafe(set)).bind(&s.t);
        set.execute(s.store.writer()).await.unwrap();
        MonitorStorage::review_status(&s.store).await.unwrap();
        let read = s.read().await;
        assert!(read.starts_with("T completed/none"), "{status}: {read}");
        assert_eq!(s.holder(&s.a).await, "T", "{status}");
    }
}
