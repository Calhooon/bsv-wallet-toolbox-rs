//! What follows a transaction that failed in this wallet and is mined (#942):
//! the daily task keeps the proof it finds; nothing is completed from bytes that
//! are not the transaction's; its coins, its later rival and what is built on
//! that one; the reads of it; the same proof again; `internalizeAction` naming
//! it; and two payments of one coin that each hold a checked proof, in every
//! order. The scene is `common/mined_scene.rs`, whose T, A, B and L these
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
use bsv_rs::transaction::{Beef, ChainTracker, ChainTrackerError, MerklePath, MerklePathLeaf};
use bsv_rs::wallet::*;
use bsv_rs::Txid;
use bsv_wallet_toolbox_rs::storage::{SentMay, SentState};
use bsv_wallet_toolbox_rs::{
    AuthId, MonitorStorage, ProofIngestOutcome, WalletStorageProvider, WalletStorageReader,
    WalletStorageWriter,
};
use mined_net::Mined;
use mined_scene::{scene, Scene};
use standing::*;

type Answered<T> = std::result::Result<T, ChainTrackerError>;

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

/// The wallet's own name in its store.
async fn auth(s: &Scene) -> AuthId {
    let key: String = sqlx::query_scalar("SELECT identity_key FROM users")
        .fetch_one(s.store.pool())
        .await
        .unwrap();
    let (user, _) = s.store.find_or_insert_user(&key).await.unwrap();
    AuthId::with_user_id(&key, user.user_id)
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

    let auth = auth(&s).await;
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

/// L spends A, which T spends, and B. The write that completes T on its proof
/// ends L, whatever it reads: nothing is posted of it after, its change is
/// closed, A is lost to it for good, and B comes back once it reads unspent.
#[tokio::test]
async fn the_write_that_completes_a_payment_ends_a_later_one_of_its_coin() {
    for (t_reads, word_of_l) in [
        ("failed", "unsigned"),
        ("failed", "sending"),
        ("failed", "unproven"),
        ("unfail", "sending"),
    ] {
        let case = format!("T {t_reads}, L {word_of_l}");
        let mut s = scene().await;
        s.reads(t_reads, "nosend").await;
        s.store.set_services(s.net.clone());
        s.pay_later(word_of_l).await;
        push(&s).await;

        let (word, request, txid) = s.row_of_later().await;
        assert_eq!(word, "failed", "{case}");
        let signed = word_of_l != "unsigned";
        assert_eq!(
            request,
            if signed { "doubleSpend" } else { "none" },
            "{case}"
        );
        let read = "SELECT o.txid FROM locked_input_checks c \
                    JOIN outputs o ON o.output_id = c.output_id \
                    WHERE c.last_verdict = 'spent-proven'";
        let lost: Vec<String> = sqlx::query_scalar(read)
            .fetch_all(s.store.pool())
            .await
            .unwrap();
        assert_eq!(lost, [s.a.clone()], "{case}");
        assert_eq!(listed(&s.w).await, only(&[&s.t]), "{case}");
        if let Some(txid) = &txid {
            assert_eq!(s.change_of(txid).await, "closed", "{case}");
            let auth = auth(&s).await;
            let standing = s.store.sent_standing(&auth, txid).await.unwrap().unwrap();
            assert_eq!(standing.may, SentMay::PayAgain, "{case}");
            let sent = s.store.send_waiting_transactions(Default::default()).await;
            let sent = sent
                .unwrap()
                .map(|r| r.send_with_results.unwrap_or_default());
            assert!(sent.unwrap_or_default().is_empty(), "{case}");
            assert_eq!(s.net.posted(txid), 0, "{case}");
        }

        let record = "SELECT end_cause, ended_by_txid FROM action_records WHERE transaction_id = ?";
        let record: (String, String) = sqlx::query_as(record)
            .bind(s.later)
            .fetch_one(s.store.pool())
            .await
            .unwrap();
        assert_eq!(record, ("rivalProven".into(), s.t.clone()), "{case}");

        s.two_days().await;
        assert_eq!(s.holder(&s.b).await, "free", "{case}: L's other coin");
        assert_ne!(s.holder(&s.a).await, "free", "{case}: the coin T spends");
        assert_eq!(listed(&s.w).await, only(&[&s.t, &s.b]), "{case}");
    }
}

/// L's own proof is checked and in the store when T's comes: its block has not
/// aged, or it was kept and L is not completed yet. A block holds L too, so the
/// write that completes T leaves L and its coins as they were.
#[tokio::test]
async fn a_later_payment_a_block_holds_is_not_ended_by_the_write_that_completes_another() {
    for word_of_l in ["sending", "unproven"] {
        for aged in [false, true] {
            // Or it is the proof of what is built on L, which a payment is once
            // L is taken.
            for kept_by_l in [true, false] {
                if !kept_by_l && word_of_l == "sending" {
                    continue;
                }
                let case = format!("L {word_of_l}, aged {aged}, the proof L's own {kept_by_l}");
                let mut s = failed().await;
                s.pay_later(word_of_l).await;
                let l = s.row_of_later().await.2.unwrap();
                let proven = match kept_by_l {
                    true => l.clone(),
                    false => pay(&s.w, 3000).await,
                };
                let gate =
                    |height| MonitorStorage::set_max_acceptable_proof_height(&s.store, height);
                gate(if aged { HEIGHT + 9 } else { HEIGHT }).await.unwrap();
                let paid = if kept_by_l { 12_000 } else { 3000 };
                let taken = s.named_with_proof(&proven, paid, HEIGHT + 9).await;
                assert_eq!(taken, "accepted", "{case}");
                if aged {
                    let undone =
                        "UPDATE transactions SET status = 'unproven', proven_tx_id = NULL \
                                  WHERE txid = ?";
                    sql(&s.store, undone, &proven).await;
                }
                let before = s.read().await;
                let (_, of_l) = before.split_once(" | ").unwrap();
                assert!(matches!(push(&s).await, ProofIngestOutcome::Ingested(_)));
                let after = s.read().await;
                let (of_t, l_after) = after.split_once(" | ").unwrap();
                assert!(
                    of_t.starts_with("T completed/completed") && of_t.ends_with("A L"),
                    "{case}: {of_t}"
                );
                let but_change = |read: &str| read.replace("open and not counted", "counted");
                assert_eq!(but_change(l_after), but_change(of_l), "{case}");
                assert_ne!(word(&s.store, &proven).await, "failed", "{case}");
            }
        }
    }
}

/// M, not signed, is built on L's change when T's proof comes: it ends in the
/// write that completes T, and is not signed after it.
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

/// M, signed and kept by its caller, is built on L's change when T's proof
/// comes: named in a `sendWith` after it, it is not sent.
#[tokio::test]
async fn what_is_built_on_a_later_payment_of_its_coin_is_not_posted() {
    let mut s = failed().await;
    s.store.set_services(s.net.clone());
    s.pay_later("unproven").await;
    let l = s.row_of_later().await.2.unwrap();
    let m = pay(&s.w, 3000).await;
    assert_eq!(coin_of(&s, &l).await, Some(m.clone()), "M is built on L");
    push(&s).await;
    assert_eq!(word(&s.store, &m).await, "failed");
    let mut args = payment_of(100, false, true);
    args.outputs = None;
    args.options.as_mut().unwrap().send_with = Some(vec![bsv_rs::Txid::from_hex(&m).unwrap()]);
    let sent = s.w.create_action(args, APP).await;
    let results = sent.map(|sent| sent.send_with_results.unwrap_or_default());
    let failed =
        |r: &Vec<SendWithResult>| r.iter().all(|r| r.status == SendWithResultStatus::Failed);
    assert!(results.as_ref().map_or(true, failed), "{results:?}");
    assert_eq!(s.net.posted(&m), 0);
}

/// Who spends the change of `txid`.
async fn coin_of(s: &Scene, txid: &str) -> Option<String> {
    let by = "SELECT t.txid FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by \
              WHERE o.txid = ? AND o.change = 1";
    sqlx::query_scalar(by)
        .bind(txid)
        .fetch_optional(s.store.pool())
        .await
        .unwrap()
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
    let auth = auth(&s).await;
    let sent = s.store.sent_standing(&auth, &l).await.unwrap().unwrap();
    assert_eq!((sent.state, sent.may), (SentState::NotSent, SentMay::Abort));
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
/// request of it and no row: the write that keeps the proof ends the asking, and
/// ends L, which spends a coin T spends.
#[tokio::test]
async fn internalize_action_completes_a_request_that_was_there() {
    for request_word in ["nosend", "invalid", "unmined"] {
        let mut s = scene().await;
        s.reads("failed", request_word).await;
        s.pay_later("unproven").await;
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
        assert_eq!(s.row_of_later().await.0, "failed", "it beats L");
        assert_ne!(s.holder(&s.a).await, "free");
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

/// The headers know every root but this one.
struct AllBut(String);

#[async_trait::async_trait]
impl ChainTracker for AllBut {
    async fn is_valid_root_for_height(&self, root: &str, _: u32) -> Answered<bool> {
        Ok(root != self.0)
    }
    async fn current_height(&self) -> Answered<u32> {
        Ok(HEIGHT + 100)
    }
}

/// T is completed and L's own proof waits for its block to age. The proof task
/// settles the two at its next pass: it asks for T's proof again and has the
/// headers check it. Where they hold it L ends on it; where they refute it L
/// stands, and is completed on its own once its block has aged.
#[tokio::test]
async fn the_proof_task_settles_two_payments_of_one_coin_that_each_hold_a_proof() {
    // T failed until its proof came, or was brought back before it.
    for (word_of_t, t_is_mined) in [
        ("failed", true),
        ("failed", false),
        ("unproven", true),
        ("unproven", false),
    ] {
        let mut s = failed().await;
        s.pay_later("unproven").await;
        if word_of_t == "unproven" {
            let back = "UPDATE transactions SET status = 'unproven' WHERE txid = ?";
            sql(&s.store, back, &s.t).await;
        }
        let l = s.row_of_later().await.2.unwrap();
        let gate = |height| MonitorStorage::set_max_acceptable_proof_height(&s.store, height);
        gate(HEIGHT).await.unwrap();
        s.named_with_proof(&l, 12_000, HEIGHT + 9).await;
        push(&s).await;
        let refuted = if t_is_mined { &l } else { &s.t };
        let headers = Arc::new(AllBut(refuted.clone()));
        s.store.set_chain_tracker(headers).await;
        let of_l = (l.clone(), s.bytes_of(&l).await, HEIGHT + 9);
        let net = Mined::with([(s.t.clone(), s.raw.clone(), HEIGHT), of_l]);
        s.store.set_services(Arc::new(net));
        s.store.synchronize_transaction_statuses().await.unwrap();
        let first = word(&s.store, &l).await;
        gate(HEIGHT + 9).await.unwrap();
        s.store.synchronize_transaction_statuses().await.unwrap();
        let then = word(&s.store, &l).await;
        let expected = match t_is_mined {
            true => ("failed", "failed"),
            false => ("unproven", "completed"),
        };
        assert_eq!((first.as_str(), then.as_str()), expected, "T {word_of_t}");
    }
}

/// The store holds a proof of T of the same block by another path, which
/// computes another root. The one the proof task has checked is kept in its
/// place, and T is completed on it in the write that ends L.
#[tokio::test]
async fn a_checked_proof_takes_the_place_of_one_of_the_same_block_with_another_root() {
    for request in ["none", "nosend", "invalid", "doubleSpend"] {
        let mut s = scene().await;
        s.store.set_services(s.net.clone());
        s.reads("failed", request).await;
        s.pay_later("sending").await;
        let leaf = |at, txid: &str| MerklePathLeaf::new_txid(at, Txid::from_hex(txid).unwrap());
        let other = MerklePath::new(HEIGHT, vec![vec![leaf(0, &s.t), leaf(1, &s.a)]]).unwrap();
        sqlx::query(
            "INSERT INTO proven_txs \
             (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
             VALUES (?1, ?2, 0, '', ?1, ?3, ?4)",
        )
        .bind(&s.t)
        .bind(HEIGHT)
        .bind(other.to_binary().unwrap())
        .bind(&s.raw)
        .execute(s.store.writer())
        .await
        .unwrap();
        s.later_by(10).await;
        let pass = s.store.send_waiting_transactions(Default::default());
        pass.await.unwrap();
        s.store.synchronize_transaction_statuses().await.unwrap();
        assert_eq!(word(&s.store, &s.t).await, "completed", "{request}");
        assert_eq!(s.row_of_later().await.0, "failed", "{request}");
        assert_ne!(s.holder(&s.a).await, "free", "{request}");
    }
}

/// T failed, and its coin A is marked spent on chain with nobody named. Where a
/// block holds T the spend is its own: its proof completes it, whatever its
/// request reads. Where none does T stays failed and A closed.
#[tokio::test]
async fn a_coin_marked_spent_with_nobody_named_is_settled_by_the_proof_of_the_failed_one() {
    for request in ["doubleSpend", "invalid", "unfail"] {
        for mined in [true, false] {
            let mut s = scene().await;
            s.reads("failed", request).await;
            let marked = "INSERT INTO locked_input_checks (output_id, last_verdict) \
                          SELECT output_id, 'spent-proven' FROM outputs WHERE txid = ?";
            sql(&s.store, marked, &s.a).await;
            let closed = "UPDATE outputs SET spendable = 0 WHERE txid = ?";
            sql(&s.store, closed, &s.a).await;
            if !mined {
                s.net = Arc::new(Mined::default());
            }
            s.store.set_services(s.net.clone());
            s.two_days().await;
            let expected = match mined {
                true => ("completed", "T"),
                false => ("failed", "closed"),
            };
            let read = word(&s.store, &s.t).await;
            assert_eq!((read.as_str(), s.holder(&s.a).await), expected, "{request}");
        }
    }
}

/// The way in which the two proofs of one coin are met.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Order {
    /// T completes while the block of L is young; then L's proof has aged.
    TThenL,
    /// T completes and ends L; then L's proof is met.
    TThenEndedL,
    /// L completes; then T's proof is met.
    LThenT,
    /// L's proof is kept and its request completed, its row not yet; T completes,
    /// and then the proof task comes to L's row.
    LAdoptedLast,
}

/// No header can be read.
struct NoHeaders;

#[async_trait::async_trait]
impl ChainTracker for NoHeaders {
    async fn is_valid_root_for_height(&self, _: &str, _: u32) -> Answered<bool> {
        Err(ChainTrackerError::NetworkError("no header service".into()))
    }
    async fn current_height(&self) -> Answered<u32> {
        Ok(HEIGHT + 100)
    }
}

/// T's word and L's, which never both read `completed` and never both have their
/// change counted.
async fn one_of_two(s: &Scene, l: &str, step: &str) -> (String, String) {
    let words = (word(&s.store, &s.t).await, word(&s.store, l).await);
    let counted = (s.change_of(&s.t).await, s.change_of(l).await);
    assert_ne!(
        (words.0.as_str(), words.1.as_str()),
        ("completed", "completed"),
        "{step}"
    );
    assert_ne!(counted, ("counted", "counted"), "{step}");
    words
}

/// T and L, each with a proof that was checked when it came, met in `order`, the
/// words read at each step; and the txid of L.
async fn two_proofs_of_one_coin(order: Order) -> (Scene, String) {
    let mut s = failed().await;
    // An aborted payment whose request reads `nosend` keeps its row open, and
    // nobody counts it.
    assert_eq!(s.change_of(&s.t).await, "open and not counted");
    s.pay_later("unproven").await;
    let l = s.row_of_later().await.2.unwrap();
    let of_l = mined_net::path(&l, HEIGHT + 9).to_binary().unwrap();
    let hash = "dd".repeat(32);
    let proof_of_l = || s.store.ingest_push_proof(&l, &of_l, HEIGHT + 9, &hash);
    let gate = |height| MonitorStorage::set_max_acceptable_proof_height(&s.store, height);
    let read = |step: &'static str| one_of_two(&s, &l, step);
    match order {
        Order::TThenL => {
            gate(HEIGHT).await.unwrap();
            s.named_with_proof(&l, 12_000, HEIGHT + 9).await;
            push(&s).await;
            let words = read("T's proof").await;
            assert_eq!(words, ("completed".into(), "unproven".into()));
            gate(HEIGHT + 9).await.unwrap();
            proof_of_l().await.unwrap();
        }
        Order::TThenEndedL => {
            push(&s).await;
            let words = read("T's proof").await;
            assert_eq!(words, ("completed".into(), "failed".into()));
            proof_of_l().await.unwrap();
        }
        Order::LThenT => {
            proof_of_l().await.unwrap();
            let words = read("L's proof").await;
            assert_eq!(words, ("failed".into(), "completed".into()));
            push(&s).await;
        }
        Order::LAdoptedLast => {
            proof_of_l().await.unwrap();
            let undone = "UPDATE transactions SET status = 'unproven', proven_tx_id = NULL \
                          WHERE txid = ?";
            sql(&s.store, undone, &l).await;
            push(&s).await;
            let words = read("T's proof").await;
            assert_eq!(words, ("completed".into(), "unproven".into()));
            s.store.adopt_unproven_transactions().await.unwrap();
        }
    }
    read("both proofs").await;
    let kept: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM proven_txs WHERE txid IN (?, ?)")
        .bind(&s.t)
        .bind(&l)
        .fetch_one(s.store.pool())
        .await
        .unwrap();
    assert_eq!(kept, 2, "each proof is kept");
    (s, l)
}

/// Whatever the order, the first completed stays so until the headers are asked;
/// then the one they hold is completed, and the other ends as beaten.
async fn two_payments_of_one_coin_never_both_complete(order: Order) {
    for t_is_mined in [true, false] {
        let (s, l) = two_proofs_of_one_coin(order).await;
        let case = format!("{order:?}, the headers hold T: {t_is_mined}");
        let words = one_of_two(&s, &l, &case).await;

        // Where no header can be read both wait as they are.
        s.store.set_services(Arc::new(Mined::default()));
        s.store.set_chain_tracker(Arc::new(NoHeaders)).await;
        s.store.synchronize_transaction_statuses().await.unwrap();
        assert_eq!(one_of_two(&s, &l, &case).await, words, "{case}: no header");

        let (holds, refuted) = match t_is_mined {
            true => ((s.t.clone(), s.raw.clone(), HEIGHT), &l),
            false => ((l.clone(), s.bytes_of(&l).await, HEIGHT + 9), &s.t),
        };
        let headers = Arc::new(AllBut(refuted.clone()));
        s.store.set_chain_tracker(headers).await;
        let net = Arc::new(Mined::with([holds]));
        s.store.set_services(net.clone());
        let expected = match t_is_mined {
            true => ("completed".to_string(), "failed".to_string()),
            false => ("failed".to_string(), "completed".to_string()),
        };
        for pass in 1..=3 {
            s.store.synchronize_transaction_statuses().await.unwrap();
            let read = one_of_two(&s, &l, &case).await;
            assert_eq!(read, expected, "{case}: pass {pass}");
        }
        let s = Scene { net, ..s };
        s.two_days().await;
        assert_eq!(one_of_two(&s, &l, &case).await, expected, "{case}");
        let (stands, ended) = match t_is_mined {
            true => (&s.t, &l),
            false => (&l, &s.t),
        };
        assert_eq!(s.change_of(stands).await, "counted", "{case}");
        assert_ne!(s.change_of(ended).await, "counted", "{case}");
        assert_ne!(s.holder(&s.a).await, "free", "{case}");
        assert!(!offered(&s.store, &s.w, ended).await, "{case}");
    }
}

#[tokio::test]
async fn t_completes_and_then_the_proof_of_a_later_one_has_aged() {
    two_payments_of_one_coin_never_both_complete(Order::TThenL).await;
}

#[tokio::test]
async fn t_completes_and_then_the_proof_of_a_later_one_it_ended_is_met() {
    two_payments_of_one_coin_never_both_complete(Order::TThenEndedL).await;
}

#[tokio::test]
async fn a_later_one_completes_and_then_the_proof_of_t_is_met() {
    two_payments_of_one_coin_never_both_complete(Order::LThenT).await;
}

#[tokio::test]
async fn t_completes_and_then_the_row_of_a_later_one_is_linked_to_its_kept_proof() {
    two_payments_of_one_coin_never_both_complete(Order::LAdoptedLast).await;
}

/// T waits beside L, which is completed, and holds no request, or comes by
/// `internalizeAction`, which refuses it by its status: its proof is kept all
/// the same, and the next pass completes it where the headers hold it.
#[tokio::test]
async fn a_payment_that_waits_is_found_without_a_request() {
    for named in [false, true] {
        let mut s = scene().await;
        s.reads("failed", "none").await;
        s.pay_later("unproven").await;
        let l = s.row_of_later().await.2.unwrap();
        s.named_with_proof(&l, 12_000, HEIGHT + 9).await;
        assert_eq!(word(&s.store, &l).await, "completed");
        if named {
            assert_eq!(s.internalized().await, "refused by its status");
        } else {
            push(&s).await;
        }
        let words = one_of_two(&s, &l, "T's proof").await;
        assert_eq!(words, ("failed".into(), "completed".into()));
        let headers = Arc::new(AllBut(l.clone()));
        s.store.set_chain_tracker(headers).await;
        s.store.set_services(s.net.clone());
        s.store.synchronize_transaction_statuses().await.unwrap();
        let words = one_of_two(&s, &l, "the pass").await;
        assert_eq!(words, ("completed".into(), "failed".into()), "{named}");
    }
}

/// T is completed and ended L, whose own proof waits. The reorganisation task
/// takes T's proof back before the proof task runs: L completes at its next
/// pass, and ends T.
#[tokio::test]
async fn a_payment_that_waits_completes_once_the_other_is_taken_back() {
    let (s, l) = two_proofs_of_one_coin(Order::TThenEndedL).await;
    s.store
        .set_chain_tracker(Arc::new(AllBut(s.t.clone())))
        .await;
    s.store.set_services(Arc::new(Mined::default()));
    MonitorStorage::demote_stale_proof(&s.store, &s.t)
        .await
        .unwrap();
    s.store.synchronize_transaction_statuses().await.unwrap();
    let words = one_of_two(&s, &l, "the pass").await;
    assert_eq!(words, ("failed".into(), "completed".into()));
}

/// L reads `completed` and the store holds no proof of it, as an earlier
/// version left one: it gives way to T, whose proof the headers hold.
#[tokio::test]
async fn a_completed_payment_with_no_proof_gives_way_to_one_the_headers_hold() {
    let mut s = failed().await;
    s.pay_later("unproven").await;
    let l = s.row_of_later().await.2.unwrap();
    let completed = "UPDATE transactions SET status = 'completed' WHERE txid = ?";
    sql(&s.store, completed, &l).await;
    push(&s).await;
    let words = one_of_two(&s, &l, "T's proof").await;
    assert_eq!(words, ("failed".into(), "completed".into()));
    s.store.set_services(s.net.clone());
    s.store.synchronize_transaction_statuses().await.unwrap();
    let words = one_of_two(&s, &l, "the pass").await;
    assert_eq!(words, ("completed".into(), "failed".into()));
}
