//! WHAT STANDS HOLDS ITS COINS, AND ONE COIN IS COUNTED ONCE (#967).
//!
//! The histories: no date decides whether a coin is spent; every way back
//! of a transaction that had ended is recorded; a release frees a coin only
//! in the write that ends the transaction it was held for; of two standing
//! payments that share a coin one is offered; and a payment built on an
//! ended one is not offered, unless its own proof shows the other mined. A
//! payment the network took after its abort pays for the next action from its
//! change (#969); and a success reported for an ended payment brings it back
//! whole or changes nothing, and leaves no request asked about for ever (#992).
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::monitor::tasks::CheckForProofsTask;
use bsv_wallet_toolbox_rs::monitor::MonitorTask;
use bsv_wallet_toolbox_rs::services::mock::{MockErrorKind, MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{GetStatusForTxidsResult, TxStatusDetail};
use bsv_wallet_toolbox_rs::storage::broadcast::BroadcastOutcome;
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, WalletServices, WalletStorageProvider, WalletStorageWriter,
};
use standing::*;

// ---- no date decides

/// Two devices of one wallet, honest clocks. A gives X up; B sees it mined;
/// A pays Y with the coin `gap` minutes later; B's rows reach A; A gives Y
/// up. X spent the coin whatever the hour.
#[tokio::test]
async fn a_coin_a_synced_transaction_spent_is_opened_by_no_abort_whatever_its_date() {
    for gap in [0, 5, 30, 60, 60 * 24 * 40] {
        let root = PrivateKey::random();
        let identity = root.public_key().to_hex();
        let (a, wa) = open(&root, "1").await;
        let (b, _wb) = open(&root, "2").await;
        let fund = fund(&root, &wa, SUFFIXES[0]).await;
        let x = pay(&wa, 1000).await;
        sync(&a, &b, &identity).await;
        for store in [&a, &b] {
            pass(store, 2).await;
        }
        abort(&wa, &x).await;
        for store in [&a, &b] {
            pass(store, 2).await;
        }
        seen(&b, &x).await;
        mined(&b, &x).await;
        for store in [&a, &b] {
            pass(store, gap).await;
        }
        let y = pay(&wa, 1100).await;
        sync(&b, &a, &identity).await;
        assert_eq!(word(&a, &x).await, "completed", "gap {gap}");
        abort(&wa, &y).await;
        assert_eq!(coin(&a, &fund).await, (false, Some(x)), "gap {gap}");
        assert!(!offered(&a, &wa, &fund).await, "gap {gap}");
    }
}

/// One store whose host's clock was set back when X was seen on the network.
#[tokio::test]
async fn a_clock_set_back_opens_no_spent_coin() {
    for back in ["-5 minutes", "-30 minutes", "-400 days"] {
        let (store, w, funds) = funded(1).await;
        let x = pay(&w, 1000).await;
        abort(&w, &x).await;
        let y = pay(&w, 1100).await;
        seen(&store, &x).await;
        sqlx::query(
            "UPDATE transactions SET created_at = datetime(created_at, ?1), \
             updated_at = datetime(updated_at, ?1) WHERE txid = ?2",
        )
        .bind(back)
        .bind(&x)
        .execute(store.writer())
        .await
        .unwrap();
        abort(&w, &y).await;
        assert_eq!(coin(&store, &funds[0]).await, (false, Some(x)), "{back}");
    }
}

// ---- every way back writes the record

/// The ways a transaction this store had ended comes to stand again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Back {
    /// A status frame.
    Frame,
    /// The answer to its own post.
    Answer,
    /// The unfail task, on a status source's word.
    Unfail,
    /// Another device's row, brought by a sync.
    Sync,
    /// A checked proof.
    Proof,
}

/// X is given up, E takes its coin and is taken by the network, X comes back
/// by each way: one of the two changes is offered. Until X is mined it is
/// E's, which holds the coin; X mined, E has ended.
#[tokio::test]
async fn every_way_back_is_recorded_beside_the_payment_that_holds_the_coin() {
    for back in [
        Back::Frame,
        Back::Answer,
        Back::Unfail,
        Back::Sync,
        Back::Proof,
    ] {
        let root = PrivateKey::random();
        let identity = root.public_key().to_hex();
        let (store, w) = open(&root, "1").await;
        let (other, _w) = open(&root, "2").await;
        let fund = fund(&root, &w, SUFFIXES[0]).await;
        let x = pay(&w, 1000).await;
        sync(&store, &other, &identity).await;
        abort(&w, &x).await;
        let e = pay(&w, 5000).await;
        seen(&store, &e).await;
        assert_eq!(listed(&w).await, only(&[&e]), "{back:?}");
        match back {
            Back::Frame => seen(&store, &x).await,
            Back::Answer => {
                store
                    .update_transaction_status_after_broadcast(&x, &BroadcastOutcome::Success)
                    .await
                    .unwrap();
            }
            Back::Unfail => {
                sql(
                    &store,
                    "UPDATE proven_tx_reqs SET status = 'unfail' WHERE txid = ?",
                    &x,
                )
                .await;
                store.set_services(Arc::new(holding(&x, "known")) as Arc<dyn WalletServices>);
                MonitorStorage::un_fail(&store).await.unwrap();
                // The unfail task opens the transaction's own outputs later.
                sql(
                    &store,
                    "UPDATE outputs SET spendable = 1 WHERE change = 1 AND txid = ?",
                    &x,
                )
                .await;
            }
            Back::Sync => {
                tokio::time::sleep(Duration::from_millis(20)).await;
                seen(&other, &x).await;
                sync(&other, &store, &identity).await;
            }
            Back::Proof => mined(&store, &x).await,
        }
        let (x_reads, e_reads) = match back {
            Back::Proof => ("completed", "failed"),
            _ => ("unproven", "unproven"),
        };
        assert_eq!(word(&store, &x).await, x_reads, "{back:?}");
        assert_eq!(word(&store, &e).await, e_reads, "{back:?}");
        assert_eq!(coin(&store, &fund).await, (false, Some(e.clone())));
        let offered = if back == Back::Proof { &x } else { &e };
        assert_eq!(listed(&w).await, only(&[offered]), "{back:?}");
        // Both changes together are never one payment's.
        assert!(sources(&store, &w, 10_000).await.is_err(), "{back:?}");
    }
}

/// Services whose status sources answer `word` for `txid`.
fn holding(txid: &str, word: &str) -> MockWalletServices {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(true))
        .get_status_for_txids_response(MockResponse::Success(status_of(txid, word)))
        .build()
}

fn status_of(txid: &str, word: &str) -> GetStatusForTxidsResult {
    GetStatusForTxidsResult {
        heard: Vec::new(),
        name: "status".into(),
        status: "success".into(),
        error: None,
        results: vec![TxStatusDetail::new(txid, word, Some(3))],
    }
}

/// Two devices paid with one coin, neither knowing of the other: each new
/// row a sync brings is one of two standing payments too, whichever row of
/// the coin is the newer.
#[tokio::test]
async fn a_payment_a_sync_brings_is_recorded_beside_the_one_held_here() {
    for theirs_newer in [false, true] {
        let root = PrivateKey::random();
        let identity = root.public_key().to_hex();
        let (a, wa) = open(&root, "1").await;
        let (b, wb) = open(&root, "2").await;
        let fund = fund(&root, &wa, SUFFIXES[0]).await;
        sync(&a, &b, &identity).await;
        // A node's word is this store's own: a sync carries none.
        seen(&b, &fund).await;
        let (x, e);
        if theirs_newer {
            e = pay(&wa, 5000).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            x = pay(&wb, 1000).await;
        } else {
            x = pay(&wb, 1000).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            e = pay(&wa, 5000).await;
        }
        seen(&a, &e).await;
        seen(&b, &x).await;
        sync(&b, &a, &identity).await;
        assert_eq!(word(&a, &x).await, "unproven");
        let holder = coin(&a, &fund).await.1.unwrap();
        assert!(holder == x || holder == e);
        assert_eq!(listed(&wa).await, only(&[&holder]), "{theirs_newer}");
    }
}

// ---- a release ends what it frees

/// P is refused by a broadcaster; U, made on P's change and a coin from
/// outside, is not signed yet. U ends with the chain, in the write that
/// gives its outside coin back, and can no longer be signed.
#[tokio::test]
async fn an_unsigned_child_ends_with_the_chain_that_frees_its_coin() {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let first = fund(&root, &w, SUFFIXES[0]).await;
    mined_at(&store, &first, HEIGHT + 1).await;
    let p = pay(&w, 1000).await;
    seen(&store, &p).await;
    let outside = fund(&root, &w, SUFFIXES[1]).await;
    mined_at(&store, &outside, HEIGHT + 2).await;
    let u = unsigned(&w, 12_000).await;
    assert!(!coin(&store, &outside).await.0);
    not_yet_answered(&store, &p).await;
    store
        .retire_poisoned_chain(&unspent(), &p, "invalid", true)
        .await
        .unwrap();
    let ended: String =
        sqlx::query_scalar("SELECT status FROM transactions ORDER BY transaction_id DESC LIMIT 1")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(ended, "failed", "U spends an output that can never exist");
    assert_eq!(coin(&store, &outside).await, (true, None));
    let next = pay(&w, 8000).await;
    assert_eq!(coin(&store, &outside).await, (false, Some(next.clone())));
    let args = SignActionArgs {
        spends: Default::default(),
        reference: to_base64(&u),
        options: None,
    };
    assert!(w.sign_action(args, APP).await.is_err());
    assert_eq!(coin(&store, &outside).await, (false, Some(next)));
}

// ---- any two standing payments that share a coin

/// X2 and Y are given up in turn and X1, kept by its caller, holds the coin;
/// then X2 is seen, and Y. X1 ends, X2 is mined, and then X2's block is gone.
#[tokio::test]
async fn of_three_on_one_coin_one_is_offered() {
    let (store, w, funds) = funded(1).await;
    let x2 = pay(&w, 1000).await;
    abort(&w, &x2).await;
    let y = pay(&w, 1100).await;
    abort(&w, &y).await;
    let x1 = pay(&w, 5000).await;
    seen(&store, &x2).await;
    assert_eq!(coin(&store, &funds[0]).await, (false, Some(x1.clone())));
    assert_eq!(listed(&w).await, only(&[&x1]), "X1 holds the coin");
    seen(&store, &y).await;
    assert_eq!(listed(&w).await, only(&[&x1]), "a third stands");
    // X1 ends with its coin still locked: of the two left one is offered.
    not_yet_answered(&store, &x1).await;
    MonitorStorage::mark_transaction_rejected(&store, &x1, false)
        .await
        .unwrap();
    assert_eq!(word(&store, &x1).await, "failed");
    assert_eq!(listed(&w).await.len(), 1);
    mined(&store, &x2).await;
    assert_eq!(listed(&w).await, only(&[&x2]), "X2 is mined");
    assert_eq!(word(&store, &y).await, "failed", "Y cannot be");
    MonitorStorage::demote_stale_proof(&store, &x2)
        .await
        .unwrap();
    assert_eq!(listed(&w).await, only(&[&x2]), "X2 alone stands");
}

/// E, kept by its caller, holds the coin T spends, and ends when T is mined. A
/// reorganisation takes T's proof back: T stands unproven, its change is the one
/// offered, before and after it is mined again, and E stays ended.
#[tokio::test]
async fn a_reorganisation_leaves_the_offer_with_the_one_that_was_mined() {
    let (store, w, _) = funded(1).await;
    let t = pay(&w, 1000).await;
    abort(&w, &t).await;
    let e = pay(&w, 5000).await;
    mined(&store, &t).await;
    assert_eq!(listed(&w).await, only(&[&t]));
    assert_eq!(word(&store, &e).await, "failed");
    MonitorStorage::demote_stale_proof(&store, &t)
        .await
        .unwrap();
    assert_eq!(word(&store, &t).await, "unproven");
    assert_eq!(listed(&w).await, only(&[&t]));
    mined(&store, &t).await;
    assert_eq!(listed(&w).await, only(&[&t]));
    assert_eq!(word(&store, &e).await, "failed");
}

// ---- a payment built on an ended one

/// P spends the first coin, C spends P's change and the second coin.
async fn family() -> (StorageSqlx, W, Vec<String>, String, String) {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    let first = fund(&root, &w, SUFFIXES[0]).await;
    let p = pay(&w, 1000).await;
    seen(&store, &p).await;
    let second = fund(&root, &w, SUFFIXES[1]).await;
    let c = pay(&w, 12_000).await;
    let of_p: (bool, Option<String>) = sqlx::query_as(
        "SELECT o.spendable, t.txid FROM outputs o JOIN transactions t ON t.transaction_id = o.spent_by \
         WHERE o.change = 1 AND o.txid = ? LIMIT 1",
    )
    .bind(&p)
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(of_p, (false, Some(c.clone())));
    assert_eq!(coin(&store, &second).await, (false, Some(c.clone())));
    (store, w, vec![first, second], p, c)
}

/// How P ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    Aborted,
    Retired,
    Rejected,
}

/// P ends, a broadcaster takes its child C, E holds P's coin: C's change is
/// not offered while P is ended, C's own coin stays C's, and P is not raised.
#[tokio::test]
async fn the_change_of_a_payment_built_on_an_ended_one_is_not_offered() {
    for how in [Ended::Aborted, Ended::Retired, Ended::Rejected] {
        let (store, w, funds, p, c) = family().await;
        abort(&w, &c).await;
        not_yet_answered(&store, &p).await;
        match how {
            Ended::Aborted => abort(&w, &p).await,
            Ended::Retired => {
                store
                    .retire_poisoned_chain(&unspent(), &p, "invalid", true)
                    .await
                    .unwrap();
            }
            Ended::Rejected => {
                MonitorStorage::mark_transaction_rejected(&store, &p, false)
                    .await
                    .unwrap();
                sql(&store, FREE_THE_COINS_OF, &p).await;
            }
        }
        assert_eq!(coin(&store, &funds[0]).await, (true, None), "{how:?}");
        seen(&store, &c).await;
        assert_eq!(word(&store, &c).await, "unproven", "{how:?}");
        assert_eq!(word(&store, &p).await, "failed", "{how:?}");
        assert_eq!(
            coin(&store, &funds[1]).await,
            (false, Some(c.clone())),
            "{how:?}"
        );
        assert_eq!(listed(&w).await, only(&[&funds[0]]), "{how:?}");
        assert!(!offered(&store, &w, &c).await, "{how:?}");
        // E takes P's coin: only its change is offered.
        let e = pay(&w, 1100).await;
        seen(&store, &e).await;
        assert_eq!(listed(&w).await, only(&[&e]), "{how:?}");
        // P stands again: E holds its coin, so P and C are withheld still.
        seen(&store, &p).await;
        assert_eq!(listed(&w).await, only(&[&e]), "{how:?}");
        // E is dead: the coin is P's and C's change is offered.
        sql(
            &store,
            "DELETE FROM broadcast_seen WHERE status <> 'rejected' AND txid = ?",
            &e,
        )
        .await;
        not_yet_answered(&store, &e).await;
        abort(&w, &e).await;
        assert_eq!(word(&store, &p).await, "unproven", "{how:?}");
        assert_eq!(listed(&w).await, only(&[&c]), "{how:?}");
    }
}

/// P ended on a proven spend of its coin by a stranger, C taken after: P is
/// not raised and C's change is not offered.
#[tokio::test]
async fn a_child_of_a_parent_a_stranger_beat_is_not_offered() {
    let (store, w, funds, p, c) = family().await;
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    store
        .retire_undeliverable_txid(&unspent(), &p, "doubleSpend")
        .await
        .unwrap();
    let mark = "UPDATE locked_input_checks SET last_verdict = 'spent-proven' \
                WHERE output_id = (SELECT output_id FROM outputs WHERE txid = ?)";
    sql(&store, mark, &funds[0]).await;
    seen(&store, &c).await;
    assert_eq!(word(&store, &c).await, "unproven");
    assert_eq!(word(&store, &p).await, "failed");
    assert_eq!(listed(&w).await, BTreeSet::new());
    assert!(!coin(&store, &funds[0]).await.0);
    assert_eq!(coin(&store, &funds[1]).await, (false, Some(c)));
}

const FREE_THE_COINS_OF: &str = "UPDATE outputs SET spendable = 1, spent_by = NULL \
     WHERE spent_by = (SELECT transaction_id FROM transactions WHERE txid = ?)";

/// P ends under a child that stands. A broadcaster's word ends neither, C
/// having been taken with P in its bundle; a host that writes P `failed`
/// leaves C, whose change the next review withholds.
#[tokio::test]
async fn the_change_of_a_standing_child_is_withheld_when_its_parent_ends() {
    let (store, w, funds, p, c) = family().await;
    seen(&store, &c).await;
    assert_eq!(listed(&w).await, only(&[&c]));
    let told = MonitorStorage::mark_transaction_rejected(&store, &p, false);
    assert!(!told.await.unwrap(), "a hint");
    assert_eq!(word(&store, &p).await, "unproven");
    assert_eq!(listed(&w).await, only(&[&c]));
    for statement in [
        "UPDATE transactions SET status = 'failed' WHERE txid = ?",
        "UPDATE proven_tx_reqs SET status = 'invalid' WHERE txid = ?",
    ] {
        sql(&store, statement, &p).await;
    }
    MonitorStorage::review_status(&store).await.unwrap();
    assert_eq!(word(&store, &c).await, "unproven");
    assert_eq!(listed(&w).await, BTreeSet::new());
    assert_eq!(coin(&store, &funds[1]).await, (false, Some(c)));
}

/// C was handed to a broadcaster and not answered; or C is not sent and its
/// own child was taken. P went in the bundle with it, so its abort is
/// refused, and C's coin from outside stays held.
#[tokio::test]
async fn the_abort_of_a_parent_leaves_the_childs_coin_held() {
    for grandchild in [false, true] {
        let (store, w, funds, p, c) = family().await;
        if grandchild {
            // C is built and not sent; its change funds G, which is taken.
            sql(
                &store,
                "UPDATE transactions SET status = 'unproven' WHERE txid = ?",
                &c,
            )
            .await;
            let g = pay(&w, 1000).await;
            sql(
                &store,
                "UPDATE transactions SET status = 'nosend' WHERE txid = ?",
                &c,
            )
            .await;
            seen(&store, &g).await;
        } else {
            not_yet_answered(&store, &c).await;
            sql(
                &store,
                "INSERT INTO broadcast_seen (txid, provider, status) VALUES (?, 'arc', 'handed')",
                &c,
            )
            .await;
        }
        not_yet_answered(&store, &p).await;
        let refused = try_abort(&w, &p).await.unwrap_err();
        assert!(refused.contains("is held"), "{refused}");
        assert_eq!(word(&store, &p).await, "sending");
        let (spendable, by) = coin(&store, &funds[1]).await;
        assert!(!spendable, "grandchild {grandchild}");
        assert_eq!(by, Some(c), "grandchild {grandchild}");
        assert!(!offered(&store, &w, &funds[1]).await);
    }
}

// ---- a child mined shows its parents

/// P is given up, its coin is free, and C, built on P, is mined: P was in
/// the chain ahead of it. No input of P is offered, C's change is, P's end
/// is no longer the user's to say, and P's own proof is asked for until it
/// is stored.
#[tokio::test]
async fn a_mined_child_shows_its_ended_parent() {
    let (store, w, funds, p, c) = family().await;
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    abort(&w, &p).await;
    assert_eq!(coin(&store, &funds[0]).await, (true, None));
    mined(&store, &c).await;
    assert_eq!(word(&store, &c).await, "completed");
    assert!(!coin(&store, &funds[0]).await.0, "P spent it on the chain");
    assert_eq!(listed(&w).await, only(&[&c]));
    assert!(offered(&store, &w, &c).await);
    assert!(!offered(&store, &w, &funds[0]).await);
    assert!(try_abort(&w, &p).await.is_err());

    // No pass of the monitor opens it, though a provider reads it unspent.
    for _ in 0..3 {
        sql(
            &store,
            "UPDATE locked_input_checks SET next_check_at = ?",
            "2000-01-01T00:00:00+00:00",
        )
        .await;
        MonitorStorage::un_fail(&store).await.unwrap();
        MonitorStorage::review_status(&store).await.unwrap();
    }
    assert!(!coin(&store, &funds[0]).await.0);
    assert_eq!(listed(&w).await, only(&[&c]));

    // The ask: a proof ask, kept over a fault, never a post.
    assert_eq!(request(&store, &p).await.as_deref(), Some("unmined"));
    let down = MockResponse::Error(MockErrorKind::ServiceError, "down".into());
    let services = Arc::new(
        MockWalletServices::builder()
            .is_utxo_response(MockResponse::Success(true))
            .get_status_for_txids_response(MockResponse::Sequence(vec![
                down,
                MockResponse::Success(status_of(&p, "unknown")),
                MockResponse::Success(with_proof(&p)),
            ]))
            .build(),
    );
    store.set_services(services.clone() as Arc<dyn WalletServices>);
    for ask in 0..2 {
        MonitorStorage::synchronize_transaction_statuses(&store)
            .await
            .unwrap();
        MonitorStorage::review_status(&store).await.unwrap();
        assert_eq!(
            request(&store, &p).await.as_deref(),
            Some("unmined"),
            "ask {ask}"
        );
        assert_eq!(services.call_count("get_status_for_txids"), ask + 1);
    }
    // A broadcaster's refusal of P says nothing against the chain.
    MonitorStorage::mark_transaction_rejected(&store, &p, false)
        .await
        .unwrap();
    assert_eq!(request(&store, &p).await.as_deref(), Some("unmined"));
    MonitorStorage::send_waiting_transactions(&store, Duration::ZERO)
        .await
        .unwrap();
    MonitorStorage::synchronize_transaction_statuses(&store)
        .await
        .unwrap();
    assert_eq!(word(&store, &p).await, "completed");
    assert_eq!(coin(&store, &funds[0]).await, (false, Some(p)));
    assert_eq!(services.call_count("post_beef"), 0);
    assert_eq!(listed(&w).await, only(&[&c]));
}

fn with_proof(txid: &str) -> GetStatusForTxidsResult {
    let mut answer = status_of(txid, "mined");
    let detail = &mut answer.results[0];
    detail.merkle_path = Some(hex::encode(path_of(txid)));
    detail.block_height = Some(HEIGHT);
    detail.block_hash = Some("cc".repeat(32));
    answer
}

/// P is only built (or its post is out) when C is mined: P cannot be given
/// up, by the wallet or by a host's word, and is asked for.
#[tokio::test]
async fn a_mined_child_refuses_the_abort_of_its_parent() {
    for word_of_p in ["nosend", "sending"] {
        let (store, w, funds, p, c) = family().await;
        not_yet_answered(&store, &p).await;
        sqlx::query("UPDATE transactions SET status = ? WHERE txid = ?")
            .bind(word_of_p)
            .bind(&p)
            .execute(store.writer())
            .await
            .unwrap();
        sqlx::query("UPDATE proven_tx_reqs SET status = ? WHERE txid = ?")
            .bind(word_of_p)
            .bind(&p)
            .execute(store.writer())
            .await
            .unwrap();
        mined(&store, &c).await;
        assert_eq!(request(&store, &p).await.as_deref(), Some("unmined"));
        assert!(try_abort(&w, &p).await.is_err(), "{word_of_p}");
        assert!(store
            .retire_undeliverable_txid(&unspent(), &p, "invalid")
            .await
            .is_err());
        MonitorStorage::abort_abandoned(&store, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(word(&store, &p).await, word_of_p);
        assert_eq!(coin(&store, &funds[0]).await, (false, Some(p)));
        assert_eq!(listed(&w).await, only(&[&c]));
    }
}

/// E took P's coin before C was mined: P spent it on the chain, so E's
/// change is worth nothing and C's is offered.
#[tokio::test]
async fn a_mined_child_outranks_the_payment_that_took_its_parents_coin() {
    let (store, w, funds, p, c) = family().await;
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    abort(&w, &p).await;
    let e = pay(&w, 1100).await;
    seen(&store, &e).await;
    let taken = coin(&store, &funds[0]).await;
    assert_eq!(taken, (false, Some(e.clone())));
    mined(&store, &c).await;
    assert_eq!(listed(&w).await, only(&[&c]));
    // E given up: the coin does not come back.
    not_yet_answered(&store, &e).await;
    abort(&w, &e).await;
    assert!(!coin(&store, &funds[0]).await.0);
    assert_eq!(listed(&w).await, only(&[&c]));
    let _ = p;
}

/// G, C's child, is mined: C and P are both shown, both ended.
#[tokio::test]
async fn a_mined_grandchild_shows_the_whole_line() {
    let (store, w, funds, p, c) = family().await;
    seen(&store, &c).await;
    let g = pay(&w, 1000).await;
    abort(&w, &g).await;
    not_yet_answered(&store, &c).await;
    abort(&w, &c).await;
    not_yet_answered(&store, &p).await;
    abort(&w, &p).await;
    assert_eq!(listed(&w).await, only(&[&funds[0], &funds[1]]));
    mined(&store, &g).await;
    assert_eq!(listed(&w).await, only(&[&g]));
    for fund in &funds {
        assert!(!coin(&store, fund).await.0);
        assert!(!offered(&store, &w, fund).await);
    }
    for txid in [&p, &c] {
        assert_eq!(request(&store, txid).await.as_deref(), Some("unmined"));
    }
}

/// A stranger's proven spend is on record at P's coin (`spent-proven`), then
/// its proof is gone, neither proven nor shown dead, and C is mined: the
/// coin is not offered. This crate never takes the mark back, so the walk in
/// which the stranger is shown dead and the coin freed has no state here; a
/// mark taken away by hand opens nothing either.
#[tokio::test]
async fn a_strangers_spend_of_a_shown_parents_coin_opens_nothing() {
    for mark_gone in [false, true] {
        let (store, w, funds, p, c) = family().await;
        abort(&w, &c).await;
        not_yet_answered(&store, &p).await;
        store
            .retire_undeliverable_txid(&unspent(), &p, "doubleSpend")
            .await
            .unwrap();
        assert_eq!(word(&store, &p).await, "failed");
        let mark = "UPDATE locked_input_checks SET last_verdict = 'spent-proven' \
                    WHERE output_id = (SELECT output_id FROM outputs WHERE txid = ?)";
        sql(&store, mark, &funds[0]).await;
        mined(&store, &c).await;
        if mark_gone {
            let gone = "DELETE FROM locked_input_checks \
                        WHERE output_id = (SELECT output_id FROM outputs WHERE txid = ?)";
            sql(&store, gone, &funds[0]).await;
        }
        for _ in 0..2 {
            sql(
                &store,
                "UPDATE locked_input_checks SET next_check_at = ?",
                "2000-01-01T00:00:00+00:00",
            )
            .await;
            MonitorStorage::un_fail(&store).await.unwrap();
        }
        assert!(!coin(&store, &funds[0]).await.0, "mark gone {mark_gone}");
        assert!(!offered(&store, &w, &funds[0]).await);
        assert_eq!(listed(&w).await, only(&[&c]));
    }
}

// ---- a take after an abort gives the change back

/// A payment kept (`noSend`) and given up, which the network took after all:
/// its change is the wallet's again, also where the Monitor's review closed
/// the outputs in between, and stays so once it is mined.
#[tokio::test]
async fn the_change_of_a_kept_payment_comes_back_with_it_after_a_review() {
    for reviewed in [false, true] {
        let (store, w, _) = funded(1).await;
        let x = pay(&w, 1000).await;
        assert_eq!(listed(&w).await, only(&[&x]));
        abort(&w, &x).await;
        assert!(!listed(&w).await.contains(&x));
        if reviewed {
            MonitorStorage::review_status(&store).await.unwrap();
        }
        seen(&store, &x).await;
        assert_eq!(word(&store, &x).await, "unproven");
        assert_eq!(listed(&w).await, only(&[&x]), "reviewed: {reviewed}");
        mined(&store, &x).await;
        assert_eq!(listed(&w).await, only(&[&x]), "reviewed: {reviewed}");
    }
}

/// The change of `txid`: its one outpoint and its satoshis.
async fn change_of(store: &StorageSqlx, txid: &str) -> (Outpoint, u64) {
    let rows: Vec<(u32, i64)> =
        sqlx::query_as("SELECT vout, satoshis FROM outputs WHERE change = 1 AND txid = ?")
            .bind(txid)
            .fetch_all(store.pool())
            .await
            .unwrap();
    let [(vout, satoshis)] = rows[..] else {
        panic!("one change output: {rows:?}")
    };
    ((txid.to_string(), vout), satoshis as u64)
}

type Outpoint = (String, u32);

/// The outpoints the signed bytes of `txid` spend.
async fn spent_by(store: &StorageSqlx, txid: &str) -> Vec<Outpoint> {
    let raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let tx = Transaction::from_binary(&raw).unwrap();
    let inputs = tx.inputs().iter();
    inputs
        .map(|i| {
            let source = i.get_source_txid().unwrap().to_string();
            (source, i.source_output_index)
        })
        .collect()
}

/// The same payment after the take, and after its proof, its change the one
/// coin of the wallet: the balance is that change once, an action is funded by
/// it, and then the balance is the action's own change.
#[tokio::test]
async fn the_change_of_a_kept_payment_funds_an_action_once_it_is_back() {
    for reviewed in [false, true] {
        for proven in [false, true] {
            let case = format!("reviewed: {reviewed}, proven: {proven}");
            let (store, w, _) = funded(1).await;
            let x = pay(&w, 1000).await;
            abort(&w, &x).await;
            if reviewed {
                MonitorStorage::review_status(&store).await.unwrap();
            }
            seen(&store, &x).await;
            if proven {
                mined(&store, &x).await;
            }
            let (change, satoshis) = change_of(&store, &x).await;
            assert_eq!(w.balance().await.unwrap().total, satoshis, "{case}");
            let next = pay(&w, 3000).await;
            assert_eq!(spent_by(&store, &next).await, [change], "{case}");
            let (_, left) = change_of(&store, &next).await;
            assert_eq!(w.balance().await.unwrap().total, left, "{case}");
        }
    }
}

// ---- a success reported for an ended payment

/// A host's word that a post of `txid` succeeded, naming no broadcaster.
async fn reported(store: &StorageSqlx, txid: &str) {
    store
        .update_transaction_status_after_broadcast(txid, &BroadcastOutcome::Success)
        .await
        .unwrap();
}

/// Every transaction, request and output of the store as its words read, what
/// is listed and the balance.
async fn everything(store: &StorageSqlx, w: &W) -> Vec<String> {
    let mut all: Vec<String> = sqlx::query_scalar(
        "SELECT 'transaction ' || txid || ' ' || status FROM transactions \
         UNION ALL SELECT 'request ' || txid || ' ' || status FROM proven_tx_reqs \
         UNION ALL SELECT 'output ' || txid || '.' || vout || ' ' || spendable || ' ' \
           || COALESCE(spent_by, 'unspent') FROM outputs ORDER BY 1",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    all.push(format!("listed {:?}", listed(w).await));
    all.push(format!("balance {}", w.balance().await.unwrap().total));
    all
}

/// The requests that wait beside rows that are all ended, by txid and word.
async fn waiting_for_nothing(store: &StorageSqlx) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT r.txid, r.status FROM proven_tx_reqs r \
         WHERE r.status NOT IN ('completed', 'invalid', 'doubleSpend', 'failed') \
           AND NOT EXISTS (SELECT 1 FROM transactions t \
                           WHERE t.txid = r.txid AND t.status <> 'failed')",
    )
    .fetch_all(store.pool())
    .await
    .unwrap()
}

/// X, ended by `abortAction`: its row `failed`, its request `invalid`.
async fn ended_by_its_abort(store: &StorageSqlx, w: &W) -> String {
    let x = pay(w, 1000).await;
    abort(w, &x).await;
    assert_eq!(word(store, &x).await, "failed");
    assert_eq!(request(store, &x).await.as_deref(), Some("invalid"));
    x
}

/// X's coin is free when the success is reported: X is back whole. Its row and
/// its request live, it holds its coin, and its change is listed and funds the
/// next action.
#[tokio::test]
async fn a_success_reported_for_an_ended_payment_whose_coin_is_free_brings_it_back_whole() {
    let (store, w, funds) = funded(1).await;
    let x = ended_by_its_abort(&store, &w).await;
    assert_eq!(coin(&store, &funds[0]).await, (true, None));
    assert_eq!(listed(&w).await, only(&[&funds[0]]));
    reported(&store, &x).await;
    assert_eq!(waiting_for_nothing(&store).await, []);
    assert_eq!(word(&store, &x).await, "unproven");
    assert_eq!(request(&store, &x).await.as_deref(), Some("unmined"));
    assert_eq!(coin(&store, &funds[0]).await, (false, Some(x.clone())));
    assert_eq!(listed(&w).await, only(&[&x]));
    assert!(!offered(&store, &w, &funds[0]).await);
    let (change, satoshis) = change_of(&store, &x).await;
    assert_eq!(w.balance().await.unwrap().total, satoshis);
    let next = pay(&w, 3000).await;
    assert_eq!(spent_by(&store, &next).await, [change]);
}

/// X ended, and Y, a later payment of its coin, in a block.
async fn beaten_in_a_block() -> (StorageSqlx, W, String, String, String) {
    let (store, w, funds) = funded(1).await;
    let x = ended_by_its_abort(&store, &w).await;
    let y = pay(&w, 1100).await;
    mined(&store, &y).await;
    let fund = funds[0].clone();
    assert_eq!(coin(&store, &fund).await, (false, Some(y.clone())));
    (store, w, fund, x, y)
}

/// X's coin is spent by a payment a block holds when the success is reported:
/// nothing changes, and the next action is funded by that payment's change.
#[tokio::test]
async fn a_success_reported_for_an_ended_payment_a_block_has_beaten_changes_nothing() {
    let (store, w, fund, x, y) = beaten_in_a_block().await;
    let before = everything(&store, &w).await;
    reported(&store, &x).await;
    assert_eq!(waiting_for_nothing(&store).await, []);
    assert_eq!(everything(&store, &w).await, before);
    assert_eq!(word(&store, &x).await, "failed");
    assert_eq!(request(&store, &x).await.as_deref(), Some("invalid"));
    assert_eq!(listed(&w).await, only(&[&y]));
    for ended in [&x, &fund] {
        assert!(!offered(&store, &w, ended).await);
    }
    let (change, _) = change_of(&store, &y).await;
    let next = pay(&w, 3000).await;
    assert_eq!(spent_by(&store, &next).await, [change]);
}

/// The Monitor's proof task over services that know every one of `held` and
/// have a proof of none; every status read by txid is on their record.
struct Blocks {
    store: StorageSqlx,
    services: Arc<MockWalletServices>,
    task: CheckForProofsTask<StorageSqlx, MockWalletServices>,
    height: u32,
}

impl Blocks {
    fn over(store: &StorageSqlx, held: &[&String]) -> Self {
        let mut answer = status_of(held[0], "known");
        let details = held.iter().map(|t| TxStatusDetail::new(*t, "known", None));
        answer.results = details.collect();
        let services = Arc::new(
            MockWalletServices::builder()
                .get_status_for_txids_response(MockResponse::Success(answer))
                .build(),
        );
        store.set_services(services.clone() as Arc<dyn WalletServices>);
        Self {
            store: store.clone(),
            task: CheckForProofsTask::new(Arc::new(store.clone()), services.clone()),
            services,
            height: HEIGHT,
        }
    }

    /// `blocks` new blocks, the task run at each: how often each block read
    /// the status of each of `txids`.
    async fn reads<const N: usize>(
        &mut self,
        blocks: usize,
        txids: [&String; N],
    ) -> [Vec<usize>; N] {
        let mut reads = txids.map(|_| Vec::new());
        for _ in 0..blocks {
            self.height += 1;
            MonitorStorage::set_max_acceptable_proof_height(&self.store, self.height)
                .await
                .unwrap();
            self.services.reset_history();
            self.task.trigger();
            let ran = self.task.run().await.unwrap();
            assert!(ran.errors.is_empty(), "{:?}", ran.errors);
            let calls = self.services.call_history();
            for (txid, read) in txids.iter().zip(&mut reads) {
                let asked = calls
                    .iter()
                    .filter(|c| c.method == "get_status_for_txids" && c.args[0].contains(*txid));
                read.push(asked.count());
            }
        }
        reads
    }
}

/// Twelve blocks after the report that changed nothing: no status read of X.
/// The coin it was made on, which waits for its own proof, is read.
#[tokio::test]
async fn an_ended_payment_a_success_did_not_bring_back_is_asked_about_at_no_block() {
    let (store, _w, fund, x, y) = beaten_in_a_block().await;
    reported(&store, &x).await;
    let mut blocks = Blocks::over(&store, &[&fund, &x, &y]);
    let [of_x, of_fund] = blocks.reads(12, [&x, &fund]).await;
    assert_eq!(of_x, [0; 12]);
    assert!(of_fund.iter().sum::<usize>() > 0, "the task asked nothing");
}

/// Twelve blocks after the report that brought X back: its status is read at
/// the blocks that read a payment posted and taken, six of them. Proven at the
/// third block, it is read at none after, while the other still is.
#[tokio::test]
async fn a_payment_a_success_brought_back_is_asked_about_as_any_taken_one_until_its_proof() {
    for proven_at in [None, Some(3)] {
        let (store, w, _) = funded(2).await;
        let x = ended_by_its_abort(&store, &w).await;
        reported(&store, &x).await;
        let mut at_once = payment_of(1100, false, true);
        at_once.options.as_mut().unwrap().accept_delayed_broadcast = Some(false);
        let taken = w.create_action(at_once, APP).await.unwrap();
        let taken = taken.txid.unwrap().to_string();
        for txid in [&x, &taken] {
            assert_eq!(word(&store, txid).await, "unproven");
            assert_eq!(request(&store, txid).await.as_deref(), Some("unmined"));
        }
        let mut blocks = Blocks::over(&store, &[&x, &taken]);
        let first = proven_at.unwrap_or(12);
        let [of_x, of_taken] = blocks.reads(first, [&x, &taken]).await;
        assert_eq!(of_x, of_taken, "{proven_at:?}");
        assert_eq!(of_x.iter().sum::<usize>(), first.min(6), "{proven_at:?}");
        mined(&store, &x).await;
        assert_eq!(word(&store, &x).await, "completed");
        let [of_x, of_taken] = blocks.reads(12, [&x, &taken]).await;
        assert_eq!(of_x, [0; 12], "{proven_at:?}");
        assert_eq!(of_taken.iter().sum::<usize>(), 6 - first.min(6));
    }
}
