//! A PAYMENT ENDED BY A WORD THAT THE NETWORK MAY HOLD (#967): the coin of one
//! the network was seen to have is not opened by another action's abort.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, Wallet, WalletStorageProvider, WalletStorageWriter,
};
use standing::*;

/// Services by which every coin reads unspent, or none does.
fn unspent_is(answer: bool) -> MockWalletServices {
    MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(answer))
        .build()
}

/// `txid`, seen, ended by a word all the same: what a store an earlier
/// version wrote holds (this one ends no payment the network was seen to
/// have on a word).
async fn an_earlier_version_ended(store: &StorageSqlx, txid: &str, doubled: bool) {
    let request = if doubled {
        "UPDATE proven_tx_reqs SET status = 'doubleSpend' WHERE txid = ?"
    } else {
        "UPDATE proven_tx_reqs SET status = 'invalid' WHERE txid = ?"
    };
    for statement in [
        "UPDATE transactions SET status = 'failed' WHERE txid = ?",
        "UPDATE outputs SET spendable = 0 WHERE txid = ?",
        request,
    ] {
        sql(store, statement, txid).await;
    }
}

/// A is aborted, B takes its coin, the network is seen to hold A, then
/// `doubled` or not a word ends A. The store, the wallet, the coin, A, B.
async fn seen_then_ended(doubled: bool) -> (StorageSqlx, W, String, String, String) {
    let (store, w, funds) = funded(1).await;
    let a = pay(&w, 1000).await;
    abort(&w, &a).await;
    let b = to_base64(&unsigned(&w, 1000).await);
    seen(&store, &a).await;
    let told = MonitorStorage::mark_transaction_rejected(&store, &a, doubled);
    assert!(!told.await.unwrap(), "the word is a hint");
    assert_eq!(word(&store, &a).await, "unproven");
    an_earlier_version_ended(&store, &a, doubled).await;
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
        an_earlier_version_ended(&store, &a, true).await;
        if proven {
            mined(&store, &c).await;
        }
        abort(&w, &b).await;
        assert_eq!(coin(&store, &funds[0]).await.0, proven);
    }
}

/// A store from before the table of what broadcasters said was in it: its
/// opening gives it one, and an abort, which reads it, ends the payment.
#[tokio::test]
async fn a_store_that_had_no_broadcast_memory_opens_and_aborts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("older.db").to_str().unwrap().to_string();
    let root = PrivateKey::random();
    let wallet = |store: StorageSqlx| async {
        store.make_available().await.unwrap();
        store.set_chain_tracker(Arc::new(Headers)).await;
        let w = Wallet::new(Some(root.clone()), store, unspent()).await;
        w.unwrap()
    };
    let store = StorageSqlx::open(&path).await.unwrap();
    store.migrate("older", &"1".repeat(64)).await.unwrap();
    let w: W = wallet(store.clone()).await;
    let mut coins = Vec::new();
    let mut paid = Vec::new();
    for suffix in &SUFFIXES[..2] {
        coins.push(fund(&root, &w, suffix).await);
        paid.push(pay(&w, 9_000).await);
    }
    let waits = &paid[1];
    let queued = "UPDATE proven_tx_reqs SET status = 'unsent' WHERE txid = ?";
    sql(&store, queued, waits).await;
    let row = "UPDATE transactions SET status = 'unprocessed' WHERE txid = ?";
    sql(&store, row, waits).await;
    sqlx::raw_sql("DROP TABLE broadcast_seen; DROP TABLE broadcast_prefs")
        .execute(store.writer())
        .await
        .unwrap();
    store.pool().close().await;
    store.writer().close().await;

    let store = StorageSqlx::open(&path).await.unwrap();
    let w: W = wallet(store.clone()).await;
    for txid in &paid {
        abort(&w, txid).await;
        assert_eq!(word(&store, txid).await, "failed");
        assert_eq!(request(&store, txid).await.unwrap(), "invalid");
    }
    for source in &coins {
        assert_eq!(coin(&store, source).await, (true, None));
    }
}

/// Two devices of one wallet. P spends the first coin and A is built on it
/// with a second; C, made on the other device with the first coin, is mined,
/// so neither P nor A ever is. A is refused, B takes the second coin, and B
/// is given up. A `doubled` word on A keeps that coin A's, to be asked of
/// before it opens; any other word leaves it free, whenever C's proof comes
/// and whether P was refused with A or not.
#[tokio::test]
async fn an_ancestor_that_lost_its_coin_opens_no_coin_of_a_payment_ended_by_a_word() {
    for proof_comes in ["before the refusal", "before B", "after B", "after B's end"] {
        for doubled in [true, false] {
            for refused_too in [true, false] {
                let root = PrivateKey::random();
                let who = root.public_key().to_hex();
                let (d1, w1) = open(&root, "1").await;
                let (d2, w2) = open(&root, "2").await;
                let first = fund(&root, &w1, SUFFIXES[0]).await;
                sync(&d1, &d2, &who).await;
                seen(&d2, &first).await;
                let send = |n: u64| w1.create_action(payment_of(n, false, true), APP);
                let p = send(1000).await.unwrap().txid.unwrap().to_string();
                seen(&d1, &p).await;
                let second = fund(&root, &w1, SUFFIXES[1]).await;
                mined_at(&d1, &second, HEIGHT + 1).await;
                let a = send(12000).await.unwrap().txid.unwrap().to_string();
                let c = pay(&w2, 100).await;
                mined(&d2, &c).await;
                let bring = |now: &'static str| {
                    let (d1, d2, who) = (d1.clone(), d2.clone(), who.clone());
                    async move {
                        if now == proof_comes {
                            sync(&d2, &d1, &who).await;
                            pass(&d1, 5).await;
                        }
                    }
                };

                bring("before the refusal").await;
                let refuse = |txid: &str| {
                    let (store, txid) = (d1.clone(), txid.to_string());
                    async move {
                        MonitorStorage::mark_transaction_rejected(&store, &txid, doubled).await
                    }
                };
                refuse(&a).await.unwrap();
                if refused_too {
                    let _ = refuse(&p).await;
                }
                for _ in 0..2 {
                    let due = "UPDATE locked_input_checks SET next_check_at = ?";
                    sql(&d1, due, "2000-01-01T00:00:00+00:00").await;
                    MonitorStorage::un_fail(&d1).await.unwrap();
                }
                bring("before B").await;
                let b = to_base64(&unsigned(&w1, 100).await);
                assert_eq!(coin(&d1, &second).await, (false, None), "B holds it");
                bring("after B").await;
                let lost_to = coin(&d1, &first).await.1;
                abort(&w1, &b).await;
                bring("after B's end").await;

                let cell = format!("{proof_comes}, doubled {doubled}, refused too {refused_too}");
                let ended_as = if doubled { "doubleSpend" } else { "invalid" };
                assert_eq!(word(&d1, &a).await, "failed", "{cell}");
                assert_eq!(request(&d1, &a).await.unwrap(), ended_as, "{cell}");
                // P was seen: it ends on a word only beside C's proof.
                let ends = refused_too && proof_comes == "before the refusal";
                let of_p = if ends {
                    ("failed", ended_as)
                } else {
                    ("unproven", "unmined")
                };
                let read = (word(&d1, &p).await, request(&d1, &p).await.unwrap());
                assert_eq!((read.0.as_str(), read.1.as_str()), of_p, "{cell}");
                assert_eq!(word(&d1, &c).await, "completed", "{cell}");
                let winner = if proof_comes == "after B's end" {
                    &p
                } else {
                    &c
                };
                assert_eq!(lost_to.as_ref(), Some(winner), "{cell}");

                let held_by = doubled.then_some(a);
                assert_eq!(coin(&d1, &second).await, (!doubled, held_by), "{cell}");
                assert_eq!(offered(&d1, &w1, &second).await, !doubled, "{cell}");
                assert_eq!(listed(&w1).await.contains(&second), !doubled, "{cell}");
            }
        }
    }
}
