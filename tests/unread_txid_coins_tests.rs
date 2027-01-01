//! WHAT A PAYMENT WHOSE ROW'S `txid` IS STORED AS BYTES SPENDS STAYS SPENT
//! (#1116), and while it stands nothing beside it is given back by the store's
//! own evidence: at an opening, at the abort of a rival, where a checked proof
//! ends a payment beside it, and in the status review of a payment that only
//! its bytes say it is built on. What the openings answer, name and index:
//! `unread_txid_tests.rs`.
#![cfg(feature = "sqlite")]

#[path = "common/coins_back.rs"]
mod coins_back;
#[path = "common/received_spend.rs"]
mod common;
#[path = "common/ended_parent.rs"]
mod ended_parent;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionInput, ListOutputsArgs, Outpoint, WalletInterface,
};
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, Wallet, WalletStorageProvider};
use ended_parent::*;
use standing::*;

const ABORTED: &str = include_str!("fixtures/data/older_version/aborted.sql");

/// A txid stored as bytes: the 32 it is, its text as bytes, and one byte.
const BYTES: [&str; 3] = ["unhex(txid)", "CAST(txid AS BLOB)", "X'01'"];

/// Which opening by this version meets the row.
const MET: [&str; 2] = ["the first", "a later one"];

/// The coin of 9,500 that X, the payment whose txid is bytes, and Y spend.
const COIN: i64 = 1;
const X: i64 = 2;

async fn change(file: &File, statement: &str) {
    let mut raw = file.raw().await;
    let done = sqlx::query(sqlx::AssertSqlSafe(statement.to_string()));
    let done = done.execute(&mut raw).await.unwrap();
    assert!(done.rows_affected() > 0, "{statement}");
    sqlx::Connection::close(raw).await.unwrap();
}

/// `dump`, changed by `statements` before the first opening by this version or
/// after it, and opened.
async fn opened_with(dump: &'static str, statements: &[String], met: &str) -> (File, StorageSqlx) {
    let file = File::left_as(dump).await;
    if met == "the first" {
        change(&file, "DELETE FROM tx_inputs").await;
        let marks = "DELETE FROM monitor_state WHERE key LIKE 'tx_inputs%'";
        // A store that no opening has read has none.
        let mut raw = file.raw().await;
        sqlx::query(marks).execute(&mut raw).await.unwrap();
        sqlx::Connection::close(raw).await.unwrap();
    }
    for statement in statements {
        change(&file, statement).await;
    }
    let store = file.opened().await;
    (file, store)
}

async fn wallet(store: &StorageSqlx) -> W {
    let root = PrivateKey::from_hex(&"11".repeat(32)).unwrap();
    let w: W = Wallet::new(Some(root), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    WalletStorageProvider::set_services(store, Arc::new(unspent()));
    let gate = MonitorStorage::set_max_acceptable_proof_height(store, u32::MAX);
    gate.await.unwrap();
    w
}

/// Whether an output is open, and the row of its spender.
async fn held(store: &StorageSqlx, output: i64) -> (bool, Option<i64>) {
    sqlx::query_as("SELECT spendable, spent_by FROM outputs WHERE output_id = ?")
        .bind(output)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

async fn status(store: &StorageSqlx, row: i64) -> String {
    sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
        .bind(row)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

async fn txid_of(store: &StorageSqlx, output: i64) -> String {
    sqlx::query_scalar("SELECT txid FROM outputs WHERE output_id = ?")
        .bind(output)
        .fetch_one(store.pool())
        .await
        .unwrap()
}

/// The coins `listOutputs` lists and what they are worth.
async fn listing(w: &W) -> (Vec<String>, u64) {
    let args: ListOutputsArgs = serde_json::from_str(r#"{"basket":"default"}"#).unwrap();
    let listed = w.list_outputs(args, APP).await.unwrap().outputs;
    let worth = listed.iter().map(|o| o.satoshis).sum();
    let coins = listed.iter().map(|o| o.outpoint.txid.to_string());
    (coins.collect(), worth)
}

/// A coin left open that X's bytes spend is X's from the opening on: closed by
/// the number of X's row, in no list and no balance, in no pick, and refused to
/// an action that names it.
#[tokio::test]
async fn a_coin_that_the_bytes_of_the_row_spend_is_closed_at_the_opening() {
    for bytes in BYTES {
        for met in MET {
            let scene = format!("{bytes}, met by {met} opening");
            let damage =
                format!("UPDATE transactions SET txid = {bytes} WHERE transaction_id = {X}");
            let (file, store) = opened_with(ABORTED, &[damage], met).await;
            assert_eq!(held(&store, COIN).await, (false, Some(X)), "{scene}");
            let w = wallet(&store).await;
            let coin = txid_of(&store, COIN).await;
            let (listed, worth) = listing(&w).await;
            assert!(!listed.contains(&coin), "{scene}: {listed:?}");
            assert_eq!(worth, 8_477, "{scene}: X's own change alone");
            // What is open is X's change of 8,477, whose own bundle names no txid.
            let paid = w.create_action(payment_of(9_000, true, true), APP).await;
            paid.expect_err(&scene);
            let mut named: CreateActionArgs = payment_of(500, true, true);
            named.inputs = Some(vec![CreateActionInput {
                outpoint: Outpoint {
                    txid: coin.parse().unwrap(),
                    vout: 0,
                },
                input_description: "the coin".into(),
                unlocking_script: None,
                unlocking_script_length: Some(107),
                sequence_number: None,
            }]);
            let refused = w.create_action(named, APP).await.expect_err(&scene);
            let refused = refused.to_string();
            assert!(refused.contains(&coin), "{scene}: {refused}");
            assert_eq!(held(&store, COIN).await, (false, Some(X)), "{scene}");
            drop(w);
            close(store).await;
            // The next opening finds it so, and writes nothing.
            let store = file.opened_beside_a_writer().await;
            assert_eq!(held(&store, COIN).await, (false, Some(X)), "{scene}");
            close(store).await;
        }
    }
}

/// Y, a rival that holds the coin X's bytes spend, is aborted: the coin is X's,
/// whether an opening has met the row or it came to hold bytes since.
#[tokio::test]
async fn the_abort_of_a_rival_leaves_the_coin_closed() {
    for bytes in BYTES {
        for met in ["the first", "a later one", "none"] {
            let scene = format!("{bytes}, met by {met}");
            let damage =
                format!("UPDATE transactions SET txid = {bytes} WHERE transaction_id = {X}");
            let mut before = vec![
                "UPDATE transactions SET status = 'nosend' WHERE transaction_id = 3".to_string(),
                "UPDATE proven_tx_reqs SET status = 'nosend' WHERE proven_tx_req_id = 3".into(),
                format!("UPDATE outputs SET spendable = 0, spent_by = 3 WHERE output_id = {COIN}"),
            ];
            if met != "none" {
                before.push(damage.clone());
            }
            let (file, store) = opened_with(ABORTED, &before, met).await;
            if met == "none" {
                change(&file, &damage).await;
            }
            assert_eq!(held(&store, COIN).await, (false, Some(3)), "{scene}");
            let w = wallet(&store).await;
            let y = txid_of(&store, 4).await;
            abort(&w, &y).await;
            assert_eq!(status(&store, 3).await, "failed", "{scene}");
            let (open, by) = held(&store, COIN).await;
            assert!(!open, "{scene}");
            // By the record of an opening it is X's; before one, held beside it.
            assert_eq!(by, (met != "none").then_some(X), "{scene}");
            let coin = txid_of(&store, COIN).await;
            assert!(!listing(&w).await.0.contains(&coin), "{scene}");
            drop(w);
            close(store).await;
            let store = file.opened().await;
            assert!(!held(&store, COIN).await.0, "{scene}: the next opening");
            close(store).await;
        }
    }
}

/// A payment that X's checked proof ends gives its other coin back to nobody
/// while a payment beside it stands whose txid is bytes; once that one's row is
/// text the same end gives it back.
#[tokio::test]
async fn a_proof_gives_nothing_back_beside_the_row() {
    use coins_back::{Made, Scene};
    for bytes in BYTES {
        for standing in [true, false] {
            let mut s = Scene::with(&["A", "B", "C"]).await;
            s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
            s.pay("Q", &["C"], 2_000, Made::Posted).await;
            if standing {
                let damage = format!("UPDATE transactions SET txid = {bytes} WHERE txid = ?");
                let damage = sqlx::query(sqlx::AssertSqlSafe(damage)).bind(s.txid("Q"));
                damage.execute(s.store.writer()).await.unwrap();
            }
            let x = s.stranger("X", "A");
            s.net.mines(&x);
            s.event("P", "DOUBLE_SPEND_ATTEMPTED", &["X"]).await;
            s.proof_task().await;
            let said = s.reading().await;
            assert!(said.contains("P failed/doubleSpend"), "{bytes}: {said}");
            let b = if standing { "B: held by P" } else { "B: free" };
            assert!(said.contains(b), "{bytes}, {standing}: {said}");
        }
    }
}

/// C, whose txid is bytes, spends P's change, and no coin's row says so: P,
/// whose request has ended, stands while C does, whatever the coins' rows say,
/// and ends where C has ended.
#[tokio::test]
async fn the_review_does_not_end_a_payment_that_only_the_bytes_say_is_built_on() {
    for bytes in BYTES {
        for met in MET {
            for coins in ["spendable = 0", "spendable = 1"] {
                for c in ["unproven", "failed"] {
                    let scene = format!("{bytes}, met by {met} opening, P's at {coins}, C {c}");
                    let statements = [
                        format!(
                            "UPDATE transactions SET txid = {bytes}, status = '{c}' \
                             WHERE transaction_id = 3"
                        ),
                        "UPDATE transactions SET status = 'sending' WHERE transaction_id = 2"
                            .into(),
                        format!(
                            "UPDATE outputs SET {coins}, spent_by = NULL WHERE output_id IN (3, 4)"
                        ),
                        // No broadcaster is on record as holding either.
                        "DELETE FROM broadcast_seen".into(),
                        "DELETE FROM proven_tx_reqs WHERE proven_tx_req_id = 2".into(),
                    ];
                    let file = File::left_as(PROVEN).await;
                    if met != "the first" {
                        close(file.opened().await).await;
                    }
                    for statement in &statements {
                        change(&file, statement).await;
                    }
                    let store = file.opened().await;
                    if c == "unproven" {
                        for output in [3, 4] {
                            let by = (coins == "spendable = 1").then_some(3);
                            assert_eq!(held(&store, output).await, (false, by), "{scene}");
                        }
                    }
                    MonitorStorage::review_status(&store).await.unwrap();
                    let p = if c == "failed" { "failed" } else { "sending" };
                    assert_eq!(status(&store, 2).await, p, "{scene}");
                    assert_eq!(status(&store, 3).await, c, "{scene}");
                    close(store).await;
                }
            }
        }
    }
}

/// The proof of Y, which spends the coin that X's bytes spend too, is kept and
/// completes Y; X, which nothing can end by its txid, stands, and the coin
/// stays closed.
#[tokio::test]
async fn the_proof_of_a_rival_completes_it_beside_the_row() {
    for bytes in BYTES {
        for met in MET {
            for word in ["nosend", "failed"] {
                let scene = format!("{bytes}, met by {met} opening, Y {word}");
                let (_file, store) = opened_with(
                    ABORTED,
                    &[
                        format!(
                            "UPDATE transactions SET txid = {bytes} WHERE transaction_id = {X}"
                        ),
                        format!(
                            "UPDATE transactions SET status = '{word}' WHERE transaction_id = 3"
                        ),
                    ],
                    met,
                )
                .await;
                let _w = wallet(&store).await;
                mined(&store, &txid_of(&store, 4).await).await;
                assert_eq!(status(&store, 3).await, "completed", "{scene}");
                assert_eq!(status(&store, X).await, "unproven", "{scene}");
                assert!(!held(&store, COIN).await.0, "{scene}");
                close(store).await;
            }
        }
    }
}

/// Where X's bytes are no transaction either, a coin released beside it is held,
/// with no spender on its row.
#[tokio::test]
async fn bytes_that_are_no_transaction_hold_what_is_released_beside_them() {
    for bytes in BYTES {
        let statements = [
            format!(
                "UPDATE transactions SET txid = {bytes}, raw_tx = X'00' WHERE transaction_id = {X}"
            ),
            "UPDATE transactions SET status = 'nosend' WHERE transaction_id = 3".to_string(),
            "UPDATE proven_tx_reqs SET status = 'nosend' WHERE proven_tx_req_id = 3".into(),
            format!("UPDATE outputs SET spendable = 0, spent_by = 3 WHERE output_id = {COIN}"),
        ];
        let (_file, store) = opened_with(ABORTED, &statements, "a later one").await;
        let w = wallet(&store).await;
        abort(&w, &txid_of(&store, 4).await).await;
        assert_eq!(held(&store, COIN).await, (false, None), "{bytes}");
        drop(w);
        close(store).await;
    }
}

/// The coin of a payment aborted beside the row is held while the row stands so,
/// and is free once its txid is text: in the next opening's write, or in the
/// unfail task's where the store stays open.
#[tokio::test]
async fn a_coin_held_beside_the_row_is_free_once_the_row_reads() {
    for bytes in BYTES {
        for again in ["an opening", "the unfail task"] {
            let scene = format!("{bytes}, {again}");
            let file = File::left_as(PROVEN).await;
            let store = file.opened().await;
            let c = names(&store).await[2].clone();
            let damage = format!("UPDATE transactions SET txid = {bytes} WHERE transaction_id = 3");
            change(&file, &damage).await;
            let w = wallet(&store).await;
            let of_g = [8];
            let paid = w.create_action_offering(payment_of(500, true, true), APP, &of_g, &[]);
            abort(&w, &paid.await.unwrap().txid.unwrap().to_string()).await;
            assert_eq!(held(&store, 8).await, (false, None), "{scene}");
            MonitorStorage::un_fail(&store).await.unwrap();
            assert_eq!(held(&store, 8).await, (false, None), "{scene}");
            drop(w);
            let right = format!("UPDATE transactions SET txid = '{c}' WHERE transaction_id = 3");
            let store = if again == "an opening" {
                close(store).await;
                close(file.opened().await).await;
                change(&file, &right).await;
                file.opened().await
            } else {
                change(&file, &right).await;
                MonitorStorage::un_fail(&store).await.unwrap();
                store
            };
            assert_eq!(held(&store, 8).await, (true, None), "{scene}");
            close(store).await;
        }
    }
}
