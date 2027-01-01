//! A STORE THE PUBLISHED 0.13.10 WROTE WITH ONE ROW WHOSE `txid` IS STORED AS
//! BYTES, in each of the three tables that hold a transaction's bytes
//! (`whole_index.rs`), opened by `make_available` and by `migrate`; and a coin
//! of an ended payment whose `vout` is no whole number
//! (`storage_sqlx/ended_roots.rs`): what an opening answers, writes and names,
//! and what the doors answer after it.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/ended_parent.rs"]
mod ended_parent;
#[path = "common/standing.rs"]
mod standing;
#[path = "common/warnings.rs"]
mod warnings;

use std::collections::BTreeSet;
use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::{ListActionsArgs, ListOutputsArgs, WalletInterface};
use bsv_wallet_toolbox_rs::{
    AuthId, MonitorStorage, StorageSqlx, Wallet, WalletStorageProvider, WalletStorageWriter,
};
use ended_parent::*;
use sqlx::Connection;
use standing::*;

/// The words of the warning that names a row left as it is.
const LEFT: &str = "stored rows that cannot be read are left as they are";

/// The marker of the warning that says an opening asked for the write lock and
/// did not have it.
const NOT_WRITTEN: &str = "ended_parent_records_not_written";

/// The marker of the warning that names what stands on an ended payment and is
/// not recorded.
const NOT_RECORDED: &str = "ended_parent_left_unread";

/// A txid stored as bytes: the store's own 32, which are no text, and one that
/// is text once it is read as one.
const BYTES: [&str; 2] = ["unhex(txid)", "X'01'"];

/// The rows damaged: of C's payment, of its request and of FUND's proof.
const ROWS: [(&str, &str, i64); 3] = [
    ("transactions", "transaction_id", 3),
    ("proven_tx_reqs", "proven_tx_req_id", 2),
    ("proven_txs", "proven_tx_id", 1),
];

#[derive(Clone, Copy, Debug)]
enum By {
    MakeAvailable,
    Migrate,
}

/// The next process's opening, by one of its two doors.
async fn opened(file: &File, by: By) -> Result<StorageSqlx, String> {
    let store = StorageSqlx::open(&file.path).await.unwrap();
    let opened = match by {
        By::MakeAvailable => store.make_available().await.map(drop),
        By::Migrate => store.migrate("older", &"1".repeat(64)).await.map(drop),
    };
    match opened {
        Ok(()) => Ok(store),
        Err(e) => {
            close(store).await;
            Err(e.to_string())
        }
    }
}

async fn change(file: &File, sql: &str) {
    let mut raw = file.raw().await;
    let done = sqlx::query(sqlx::AssertSqlSafe(sql.to_string()));
    let done = done.execute(&mut raw).await.unwrap();
    assert!(done.rows_affected() > 0, "{sql}");
    raw.close().await.unwrap();
}

/// The inputs that the bytes of the rows whose txid is text name and the index
/// does not.
async fn missing(store: &StorageSqlx) -> Vec<(String, i64, String)> {
    let mut held: Vec<(String, Vec<u8>)> = Vec::new();
    for (table, ..) in ROWS {
        let sql = format!(
            "SELECT txid, raw_tx FROM {table} WHERE typeof(txid) = 'text' AND length(raw_tx) > 0"
        );
        let rows = sqlx::query_as(sqlx::AssertSqlSafe(sql)).fetch_all(store.pool());
        held.extend(rows.await.unwrap());
    }
    let indexed: BTreeSet<(String, i64, String)> = sqlx::query_as(
        "SELECT source_txid, source_vout, txid FROM tx_inputs WHERE vin IS NOT NULL",
    )
    .fetch_all(store.pool())
    .await
    .unwrap()
    .into_iter()
    .collect();
    let mut missing = Vec::new();
    for (txid, raw) in held {
        for input in Transaction::from_binary(&raw).unwrap().inputs() {
            let source = input.get_source_txid().unwrap().to_string();
            let row = (source, i64::from(input.source_output_index), txid.clone());
            if !indexed.contains(&row) {
                missing.push(row);
            }
        }
    }
    missing
}

/// Which opening by this version meets the row.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Met {
    AtFirst,
    /// A later one, by a stamp or a mark that has it read the row.
    Later,
    /// A later one, past its marks and with no stamp.
    BelowTheMarks,
}

/// The store 0.13.10 left, the txid of one row stored as `bytes`.
async fn damaged(table: &str, id: &str, row: i64, bytes: &str, met: Met) -> File {
    let file = File::left_as(PROVEN).await;
    if met != Met::AtFirst {
        close(file.opened().await).await;
    }
    let damage = format!("UPDATE {table} SET txid = {bytes} WHERE {id} = {row}");
    change(&file, &damage).await;
    if met == Met::Later {
        let since = match table {
            "transactions" => "UPDATE transactions SET updated_at = '2099-01-01T00:00:00+00:00' \
                 WHERE transaction_id = 3"
                .to_string(),
            _ => format!("DELETE FROM monitor_state WHERE key = 'tx_inputs_read_to:{table}'"),
        };
        change(&file, &since).await;
    }
    file
}

/// The store opens at both doors, and again: the row is left as it is, named
/// once by every opening, wherever the marks stand, and what every other row
/// spends is in the index. A proof or a request below the marks was indexed while
/// it was text: no opening reads it.
#[tokio::test]
async fn an_opening_leaves_a_txid_stored_as_bytes_and_names_it() {
    let (heard, _guard) = warnings::Warnings::heard();
    for (table, id, row) in ROWS {
        for bytes in BYTES {
            for by in [By::MakeAvailable, By::Migrate] {
                for met in [Met::AtFirst, Met::Later, Met::BelowTheMarks] {
                    let scene = format!("{table}, {bytes}, by {by:?}, met {met:?}");
                    let file = damaged(table, id, row, bytes, met).await;
                    let txid = format!("SELECT hex(txid) FROM {table} WHERE {id} = {row}");
                    for again in [false, true] {
                        heard.with("");
                        let store = opened(&file, by).await;
                        let store = store.unwrap_or_else(|e| panic!("{scene}, {again}: {e}"));
                        let named = heard.with(LEFT);
                        let reads = met != Met::BelowTheMarks || table == "transactions";
                        assert_eq!(named.len(), usize::from(reads), "{scene}: {named:?}");
                        let entity = match table {
                            "transactions" => "transaction",
                            "proven_tx_reqs" => "provenTxReq",
                            _ => "provenTx",
                        };
                        let its_name = format!("left=1 rows=the row of {entity} {row} cannot");
                        assert!(named.iter().all(|n| n.contains(&its_name)), "{named:?}");
                        assert_eq!(missing(&store).await, [], "{scene}");
                        let held: String = sqlx::query_scalar(sqlx::AssertSqlSafe(txid.clone()))
                            .fetch_one(store.pool())
                            .await
                            .unwrap();
                        assert!(
                            held.len() == if bytes == "X'01'" { 2 } else { 64 },
                            "{held}"
                        );
                        close(store).await;
                    }
                }
            }
        }
    }
}

/// The row, left by one opening, holds its txid as text again, under the stamp it
/// had: the next opening reads it as any other, names nothing, and what its bytes
/// spend is in the index; the one after writes nothing.
#[tokio::test]
async fn a_row_put_right_is_read_by_the_next_opening() {
    let (heard, _guard) = warnings::Warnings::heard();
    for (table, id, row) in ROWS {
        for bytes in BYTES {
            for met in [Met::AtFirst, Met::Later, Met::BelowTheMarks] {
                if met == Met::BelowTheMarks && table != "transactions" {
                    continue;
                }
                let scene = format!("{table}, {bytes}, met {met:?}");
                let file = File::left_as(PROVEN).await;
                let txid = format!("SELECT txid FROM {table} WHERE {id} = {row}");
                let mut raw = file.raw().await;
                let txid: String = sqlx::query_scalar(sqlx::AssertSqlSafe(txid))
                    .fetch_one(&mut raw)
                    .await
                    .unwrap();
                raw.close().await.unwrap();
                let file = damaged(table, id, row, bytes, met).await;
                let store = file.opened().await;
                // Of the transaction the index has nothing but by this row.
                let delete = "DELETE FROM tx_inputs WHERE txid = ?";
                let delete = sqlx::query(delete).bind(&txid).execute(store.writer());
                delete.await.unwrap();
                close(store).await;
                for (other, ..) in ROWS {
                    if other != table {
                        let damage =
                            format!("UPDATE {other} SET raw_tx = X'' WHERE txid = '{txid}'");
                        let mut raw = file.raw().await;
                        let damage = sqlx::query(sqlx::AssertSqlSafe(damage));
                        damage.execute(&mut raw).await.unwrap();
                        raw.close().await.unwrap();
                    }
                }
                let right = format!("UPDATE {table} SET txid = '{txid}' WHERE {id} = {row}");
                change(&file, &right).await;
                heard.with("");
                let store = file.opened().await;
                assert_eq!(heard.with(LEFT), [""; 0], "{scene}");
                assert_eq!(missing(&store).await, [], "{scene}");
                let notes = "SELECT COUNT(*) FROM tx_inputs WHERE source_txid = ''";
                let notes: i64 = sqlx::query_scalar(notes)
                    .fetch_one(store.pool())
                    .await
                    .unwrap();
                assert_eq!(notes, 0, "{scene}");
                close(store).await;
                let store = file.opened_beside_a_writer().await;
                assert_eq!(heard.with(NOT_WRITTEN), [""; 0], "{scene}");
                close(store).await;
            }
        }
    }
}

/// A coin of the ended P, spent by C, whose `vout` is no whole number: the
/// opening writes the records of C, of which one names such a coin where both
/// of P's are such. The coin that no record names is named once by each
/// opening, and none asks for the write lock for it.
#[tokio::test]
async fn an_opening_leaves_a_coin_with_no_whole_number_and_names_it() {
    let (heard, _guard) = warnings::Warnings::heard();
    for (coins, recorded, left) in [("3", "4", "3"), ("4", "3", "4"), ("3, 4", "3", "4")] {
        for vout in ["'x' || output_id", "0.5 + output_id"] {
            for by in [By::MakeAvailable, By::Migrate] {
                let scene = format!("the coins {coins} at {vout}, by {by:?}");
                let file = File::left_as(PROVEN).await;
                let damage =
                    format!("UPDATE outputs SET vout = {vout} WHERE output_id IN ({coins})");
                change(&file, &damage).await;
                for opening in ["the first", "the next", "beside a writer"] {
                    heard.with("");
                    let store = match opening {
                        "beside a writer" => file.opened_beside_a_writer().await,
                        _ => opened(&file, by).await.unwrap(),
                    };
                    let warned = heard.with("");
                    let its_name = format!("the row of output {left} cannot be read");
                    assert_eq!(warned.len(), 1, "{scene}, {opening}: {warned:?}");
                    assert!(warned[0].contains(NOT_RECORDED), "{scene}: {warned:?}");
                    assert!(warned[0].contains(&its_name), "{scene}: {warned:?}");
                    assert!(warned[0].contains("left=1 "), "{scene}: {warned:?}");
                    let held = records(&store).await;
                    let held: Vec<&String> =
                        held.iter().filter(|r| r.contains("outputId")).collect();
                    let of = format!(r#"{{"outputId":{recorded},"transactionId":3}}"#);
                    assert_eq!(held, [&of], "{scene}, {opening}");
                    close(store).await;
                }
            }
        }
    }
}

/// An action that runs the pass an opening left names the coin once, and pays.
#[tokio::test]
async fn an_action_that_runs_the_pass_names_the_coin_once() {
    let (heard, _guard) = warnings::Warnings::heard();
    let file = File::left_as(PROVEN).await;
    let store = file.opened().await;
    let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
    sqlx::query(delete).execute(store.writer()).await.unwrap();
    close(store).await;
    change(&file, "UPDATE outputs SET vout = 'x' WHERE output_id = 3").await;
    heard.with("");
    let store = file.opened_beside_a_writer().await;
    assert_eq!(heard.with(NOT_WRITTEN).len(), 1);
    let w = wallet(&store).await;
    for _ in 0..2 {
        let made = w.create_action(payment_of(500, true, true), APP).await;
        try_abort(&w, &made.unwrap().txid.unwrap().to_string())
            .await
            .unwrap();
    }
    let named = heard.with(NOT_RECORDED);
    assert_eq!(named.len(), 1, "{named:?}");
    assert!(named[0].contains("the row of output 3 "), "{named:?}");
    drop(w);
    close(store).await;
}

/// The rows whose txid is stored as bytes in a scene of the doors, each
/// statement taking the bytes: a row alone, and with it each other row of the
/// same txid, whose bytes are the same.
fn rows_of_doors() -> Vec<(&'static str, Vec<&'static str>)> {
    const C: &str = "UPDATE transactions SET txid = {} WHERE transaction_id = 3";
    const OF_C: &str = "UPDATE proven_tx_reqs SET txid = {} WHERE proven_tx_req_id = 2";
    const P: &str = "UPDATE transactions SET txid = {} WHERE transaction_id = 2";
    const OF_P: &str = "UPDATE proven_tx_reqs SET txid = {} WHERE proven_tx_req_id = 1";
    const FUND: &str = "UPDATE transactions SET txid = {} WHERE transaction_id = 1";
    const PROOF: &str = "UPDATE proven_txs SET txid = {} WHERE proven_tx_id = 1";
    vec![
        ("no row", vec![]),
        ("C", vec![C]),
        ("C's request", vec![OF_C]),
        ("C and its request", vec![C, OF_C]),
        ("P", vec![P]),
        ("P's request", vec![OF_P]),
        ("P and its request", vec![P, OF_P]),
        ("FUND", vec![FUND]),
        ("FUND's proof", vec![PROOF]),
        ("FUND and its proof", vec![FUND, PROOF]),
        (
            "C and its request, which reads completed",
            vec![
                C,
                OF_C,
                "UPDATE proven_tx_reqs SET status = 'completed' WHERE proven_tx_req_id = 2",
            ],
        ),
        (
            "C and its request, which reads invalid",
            vec![
                C,
                OF_C,
                "UPDATE proven_tx_reqs SET status = 'invalid' WHERE proven_tx_req_id = 2",
            ],
        ),
    ]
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

/// What a door says, and the warnings of its call that name a row left.
type Answer = Result<(String, Vec<String>), String>;

/// What each door answers, by its name: the txids listed, the coins listed, a
/// payment made from G and aborted, and the two status reviews.
async fn doors(store: &StorageSqlx, heard: &warnings::Warnings) -> Vec<(&'static str, Answer)> {
    let w = wallet(store).await;
    heard.with("");
    let mut answers = Vec::new();
    let mut says = |door, said: Result<String, String>| {
        answers.push((door, said.map(|said| (said, heard.with(LEFT)))));
    };

    let args = r#"{"labels":[],"includeInputs":true,"includeOutputs":true}"#;
    let args: ListActionsArgs = serde_json::from_str(args).unwrap();
    let listed = w.list_actions(args, APP).await.map(|listed| {
        let txids = listed.actions.iter().map(|a| a.txid.to_string());
        txids.collect::<Vec<_>>().join(" ")
    });
    says("listActions", listed.map_err(|e| e.to_string()));

    let args: ListOutputsArgs = serde_json::from_str(r#"{"basket":"default"}"#).unwrap();
    let listed = w.list_outputs(args, APP).await.map(|listed| {
        let coins = listed.outputs.iter().map(|o| o.outpoint.to_string());
        coins.collect::<Vec<_>>().join(" ")
    });
    says("listOutputs", listed.map_err(|e| e.to_string()));

    let of_g = [8];
    let paid = w.create_action_offering(payment_of(500, true, true), APP, &of_g, &[]);
    let aborted = match paid.await {
        Ok(paid) => try_abort(&w, &paid.txid.unwrap().to_string()).await,
        Err(e) => Err(format!("not made: {e}")),
    };
    says("abortAction", aborted.map(|()| String::new()));

    let (key, id): (String, i64) = sqlx::query_as("SELECT identity_key, user_id FROM users")
        .fetch_one(store.pool())
        .await
        .unwrap();
    let auth = AuthId::with_user_id(key, id);
    let review = WalletStorageWriter::review_status(store, &auth, chrono::Utc::now()).await;
    let said = review.map(|review| review.log).map_err(|e| e.to_string());
    says("the user's review", said);
    let review = MonitorStorage::review_status(store).await;
    let said = review.map(|review| review.log).map_err(|e| e.to_string());
    says("the monitor's review", said);
    answers
}

/// Each door answers for the other rows, whichever opening met the row first.
/// The listing of the actions leaves out a payment whose own txid is bytes and
/// names it; the monitor's review names, in one warning, the payment that it
/// leaves for the row; the user's review counts every request that waits.
#[tokio::test]
async fn the_doors_of_a_store_with_a_txid_stored_as_bytes() {
    let (heard, _guard) = warnings::Warnings::heard();
    let mut failed = Vec::new();
    for at_first in [false, true] {
        for (rows, statements) in rows_of_doors() {
            for bytes in BYTES {
                let scene = format!("{rows}, {bytes}, at the first opening: {at_first}");
                let file = File::left_as(PROVEN).await;
                if !at_first {
                    close(file.opened().await).await;
                }
                for statement in &statements {
                    change(&file, &statement.replace("{}", bytes)).await;
                }
                let store = file.opened().await;
                let of_c = rows == "C" || rows.starts_with("C and its");
                let of_fund = rows == "FUND" || rows == "FUND and its proof";
                for (door, answer) in doors(&store, &heard).await {
                    let (said, named) = match answer {
                        Ok(answer) => answer,
                        Err(e) => {
                            failed.push(format!("{scene}, {door}: {e}"));
                            continue;
                        }
                    };
                    let names = match door {
                        "listActions" => {
                            let left = of_c || of_fund;
                            let listed = said.split(' ').count();
                            assert_eq!(listed, if left { 2 } else { 3 }, "{scene}: {said}");
                            left.then_some(if of_c { 3 } else { 1 })
                        }
                        "the user's review" => {
                            let waits = said.starts_with("Found 1 aged");
                            assert_eq!(waits, !rows.contains("reads"), "{scene}: {said}");
                            rows.ends_with("completed").then_some(3)
                        }
                        "the monitor's review" if of_c => Some(3),
                        "the monitor's review" if rows == "P and its request" => Some(2),
                        _ => None,
                    };
                    let its_name = names.map(|row| format!("the row of transaction {row} cannot"));
                    let its_name = its_name.unwrap_or_default();
                    let one = named.len() == usize::from(names.is_some());
                    if !one || !named.iter().all(|n| n.contains(&its_name)) {
                        failed.push(format!("{scene}, {door}: named {named:?}"));
                    }
                }
                close(store).await;
            }
        }
    }
    assert!(failed.is_empty(), "\n{}", failed.join("\n"));
}

/// The word of a request ends its payment beside another whose line holds a
/// txid stored as bytes. That one stands, as it does where a broadcaster may
/// hold what is built on it, and the row is named.
#[tokio::test]
async fn a_review_ends_the_other_payments_and_leaves_the_one_it_cannot_judge() {
    let (heard, _guard) = warnings::Warnings::heard();
    let q = "ab".repeat(32);
    for bytes in BYTES {
        let file = File::left_as(PROVEN).await;
        close(file.opened().await).await;
        for statement in [
            &format!("UPDATE transactions SET txid = {bytes} WHERE transaction_id = 3"),
            "UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2",
            &format!(
                "INSERT INTO transactions \
                   (transaction_id, user_id, status, reference, is_outgoing, description, txid) \
                 VALUES (9, 1, 'sending', 'q', 1, '', '{q}')"
            ),
            &format!(
                "INSERT INTO proven_tx_reqs (txid, status, history, raw_tx) \
                 VALUES ('{q}', 'invalid', '{{}}', X'')"
            ),
        ] {
            change(&file, statement).await;
        }
        let store = file.opened().await;
        heard.with("");
        MonitorStorage::review_status(&store).await.unwrap();
        let named = heard.with(LEFT);
        assert_eq!(named.len(), 1, "{named:?}");
        assert!(named[0].contains("the row of transaction 3 "), "{named:?}");
        let words: Vec<String> =
            sqlx::query_scalar("SELECT status FROM transactions ORDER BY +transaction_id")
                .fetch_all(store.pool())
                .await
                .unwrap();
        let stand = ["completed", "unproven", "unproven", "completed", "failed"];
        assert_eq!(words, stand, "{bytes}");
        close(store).await;
    }
}

/// The abort of the payment whose own txid is bytes is refused, by the number
/// of its row, and writes nothing. 0.13.10 made the payment, which is kept with
/// `noSend` and which an abort ends.
#[tokio::test]
async fn the_abort_of_the_payment_whose_txid_is_bytes_names_its_row() {
    for bytes in BYTES {
        let file = File::left_as(include_str!("fixtures/data/older_version/payments.sql")).await;
        close(file.opened().await).await;
        let damage = format!("UPDATE transactions SET txid = {bytes} WHERE transaction_id = 3");
        change(&file, &damage).await;
        let store = file.opened().await;
        let w = wallet(&store).await;
        let reference: String =
            sqlx::query_scalar("SELECT reference FROM transactions WHERE transaction_id = 3")
                .fetch_one(store.pool())
                .await
                .unwrap();
        let before = rows(&store).await;
        let refused = try_abort(&w, &reference).await.unwrap_err();
        assert!(refused.contains("the row of transaction 3 "), "{refused}");
        assert!(rows(&store).await == before, "{bytes}");
        drop(w);
        close(store).await;
    }
}
