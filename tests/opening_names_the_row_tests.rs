//! AN OPENING REFUSED FOR A ROW WHOSE `txid` IS NOT TEXT NAMES THE ROW. The
//! first opening of a store reads every row of the three tables that hold a
//! transaction's bytes (`whole_index.rs`). Here one row's `txid` is stored as
//! bytes, in each of the three, and the store is opened by `make_available`
//! and by `migrate`: what the error says, what the opening writes, and that
//! the store opens once the row is text.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/ended_parent.rs"]
mod ended_parent;
#[path = "common/standing.rs"]
mod standing;

use std::collections::BTreeMap;

use bsv_rs::transaction::Transaction;
use bsv_wallet_toolbox_rs::{Error, StorageSqlx, WalletStorageWriter};
use ended_parent::*;
use sqlx::Connection;

/// A txid stored as bytes: the 32 of the hash, and one byte.
const BYTES: [&str; 2] = ["unhex(txid)", "X'01'"];

/// The rows damaged: the payment C, its request, and the proof of the payment
/// FUND; each with the transaction it is of.
const ROWS: [Row; 3] = [
    Row("transactions", "transaction_id", 3, 3),
    Row("proven_txs", "proven_tx_id", 1, 1),
    Row("proven_tx_reqs", "proven_tx_req_id", 2, 3),
];

/// How the error of a column that holds bytes where text is asked reads.
const NOT_TEXT: &str = "error occurred while decoding column 1: mismatched types; \
    Rust type `alloc::string::String` (as SQL type `TEXT`) is not compatible with SQL type `BLOB`";

/// A table, its row number's column, a row, and the row of its transaction.
#[derive(Clone, Copy, Debug)]
struct Row(&'static str, &'static str, i64, i64);

#[derive(Clone, Copy, Debug)]
enum By {
    MakeAvailable,
    Migrate,
}

/// The next process's opening, by one of its two doors.
async fn opened(file: &File, by: By) -> Result<StorageSqlx, Error> {
    let store = StorageSqlx::open(&file.path).await.unwrap();
    let opened = match by {
        By::MakeAvailable => store.make_available().await.map(drop),
        By::Migrate => store.migrate("older", &"1".repeat(64)).await.map(drop),
    };
    match opened {
        Ok(()) => Ok(store),
        Err(e) => {
            close(store).await;
            Err(e)
        }
    }
}

/// The words of a refused opening, whose kind is the one of a store's read.
async fn refused(file: &File, by: By) -> String {
    match opened(file, by).await {
        Err(Error::SqlxError(words)) => words,
        Err(e) => panic!("another kind: {e:?}"),
        Ok(_) => panic!("opened"),
    }
}

async fn change(file: &File, sql: String) {
    let mut raw = file.raw().await;
    let done = sqlx::query(sqlx::AssertSqlSafe(sql.clone()));
    let done = done.execute(&mut raw).await.unwrap();
    assert!(done.rows_affected() > 0, "{sql}");
    raw.close().await.unwrap();
}

async fn damage(file: &File, Row(table, id, row, _): Row, bytes: &str) {
    let sql = format!("UPDATE {table} SET txid = {bytes} WHERE {id} = {row}");
    change(file, sql).await;
}

/// Every row in the file, by its table, read with no opening.
async fn held(file: &File) -> BTreeMap<String, Vec<String>> {
    let store = StorageSqlx::open(&file.path).await.unwrap();
    let held = rows(&store).await;
    close(store).await;
    held
}

/// Both doors refuse the store, at every opening, and the error names the
/// table and the row's number. The first of them brings the tables of this
/// version and its own marks, and leaves every row the store held as it was;
/// the next writes nothing of the file.
#[tokio::test]
async fn an_opening_refused_for_a_txid_stored_as_bytes_names_the_row() {
    for at in ROWS {
        for bytes in BYTES {
            for by in [By::MakeAvailable, By::Migrate] {
                let scene = format!("{at:?}, {bytes}, {by:?}");
                let file = File::left_as(PROVEN).await;
                damage(&file, at, bytes).await;
                let before = held(&file).await;
                let Row(table, id, row, _) = at;
                let words = format!("{NOT_TEXT}: the txid of {table} row {row} ({id}) is not text");

                assert_eq!(refused(&file, by).await, words, "{scene}");
                let after = held(&file).await;
                for (table, rows) in &before {
                    let own = ["monitor_state", "_sqlx_migrations"].contains(&table.as_str());
                    let now = &after[table];
                    assert!(own || now == rows, "{scene}: {table}: {rows:?} {now:?}");
                }

                let bytes_before = std::fs::read(&file.path).unwrap();
                assert_eq!(refused(&file, by).await, words, "{scene}, again");
                let same = std::fs::read(&file.path).unwrap() == bytes_before;
                assert!(same, "{scene}: the next opening wrote");
            }
        }
    }
}

/// Where several rows are such, the error names the one the opening met, the
/// first in the order it reads them, and says how many there are. Once that
/// one is text the next opening names the next.
#[tokio::test]
async fn of_several_such_rows_the_first_is_named_and_all_are_counted() {
    for by in [By::MakeAvailable, By::Migrate] {
        let file = File::left_as(PROVEN).await;
        let rows = [
            Row("transactions", "transaction_id", 2, 2),
            Row("transactions", "transaction_id", 3, 3),
            Row("proven_txs", "proven_tx_id", 1, 1),
            Row("proven_tx_reqs", "proven_tx_req_id", 2, 3),
        ];
        for at in rows {
            damage(&file, at, "unhex(txid)").await;
        }
        for (met, Row(table, id, row, _)) in rows.into_iter().enumerate() {
            let mut words = format!("{NOT_TEXT}: the txid of {table} row {row} ({id}) is not text");
            if met < 3 {
                let all = 4 - met;
                words += &format!(
                    "; {all} rows of transactions, proven_txs and proven_tx_reqs have such a txid"
                );
            }
            assert_eq!(refused(&file, by).await, words, "{by:?}");
            let text = format!("UPDATE {table} SET txid = lower(hex(txid)) WHERE {id} = {row}");
            change(&file, text).await;
        }
        close(opened(&file, by).await.unwrap()).await;
    }
}

/// The row's txid is text again: the store opens by either door, each input of
/// that row's bytes, which no other row holds, is in the index under its txid,
/// and a coin of the store's they spend, left open, is closed.
#[tokio::test]
async fn a_store_whose_row_is_text_again_opens_with_its_index_whole() {
    for at in ROWS {
        for bytes in BYTES {
            for by in [By::MakeAvailable, By::Migrate] {
                let scene = format!("{at:?}, {bytes}, {by:?}");
                let file = File::left_as(PROVEN).await;
                let Row(table, id, row, of) = at;
                let mut raw = file.raw().await;
                let sql = format!("SELECT txid, raw_tx FROM {table} WHERE {id} = {row}");
                let (txid, tx): (String, Vec<u8>) = sqlx::query_as(sqlx::AssertSqlSafe(sql))
                    .fetch_one(&mut raw)
                    .await
                    .unwrap();
                raw.close().await.unwrap();
                // No other row holds the bytes: one is emptied where there is one.
                for other in ["transactions", "proven_tx_reqs"] {
                    if other != table && (other, of) != ("proven_tx_reqs", 1) {
                        let sql = format!("UPDATE {other} SET raw_tx = X'' WHERE txid = '{txid}'");
                        change(&file, sql).await;
                    }
                }
                let open = "UPDATE outputs SET spendable = 1, spent_by = NULL WHERE output_id = 3";
                change(&file, open.to_string()).await;
                damage(&file, at, bytes).await;
                refused(&file, by).await;

                change(
                    &file,
                    format!("UPDATE {table} SET txid = '{txid}' WHERE {id} = {row}"),
                )
                .await;
                let store = opened(&file, by).await.unwrap();
                for input in Transaction::from_binary(&tx).unwrap().inputs() {
                    let spent_by: Vec<String> = sqlx::query_scalar(
                        "SELECT txid FROM tx_inputs \
                         WHERE source_txid = ? AND source_vout = ? AND vin IS NOT NULL",
                    )
                    .bind(input.get_source_txid().unwrap().to_string())
                    .bind(input.source_output_index)
                    .fetch_all(store.pool())
                    .await
                    .unwrap();
                    assert!(spent_by.contains(&txid), "{scene}: {spent_by:?}");
                }
                let open: bool =
                    sqlx::query_scalar("SELECT spendable FROM outputs WHERE output_id = 3")
                        .fetch_one(store.pool())
                        .await
                        .unwrap();
                assert!(!open, "{scene}: a coin C spends is open");
                close(store).await;
            }
        }
    }
}
