//! AN OPENING NEVER FAILS OVER WHAT ITS PASS OF THE ENDED PARENTS CANNOT READ
//! (`storage_sqlx/ended_roots.rs`): the stores 0.13.10 left with C built on
//! the ended P, a row on the pass's way damaged. The store opens, through
//! `make_available` and through `migrate`; the payment that is left is named
//! once, and the others are recorded.
//!
//! Each damage is met by a later opening, and by the first one by this
//! version where that one's other readings let it by: the first reads every
//! transaction's txid and bytes into the index of inputs (`whole_index.rs`),
//! which leaves a txid of another kind and refuses a proof's bytes of one.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/ended_parent.rs"]
mod ended_parent;
#[path = "common/standing.rs"]
mod standing;
#[path = "common/warnings.rs"]
mod warnings;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, Wallet, WalletStorageWriter};
use ended_parent::*;
use sqlx::{Connection, Row};
use standing::*;

/// The marker of the warning that names what an opening left unread.
const LEFT: &str = "ended_parent_left_unread";

/// Says of C, the payment in the row 3, that a broadcaster calls it mined.
const C_MINED: &str = "UPDATE broadcast_seen SET status = 'mined' \
    WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 3)";

/// Each damage: its name, whether the first opening's other readings let it by,
/// and the statements that do it. P is the row 2.
fn damages() -> Vec<(&'static str, bool, Vec<&'static str>)> {
    let of_c = "WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 3)";
    let seen = |change: &str| -> &'static str {
        Box::leak(format!("UPDATE broadcast_seen SET {change} {of_c}").into_boxed_str())
    };
    vec![
        (
            "C's status is bytes",
            true,
            vec!["UPDATE transactions SET status = X'01' WHERE transaction_id = 3"],
        ),
        (
            "C's txid is bytes",
            true,
            vec!["UPDATE transactions SET txid = X'01' WHERE transaction_id = 3"],
        ),
        (
            "P's txid is bytes",
            true,
            vec!["UPDATE transactions SET txid = X'01' WHERE transaction_id = 2"],
        ),
        (
            "P's txid is bytes, and its request's",
            true,
            vec![
                "UPDATE proven_tx_reqs SET txid = X'01' \
                 WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 2)",
                "UPDATE transactions SET txid = X'01' WHERE transaction_id = 2",
            ],
        ),
        ("C's word is bytes", true, vec![seen("status = X'01'")]),
        (
            "the bytes of C's request are a number",
            true,
            vec![
                C_MINED,
                "UPDATE proven_tx_reqs SET raw_tx = 7 \
                 WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 3)",
            ],
        ),
        (
            "the bytes of P's proof are a number",
            false,
            vec!["UPDATE proven_txs SET raw_tx = 7 WHERE height = 700102"],
        ),
        (
            "the proof gate's height is no number",
            true,
            vec![
                C_MINED,
                "INSERT INTO monitor_state (key, value) \
                 VALUES ('max_acceptable_proof_height', 'high') \
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            ],
        ),
    ]
}

/// A proof of P, which every reading of the index passes over once it is in it.
const PROOF_OF_P: &str = "INSERT INTO proven_txs \
      (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
    SELECT txid, 700102, 0, '', '', X'00', raw_tx FROM transactions WHERE transaction_id = 2";

/// Lets `column` of `broadcast_seen` hold a NULL, as a table made by hand may.
async fn let_a_null_in(file: &File, column: &str) {
    let mut raw = file.raw().await;
    let sql = format!(
        "PRAGMA writable_schema = ON; \
         UPDATE sqlite_master SET sql = replace(replace(sql, \
           '{column} DATETIME NOT NULL', '{column} DATETIME'), \
           '{column} TEXT NOT NULL', '{column} TEXT') \
         WHERE name = 'broadcast_seen'; \
         PRAGMA writable_schema = OFF;"
    );
    let sql = sqlx::raw_sql(sqlx::AssertSqlSafe(sql));
    sql.execute(&mut raw).await.unwrap();
    raw.close().await.unwrap();
}

async fn change(file: &File, statements: &[&'static str]) {
    let mut raw = file.raw().await;
    for sql in statements {
        let done = sqlx::query(*sql).execute(&mut raw).await.unwrap();
        assert!(done.rows_affected() > 0, "{sql}");
    }
    raw.close().await.unwrap();
}

/// A store this version has opened once, with no record: `dump` as an opening
/// by a version that wrote none left it.
async fn opened_once(dump: &'static str) -> File {
    opened_once_after(dump, &[]).await
}

async fn opened_once_after(dump: &'static str, statements: &[&'static str]) -> File {
    let file = File::left_as(dump).await;
    change(&file, statements).await;
    let store = file.opened().await;
    let delete = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";
    sqlx::query(delete).execute(store.writer()).await.unwrap();
    close(store).await;
    file
}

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

/// An action of 1,000 at once, offered the good coin G alone, is posted.
async fn pays_from_g(store: &StorageSqlx) {
    store.make_available().await.unwrap();
    let root = PrivateKey::from_hex(&"11".repeat(32)).unwrap();
    let w: W = Wallet::new(Some(root), store.clone(), unspent())
        .await
        .unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    let gate = MonitorStorage::set_max_acceptable_proof_height(store, u32::MAX);
    gate.await.unwrap();
    let g = sqlx::query("SELECT output_id FROM outputs WHERE transaction_id = 4")
        .fetch_one(store.pool())
        .await
        .unwrap()
        .get::<i64, _>(0);
    let offer = [g];
    let paid = w.create_action_offering(at_once(1_000), APP, &offer, &[]);
    assert!(paid.await.unwrap().txid.is_some());
    assert_eq!(w.services().call_count("post_beef"), 1);
    let by: Option<i64> = sqlx::query_scalar("SELECT spent_by FROM outputs WHERE output_id = ?")
        .bind(g)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert!(by.is_some());
}

/// Whatever row on its way does not read, the store opens and pays from the
/// good coin, and the payment left is named in one warning, at each opening.
#[tokio::test]
async fn a_row_that_does_not_read_stops_no_opening() {
    let (heard, _guard) = warnings::Warnings::heard();
    let mut failed = Vec::new();
    for (name, at_first, damage) in damages() {
        for by in [By::MakeAvailable, By::Migrate] {
            for first in [true, false] {
                let file = match first {
                    true if !at_first => continue,
                    true => File::left_as(PROVEN).await,
                    false if name.contains("proof are") => {
                        opened_once_after(PROVEN, &[PROOF_OF_P]).await
                    }
                    false => opened_once(PROVEN).await,
                };
                change(&file, &damage).await;
                let scene = format!("{name}, by {by:?}, the first opening: {first}");
                heard.with("");
                for again in [false, true] {
                    let store = match opened(&file, by).await {
                        Ok(store) => store,
                        Err(e) => {
                            failed.push(format!("{scene}: {e}"));
                            break;
                        }
                    };
                    let named = heard.with(LEFT);
                    if named.len() != 1 || !named[0].contains("the ended payment 2 ") {
                        failed.push(format!("{scene}, again: {again}: named {named:?}"));
                    }
                    if !records(&store).await.is_empty() {
                        failed.push(format!("{scene}: a record is written"));
                    }
                    if again {
                        pays_from_g(&store).await;
                    }
                    close(store).await;
                }
            }
        }
    }
    println!("{} failed", failed.len());
    assert!(failed.is_empty(), "\n{}", failed.join("\n"));
}

/// Beside a pair that does not read, whichever is met first, the good pair is
/// recorded, and what is left is named.
#[tokio::test]
async fn a_pair_that_does_not_read_holds_up_no_other() {
    let (heard, _guard) = warnings::Warnings::heard();
    for by in [By::MakeAvailable, By::Migrate] {
        for (p, c) in [(-2, -1), (50, 51)] {
            let file = opened_once(PROVEN).await;
            let mut raw = file.raw().await;
            let second = format!(
                "INSERT INTO transactions (transaction_id, user_id, status, reference, is_outgoing, description, txid) \
                 VALUES ({p}, 1, 'failed', 'second p', 1, '', '{}'), ({c}, 1, X'01', 'second c', 1, '', '{}'); \
                 INSERT INTO proven_tx_reqs (txid, status, raw_tx) VALUES ('{0}', 'invalid', X''); \
                 INSERT INTO outputs (user_id, transaction_id, vout, satoshis, provided_by, purpose, type, spent_by) \
                 VALUES (1, {p}, 0, 500, 'storage', 'change', 'P2PKH', {c})",
                "ab".repeat(32),
                "cd".repeat(32),
            );
            let second = sqlx::raw_sql(sqlx::AssertSqlSafe(second));
            second.execute(&mut raw).await.unwrap();
            raw.close().await.unwrap();
            heard.with("");
            let store = opened(&file, by).await.unwrap();
            let named = heard.with(LEFT);
            assert_eq!(named.len(), 1, "{named:?}");
            assert!(
                named[0].contains(&format!("the ended payment {p} ")),
                "{named:?}"
            );
            assert!(!named[0].contains("the ended payment 2 "), "{named:?}");
            assert_eq!(
                records(&store).await,
                [
                    r#"{"outputId":3,"transactionId":3}"#,
                    r#"{"outputId":4,"transactionId":3}"#
                ]
            );
            close(store).await;
        }
    }
}

/// A NULL on the way reads as nothing said, as it does for the status review:
/// the pair is judged by the rest, and recorded.
#[tokio::test]
async fn a_null_on_the_way_is_nothing_said() {
    let (heard, _guard) = warnings::Warnings::heard();
    for column in ["seen_at", "status"] {
        for by in [By::MakeAvailable, By::Migrate] {
            let file = opened_once(PROVEN).await;
            let_a_null_in(&file, column).await;
            let mut raw = file.raw().await;
            let sql = format!("UPDATE broadcast_seen SET {column} = NULL");
            let sql = sqlx::query(sqlx::AssertSqlSafe(sql));
            assert!(sql.execute(&mut raw).await.unwrap().rows_affected() > 0);
            raw.close().await.unwrap();
            heard.with("");
            let store = opened(&file, by).await.unwrap();
            assert!(heard.with(LEFT).is_empty(), "{column}");
            assert_eq!(records(&store).await.len(), 2, "{column}");
            pays_from_g(&store).await;
            close(store).await;
        }
    }
}
