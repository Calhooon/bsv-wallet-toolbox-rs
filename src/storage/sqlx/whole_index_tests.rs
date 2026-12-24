//! The index of inputs is whole once a store is made available, however it
//! came there, and nothing is written by an opening that finds it so.

use super::*;
use crate::storage::sqlx::reorg_tests::{seed_user, storage};
use crate::storage::sqlx::spends::tests::{indexed, spending, write_as_before, Before};
use crate::storage::WalletStorageWriter;

/// Forgets that the index is whole and how far it was read, as a store from
/// before migration 010 comes, and opens the store again.
pub(crate) async fn index_again(s: &StorageSqlx) {
    forget(s).await;
    s.make_available().await.unwrap();
}

async fn forget(s: &StorageSqlx) {
    for statement in [
        "DELETE FROM monitor_state WHERE key LIKE 'tx_inputs%'",
        "DELETE FROM tx_inputs WHERE source_txid = ''",
    ] {
        sqlx::query(statement).execute(s.writer()).await.unwrap();
    }
}

/// Every row of the index and every note.
async fn index_of(s: &StorageSqlx) -> Vec<(String, i64, String)> {
    sqlx::query_as("SELECT source_txid, source_vout, txid FROM tx_inputs")
        .fetch_all(s.pool())
        .await
        .unwrap()
}

fn row<'a>(tx: &'a (String, Vec<u8>), status: &'a str, raw: Option<&'a [u8]>) -> Before<'a> {
    let txid = &tx.0;
    Before { txid, status, raw }
}

async fn mark_of(s: &StorageSqlx, key: &str) -> Option<i64> {
    sqlx::query_scalar("SELECT value FROM monitor_state WHERE key = ?")
        .bind(key)
        .fetch_optional(s.pool())
        .await
        .unwrap()
}

/// `n` payments, each of a coin of its own, as a version from before wrote.
async fn old_rows(s: &StorageSqlx, n: u32) -> Vec<i64> {
    let (user, _) = seed_user(s).await;
    let coin = "ab".repeat(32);
    let txs: Vec<(String, Vec<u8>)> = (0..n)
        .map(|at| spending(&[(&coin, at)], u64::from(at)))
        .collect();
    let rows: Vec<Before> = txs
        .iter()
        .map(|(txid, raw)| Before {
            txid,
            status: "unproven",
            raw: Some(raw),
        })
        .collect();
    write_as_before(s, user, &rows).await
}

/// Stopped after any batch, the opening after it goes on from there; whole,
/// the next one writes nothing.
#[tokio::test]
async fn an_opening_that_is_stopped_is_gone_on_with() {
    let s = storage().await;
    let rows = 2 * BATCH + 7;
    let ids = old_rows(&s, rows as u32).await;
    forget(&s).await;
    let (table, id) = HOLDERS[0];
    for batches in 1..=2 {
        let read = s.index_a_batch(table, id).await.unwrap();
        let to = ids[(batches * BATCH - 1) as usize];
        assert_eq!(read, Some((BATCH as u64, to)));
        assert_eq!(indexed(&s).await, batches * BATCH);
        assert_eq!(mark_of(&s, &mark(table)).await, Some(to));
        assert_eq!(mark_of(&s, WHOLE).await, None, "not whole yet");
    }
    // What was read is not read again: its rows would come back.
    sqlx::query("DELETE FROM tx_inputs WHERE source_vout < 5")
        .execute(s.writer())
        .await
        .unwrap();
    s.make_available().await.unwrap();
    assert_eq!(indexed(&s).await, rows - 5);
    assert_eq!(mark_of(&s, WHOLE).await, Some(1));

    let changes = || async {
        sqlx::query_scalar::<_, i64>("SELECT total_changes()")
            .fetch_one(s.writer())
            .await
            .unwrap()
    };
    let before = changes().await;
    s.make_available().await.unwrap();
    assert_eq!(changes().await, before);
}

/// A write that fails half way through an opening is the opening's error,
/// and nothing says the index is whole.
#[tokio::test]
async fn an_opening_whose_write_fails_is_refused_and_leaves_no_mark() {
    let s = storage().await;
    old_rows(&s, 20).await;
    forget(&s).await;
    for statement in [
        "CREATE TRIGGER planted BEFORE INSERT ON tx_inputs WHEN NEW.source_vout = 12 \
         BEGIN SELECT RAISE(ABORT, 'planted'); END",
        "DROP TRIGGER planted",
    ] {
        sqlx::query(statement).execute(s.writer()).await.unwrap();
        let opened = s.make_available().await;
        let refused = statement.starts_with("CREATE");
        assert_eq!(opened.is_err(), refused, "{opened:?}");
        assert_eq!(mark_of(&s, WHOLE).await.is_some(), !refused);
        assert_eq!(indexed(&s).await, if refused { 0 } else { 20 });
    }
}

/// Bytes only a proof's row or a request holds are read, a copy that cannot
/// be read is passed over for one that can, and what none can is noted.
#[tokio::test]
async fn every_table_that_holds_bytes_is_read() {
    let s = storage().await;
    let (user, _) = seed_user(&s).await;
    let coin = "cd".repeat(32);
    let txs: Vec<(String, Vec<u8>)> = (0..4)
        .map(|n| spending(&[(&coin, n)], u64::from(n)))
        .collect();
    let bad = [1u8, 2, 3];
    let row = |n: usize, raw| Before {
        txid: &txs[n].0,
        status: "unproven",
        raw,
    };
    let rows = [
        row(0, None),
        row(1, None),
        row(2, Some(&bad[..])),
        row(3, Some(&bad[..])),
    ];
    write_as_before(&s, user, &rows).await;
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?, 100, 0, '', '', x'00', ?)",
    )
    .bind(&txs[0].0)
    .bind(&txs[0].1)
    .execute(s.writer())
    .await
    .unwrap();
    for n in [1, 2] {
        sqlx::query("INSERT INTO proven_tx_reqs (status, txid, raw_tx) VALUES ('unmined', ?, ?)")
            .bind(&txs[n].0)
            .bind(&txs[n].1)
            .execute(s.writer())
            .await
            .unwrap();
    }
    index_again(&s).await;
    let read: Vec<(String, i64)> = sqlx::query_as(
        "SELECT txid, source_vout FROM tx_inputs WHERE source_txid <> '' ORDER BY source_vout",
    )
    .fetch_all(s.pool())
    .await
    .unwrap();
    let expected: Vec<(String, i64)> = (0..3).map(|n| (txs[n].0.clone(), n as i64)).collect();
    assert_eq!(read, expected);
    let noted: Vec<String> =
        sqlx::query_scalar("SELECT txid FROM tx_inputs WHERE source_txid = ''")
            .fetch_all(s.pool())
            .await
            .unwrap();
    assert_eq!(noted, vec![txs[3].0.clone()]);
}

/// EVERY WRITE OF AN EARLIER VERSION IS READ AT THE NEXT OPENING, whatever its
/// clock says: a new row, bytes put in an unsigned one, bytes a sync adds to a
/// row and leaves its stamp, others changed, those of a proof's row and of a
/// request; and rows of a store made again without the triggers.
#[tokio::test]
async fn what_an_earlier_version_writes_after_is_read_at_the_next_opening() {
    let s = storage().await;
    let (user, _) = seed_user(&s).await;
    let coin = "ab".repeat(32);
    let txs: Vec<(String, Vec<u8>)> = (0..7)
        .map(|n| spending(&[(&coin, n)], u64::from(n)))
        .collect();
    let bytes = |n: usize| Some(&txs[n].1[..]);
    // Made before: 1 to 3 have no bytes.
    let rows = [0, 1, 2, 3].map(|n: usize| row(&txs[n], "nosend", bytes(n).filter(|_| n == 0)));
    let ids = write_as_before(&s, user, &rows).await;
    let at = |n: usize| (coin.clone(), n as i64, txs[n].0.clone());
    s.make_available().await.unwrap();
    assert_eq!(index_of(&s).await, [at(0)]);

    let old = "2001-01-01T00:00:00+00:00";
    for (sql, n) in [
        (
            "UPDATE transactions SET raw_tx = ?1, updated_at = ?3 WHERE txid = ?2",
            1,
        ),
        (
            "UPDATE transactions SET raw_tx = COALESCE(raw_tx, ?1) WHERE txid = ?2 AND ?3 <> ''",
            2,
        ),
        (
            "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, \
               raw_tx, updated_at) VALUES (?2, 100, 0, '', '', x'00', ?1, ?3)",
            3,
        ),
        (
            "INSERT INTO proven_tx_reqs (status, raw_tx, txid, updated_at) \
             VALUES ('unmined', ?1, upper(?2), ?3)",
            4,
        ),
    ] {
        let write = sqlx::query(sql).bind(bytes(n)).bind(&txs[n].0).bind(old);
        write.execute(s.writer()).await.unwrap();
    }
    write_as_before(&s, user, &[row(&txs[5], "failed", bytes(5))]).await;
    s.make_available().await.unwrap();
    assert_eq!(index_of(&s).await, (0..6).map(at).collect::<Vec<_>>());

    // A row made another transaction's.
    sqlx::query("UPDATE transactions SET txid = ?, raw_tx = ? WHERE transaction_id = ?")
        .bind(&txs[6].0)
        .bind(&txs[6].1)
        .bind(ids[0])
        .execute(s.writer())
        .await
        .unwrap();
    s.make_available().await.unwrap();
    assert_eq!(index_of(&s).await, (0..7).map(at).collect::<Vec<_>>());

    // Without the triggers nothing is told: every row is read again.
    for statement in [
        "DROP TRIGGER tx_inputs_new_transactions",
        "DELETE FROM tx_inputs",
    ] {
        sqlx::query(statement).execute(s.writer()).await.unwrap();
    }
    s.make_available().await.unwrap();
    assert_eq!(index_of(&s).await, (1..7).map(at).collect::<Vec<_>>());
}

/// Bytes purged before the next opening are no bytes that cannot be read.
#[tokio::test]
async fn bytes_that_are_gone_again_are_not_noted() {
    let s = storage().await;
    let (user, _) = seed_user(&s).await;
    let tx = spending(&[(&"ab".repeat(32), 0)], 1);
    write_as_before(&s, user, &[row(&tx, "completed", Some(&tx.1))]).await;
    sqlx::query("UPDATE transactions SET raw_tx = NULL")
        .execute(s.writer())
        .await
        .unwrap();
    s.make_available().await.unwrap();
    assert_eq!(index_of(&s).await, []);
}

/// A row whose own bytes are damaged is read from the copy another table holds
/// whole, whatever its word, at the first opening and at a later one.
#[tokio::test]
async fn a_damaged_row_is_read_from_the_copy_that_hashes() {
    for first in [true, false] {
        let s = storage().await;
        let (user, _) = seed_user(&s).await;
        let coin = "cd".repeat(32);
        let txs: Vec<(String, Vec<u8>)> = (0..4)
            .map(|n| spending(&[(&coin, n)], u64::from(n)))
            .collect();
        let bad = Some(&[1u8, 2, 3][..]);
        let rows = ["failed", "unproven", "failed", "completed"];
        let rows: Vec<Before> = txs
            .iter()
            .zip(rows)
            .map(|(tx, word)| row(tx, word, bad))
            .collect();
        write_as_before(&s, user, &rows).await;
        for (n, tx) in txs.iter().enumerate() {
            let sql = match n < 2 {
                true => {
                    "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, \
                       merkle_path, raw_tx) VALUES (?, 100, 0, '', '', x'00', ?)"
                }
                false => {
                    "INSERT INTO proven_tx_reqs (status, txid, raw_tx) VALUES ('unmined', ?, ?)"
                }
            };
            let write = sqlx::query(sql).bind(&tx.0).bind(&tx.1);
            write.execute(s.writer()).await.unwrap();
        }
        if first {
            forget(&s).await;
        }
        s.make_available().await.unwrap();
        let read = (0..4).map(|n| (coin.clone(), n as i64, txs[n].0.clone()));
        assert_eq!(
            index_of(&s).await,
            read.collect::<Vec<_>>(),
            "first {first}"
        );
    }
}

/// An earlier version's store, or its later writes, may hold a coin open that
/// a payment which stands spends: it is closed before a call is served.
#[tokio::test]
async fn an_open_coin_a_standing_payment_spends_is_closed_by_the_opening() {
    for first in [true, false] {
        let s = storage().await;
        let (user, _) = seed_user(&s).await;
        let made = spending(&[(&"cd".repeat(32), 0)], 1);
        let ids = write_as_before(&s, user, &[row(&made, "completed", Some(&made.1))]).await;
        s.make_available().await.unwrap();
        for vout in 0..2 {
            sqlx::query(
                "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, \
                   satoshis, provided_by, purpose, type, txid) \
                 VALUES (?, ?, 1, 1, ?, 1000, 'storage', 'change', 'P2PKH', ?)",
            )
            .bind(user)
            .bind(ids[0])
            .bind(vout)
            .bind(&made.0)
            .execute(s.writer())
            .await
            .unwrap();
        }
        let x = spending(&[(&made.0, 0)], 2);
        let ended = spending(&[(&made.0, 1)], 3);
        let rows = [
            row(&x, "unproven", Some(&x.1)),
            row(&ended, "failed", Some(&ended.1)),
        ];
        let by = write_as_before(&s, user, &rows).await;
        if first {
            forget(&s).await;
        }
        s.make_available().await.unwrap();
        let coins: Vec<(bool, Option<i64>)> =
            sqlx::query_as("SELECT spendable, spent_by FROM outputs ORDER BY vout")
                .fetch_all(s.pool())
                .await
                .unwrap();
        assert_eq!(coins, [(false, Some(by[0])), (true, None)], "first {first}");
    }
}
