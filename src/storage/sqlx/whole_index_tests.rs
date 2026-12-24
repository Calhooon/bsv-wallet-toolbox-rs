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
    sqlx::query("DELETE FROM monitor_state WHERE key LIKE 'tx_inputs%'")
        .execute(s.writer())
        .await
        .unwrap();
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
