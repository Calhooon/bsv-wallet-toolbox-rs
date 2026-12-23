//! What the check of a chunk's opened coins costs the writer (#839).

use super::{close_spent, settle_run, Waits};
use crate::storage::{StorageSqlx, WalletStorageWriter};

/// 1,000 coins opened by one chunk on a store of 100,000 transactions, 10 of
/// them pending and each spending one of the coins: those ten are spent, the
/// others open, and the check holds the writer under 100 ms. The end of the run
/// records the ten spenders.
#[tokio::test]
async fn a_chunk_of_new_coins_asks_the_pending_transactions_once() {
    let s = StorageSqlx::in_memory().await.unwrap();
    s.migrate("cost", &"a".repeat(64)).await.unwrap();
    let (user, _) = s.find_or_insert_user(&"02".repeat(33)).await.unwrap();
    let mut tx = s.write_tx().await.unwrap();
    for sql in [
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100000) \
         INSERT INTO transactions (user_id, status, reference, is_outgoing, description, txid, raw_tx) \
         SELECT ?, 'completed', 'r' || i, 1, 'x', lower(hex(randomblob(32))), randomblob(300) FROM n",
        "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, satoshis, \
         provided_by, purpose, type, txid) \
         SELECT ?, transaction_id, 1, 1, 0, 1000, 'storage', 'change', 'P2PKH', txid \
         FROM transactions ORDER BY transaction_id LIMIT 1000",
    ] {
        sqlx::query(sql)
            .bind(user.user_id)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    let coins: Vec<(i64, String)> =
        sqlx::query_as("SELECT output_id, txid FROM outputs ORDER BY output_id")
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    let mut expected = Vec::new();
    for (i, (coin, source)) in coins.iter().step_by(100).enumerate() {
        let mut source = hex::decode(source).unwrap();
        source.reverse();
        let spender = 50_000 + i as i64;
        let raw = [
            &[1, 0, 0, 0, 1][..],
            &source,
            &[0, 0, 0, 0, 0, 255, 255, 255, 255],
            &[1, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0x51, 0, 0, 0, 0],
        ]
        .concat();
        let txid = bsv_rs::transaction::Transaction::from_binary(&raw)
            .unwrap()
            .id();
        sqlx::query(
            "UPDATE transactions SET status = 'unproven', raw_tx = ?, txid = ? WHERE transaction_id = ?",
        )
        .bind(&raw)
        .bind(txid)
        .bind(spender)
        .execute(&mut *tx)
        .await
        .unwrap();
        expected.push((*coin, spender));
    }
    let opened: Vec<(i64, &str, u32)> = coins.iter().map(|(id, t)| (*id, t.as_str(), 0)).collect();

    let started = std::time::Instant::now();
    close_spent(&mut tx, user.user_id, &[], &opened)
        .await
        .unwrap();
    let held = started.elapsed();
    println!("close_spent: {held:?}");

    let closed: Vec<i64> =
        sqlx::query_scalar("SELECT output_id FROM outputs WHERE spendable = 0 ORDER BY output_id")
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    let coins: Vec<i64> = expected.iter().map(|(coin, _)| *coin).collect();
    assert_eq!(closed, coins);
    assert!(held.as_millis() < 100, "the check took {held:?}");

    // The end of the run reads every transaction of the user, once.
    let started = std::time::Instant::now();
    let mut waits = Waits::default();
    settle_run(&mut tx, user.user_id, &mut waits).await.unwrap();
    println!("settle_run: {:?}", started.elapsed());
    let spent: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT output_id, spent_by FROM outputs WHERE spendable = 0 ORDER BY output_id",
    )
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    assert_eq!(spent, expected);
}
