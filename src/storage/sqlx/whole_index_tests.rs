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
    exec(s, "DELETE FROM monitor_state WHERE key LIKE 'tx_inputs%'").await;
    exec(s, "DELETE FROM tx_inputs WHERE source_txid = ''").await;
}

async fn exec(s: &StorageSqlx, statement: &'static str) {
    sqlx::query(statement).execute(s.writer()).await.unwrap();
}

/// How many rows the writer has changed.
async fn changes(s: &StorageSqlx) -> i64 {
    sqlx::query_scalar("SELECT total_changes()")
        .fetch_one(s.writer())
        .await
        .unwrap()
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

/// Dates the store and its rows a day before now, by the store's own clock.
/// One made in the second its marks are set is read from the start whatever
/// they say, so a test of what they spare or miss is of an older store, or it
/// tells of the machine's speed.
async fn made_a_day_ago(s: &StorageSqlx) {
    exec(
        s,
        "UPDATE settings SET created_at = datetime('now', '-1 day')",
    )
    .await;
    exec(
        s,
        "UPDATE transactions SET updated_at = datetime('now', '-1 day')",
    )
    .await;
}

/// Stopped after any batch, the opening after it goes on from there: the index
/// is what the stored bytes say, row for row, with no row noted. Whole, the
/// next one writes nothing.
#[tokio::test]
async fn an_opening_that_is_stopped_is_gone_on_with() {
    let s = storage().await;
    let rows = 2 * BATCH + 7;
    let ids = old_rows(&s, rows as u32).await;
    made_a_day_ago(&s).await;
    let txids: Vec<String> =
        sqlx::query_scalar("SELECT txid FROM transactions ORDER BY transaction_id")
            .fetch_all(s.pool())
            .await
            .unwrap();
    let coin = "ab".repeat(32);
    let (table, id) = HOLDERS[0];
    for taken in [0, 5] {
        exec(&s, "DELETE FROM tx_inputs").await;
        forget(&s).await;
        for batches in 1..=2 {
            let mut left = Unreadable::default();
            let read = s.index_a_batch(table, id, &mut left).await.unwrap();
            let to = ids[(batches * BATCH - 1) as usize];
            assert_eq!(read, Some((BATCH as u64, to)));
            assert_eq!(indexed(&s).await, batches * BATCH);
            assert_eq!(mark_of(&s, &mark(table)).await, Some(to));
            assert_eq!(mark_of(&s, WHOLE).await, None, "not whole yet");
        }
        // What was read is not read again: the rows taken would come back.
        sqlx::query("DELETE FROM tx_inputs WHERE source_vout < ?")
            .bind(taken)
            .execute(s.writer())
            .await
            .unwrap();
        s.make_available().await.unwrap();
        let held: Vec<(String, i64, String)> = (taken..rows)
            .map(|at| (coin.clone(), at, txids[at as usize].clone()))
            .collect();
        let mut index = index_of(&s).await;
        index.sort_unstable();
        assert!(index == held, "{} of {}", index.len(), held.len());
        assert_eq!(mark_of(&s, WHOLE).await, Some(1));

        let before = changes(&s).await;
        s.make_available().await.unwrap();
        assert_eq!(changes(&s).await, before);
    }
}

/// What this version wrote since is found indexed, and an opening writes
/// nothing for it but the marks, once more than `RE_READ` rows were read.
#[tokio::test]
async fn an_opening_after_this_versions_own_writes_only_moves_the_marks() {
    let s = storage().await;
    s.make_available().await.unwrap();
    let ids = old_rows(&s, RE_READ as u32 + 1).await;
    index_again(&s).await;
    let table = HOLDERS[0].0;
    for (moved, back) in [(false, RE_READ as i64), (true, RE_READ as i64 + 1)] {
        let to = ids[RE_READ] - back;
        let mut w = s.writer_conn().await.unwrap();
        set_on(&mut w, &mark(table), to).await.unwrap();
        // Past every stamp: the rows past the mark alone are read.
        let later = Utc::now() + chrono::Duration::days(2);
        began_on(&mut w, later).await.unwrap();
        drop(w);
        let before = changes(&s).await;
        s.make_available().await.unwrap();
        assert_eq!(changes(&s).await > before, moved);
        let now = if moved { ids[RE_READ] } else { to };
        assert_eq!(mark_of(&s, &mark(table)).await, Some(now));
    }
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
        assert_eq!(mark_of(&s, WHOLE).await, Some(i64::from(!refused)));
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

/// The rows stamped since are found by the index of the stamps, not by a walk.
#[tokio::test]
async fn the_stamps_are_sought() {
    let s = storage().await;
    let sql = format!("EXPLAIN QUERY PLAN {STAMPED}");
    let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .fetch_all(s.pool())
        .await
        .unwrap();
    let sought = "SEARCH transactions USING COVERING INDEX idx_transactions_updated_at";
    let steps: Vec<&String> = plan.iter().map(|step| &step.3).collect();
    assert_eq!(steps.iter().filter(|s| s.starts_with(sought)).count(), 2);
    assert!(!steps.iter().any(|s| s.starts_with("SCAN")), "{steps:?}");
}

/// WHAT AN EARLIER VERSION WRITES IS READ AT THE NEXT OPENING: a new row in
/// each table that holds bytes, whatever its stamp; and bytes put in a row of
/// `transactions` that was there, by the stamp in either spelling, or by the
/// new proof they came with where the stamp is left (0.13.10's sync).
#[tokio::test]
async fn what_an_earlier_version_writes_after_is_read_at_the_next_opening() {
    let s = storage().await;
    let (user, _) = seed_user(&s).await;
    let coin = "ab".repeat(32);
    let txs: Vec<(String, Vec<u8>)> = (0..8)
        .map(|n| spending(&[(&coin, n)], u64::from(n)))
        .collect();
    let bytes = |n: usize| Some(&txs[n].1[..]);
    // Made before: 1 to 4 have no bytes.
    let rows = [0, 1, 2, 3, 4].map(|n: usize| row(&txs[n], "nosend", bytes(n).filter(|_| n == 0)));
    let ids = write_as_before(&s, user, &rows).await;
    let at = |n: usize| (coin.clone(), n as i64, txs[n].0.clone());
    let old = "2001-01-01T00:00:00+00:00";
    made_a_day_ago(&s).await;
    s.make_available().await.unwrap();
    assert_eq!(index_of(&s).await, [at(0)]);

    let now = Utc::now();
    let proof = "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, \
                   raw_tx, updated_at) VALUES (?2, 100, 0, '', '', x'00', ?1, ?3)";
    let in_place = "UPDATE transactions SET raw_tx = ?1, updated_at = ?3 WHERE txid = ?2";
    let left = "UPDATE transactions SET raw_tx = COALESCE(raw_tx, ?1) WHERE txid = ?2 AND ?3 <> ''";
    let request = "INSERT INTO proven_tx_reqs (status, raw_tx, txid, updated_at) \
                   VALUES ('unmined', ?1, upper(?2), ?3)";
    for (sql, n, stamp) in [
        (in_place, 1, now.to_rfc3339()),
        (in_place, 2, now.format("%Y-%m-%d %H:%M:%S").to_string()),
        (proof, 3, old.to_string()),
        (left, 3, old.to_string()),
        (proof, 4, old.to_string()),
        (request, 5, old.to_string()),
    ] {
        let write = sqlx::query(sql).bind(bytes(n)).bind(&txs[n].0).bind(stamp);
        write.execute(s.writer()).await.unwrap();
    }
    write_as_before(&s, user, &[row(&txs[6], "failed", bytes(6))]).await;
    s.make_available().await.unwrap();
    assert_eq!(index_of(&s).await, (0..7).map(at).collect::<Vec<_>>());

    // A row made another transaction's.
    sqlx::query(
        "UPDATE transactions SET txid = ?, raw_tx = ?, updated_at = ? WHERE transaction_id = ?",
    )
    .bind(&txs[7].0)
    .bind(&txs[7].1)
    .bind(Utc::now())
    .bind(ids[0])
    .execute(s.writer())
    .await
    .unwrap();
    s.make_available().await.unwrap();
    assert_eq!(index_of(&s).await, (0..8).map(at).collect::<Vec<_>>());
}

/// THE KNOWN LIMIT: bytes put in a row that was there, under a stamp from
/// before the marks, with no new row in any table, are seen by no opening.
/// `index_inputs_again` reads them, and closes the coin they spend.
#[tokio::test]
async fn bytes_put_in_place_under_an_old_stamp_wait_for_the_index_read_again() {
    let s = storage().await;
    let (user, _) = seed_user(&s).await;
    let made = spending(&[(&"cd".repeat(32), 0)], 1);
    let x = spending(&[(&made.0, 0)], 2);
    let rows = [
        row(&made, "completed", Some(&made.1)),
        row(&x, "unproven", None),
    ];
    let ids = write_as_before(&s, user, &rows).await;
    coin_of(&s, user, ids[0], &made.0, 0).await;
    made_a_day_ago(&s).await;
    s.make_available().await.unwrap();
    sqlx::query("UPDATE transactions SET raw_tx = ?, updated_at = ? WHERE transaction_id = ?")
        .bind(&x.1)
        .bind("2001-01-01T00:00:00+00:00")
        .bind(ids[1])
        .execute(s.writer())
        .await
        .unwrap();
    let spent = (made.0.clone(), 0, x.0.clone());

    s.make_available().await.unwrap();
    assert!(!index_of(&s).await.contains(&spent), "the limit");
    assert_eq!(coins(&s).await, [(true, None)]);

    s.index_inputs_again().await.unwrap();
    assert!(index_of(&s).await.contains(&spent));
    assert_eq!(coins(&s).await, [(false, Some(ids[1]))]);
}

/// A coin of `made`'s output `vout`, open.
async fn coin_of(s: &StorageSqlx, user: i64, made: i64, txid: &str, vout: i64) {
    sqlx::query(
        "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, satoshis, \
           provided_by, purpose, type, txid) \
         VALUES (?, ?, 1, 1, ?, 1000, 'storage', 'change', 'P2PKH', ?)",
    )
    .bind(user)
    .bind(made)
    .bind(vout)
    .bind(txid)
    .execute(s.writer())
    .await
    .unwrap();
}

/// Whether each coin is open, and what holds it.
async fn coins(s: &StorageSqlx) -> Vec<(bool, Option<i64>)> {
    sqlx::query_as("SELECT spendable, spent_by FROM outputs ORDER BY vout")
        .fetch_all(s.pool())
        .await
        .unwrap()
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

/// The same where the rows spell the txid in upper case: a note is in lower.
#[tokio::test]
async fn a_damaged_row_in_upper_case_is_read_from_the_copy_that_hashes() {
    let s = storage().await;
    let (user, _) = seed_user(&s).await;
    let coin = "cd".repeat(32);
    let tx = spending(&[(&coin, 0)], 1);
    write_as_before(&s, user, &[row(&tx, "unproven", Some(&[1, 2, 3]))]).await;
    exec(&s, "UPDATE transactions SET txid = upper(txid)").await;
    sqlx::query(
        "INSERT INTO proven_tx_reqs (status, txid, raw_tx) VALUES ('unmined', upper(?), ?)",
    )
    .bind(&tx.0)
    .bind(&tx.1)
    .execute(s.writer())
    .await
    .unwrap();
    s.make_available().await.unwrap();
    assert_eq!(index_of(&s).await, [(coin, 0, tx.0.clone())]);
}

/// Bytes noted as unreadable, and whole ones put in their place with no new
/// row (0.13.10's sync, where it replaces a proof): the next opening reads
/// them and closes the coin they spend.
#[tokio::test]
async fn whole_bytes_put_where_damaged_ones_were_are_read_at_the_next_opening() {
    let s = storage().await;
    let (user, _) = seed_user(&s).await;
    let made = spending(&[(&"cd".repeat(32), 0)], 1);
    let x = spending(&[(&made.0, 0)], 2);
    let rows = [
        row(&made, "completed", Some(&made.1)),
        row(&x, "completed", None),
    ];
    let ids = write_as_before(&s, user, &rows).await;
    coin_of(&s, user, ids[0], &made.0, 0).await;
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?, 100, 0, '', '', x'00', x'010203')",
    )
    .bind(&x.0)
    .execute(s.writer())
    .await
    .unwrap();
    made_a_day_ago(&s).await;
    s.make_available().await.unwrap();
    assert_eq!(coins(&s).await, [(true, None)]);
    let before = changes(&s).await;
    s.make_available().await.unwrap();
    assert_eq!(changes(&s).await, before, "nothing to read yet");

    sqlx::query("UPDATE proven_txs SET raw_tx = ?")
        .bind(&x.1)
        .execute(s.writer())
        .await
        .unwrap();
    s.make_available().await.unwrap();
    assert!(index_of(&s).await.contains(&(made.0.clone(), 0, x.0)));
    assert_eq!(coins(&s).await, [(false, Some(ids[1]))]);
}

/// A mark past the last row of its table is another table's, made anew since:
/// this one is read from the start.
#[tokio::test]
async fn a_table_whose_mark_is_past_its_last_row_is_read_from_the_start() {
    let s = storage().await;
    let ids = old_rows(&s, 3).await;
    exec(
        &s,
        "UPDATE transactions SET updated_at = '2001-01-01 00:00:00'",
    )
    .await;
    for (to, read) in [(ids[2], 0), (ids[2] + 1, 3)] {
        let mut w = s.writer_conn().await.unwrap();
        set_on(&mut w, WHOLE, 1).await.unwrap();
        // Set after the store was made.
        let later = Utc::now() + chrono::Duration::days(2);
        began_on(&mut w, later).await.unwrap();
        set_on(&mut w, &mark(HOLDERS[0].0), to).await.unwrap();
        drop(w);
        s.make_available().await.unwrap();
        assert_eq!(indexed(&s).await, read, "mark {to}");
    }
}

/// 0.13.10 made the store anew and received a payment, so `proven_txs` was
/// empty when this version looked; then it proved one and purged it, whose
/// bytes are in a proof row numbered from 1 again and nowhere else. The mark
/// of an empty table is none: the row is read, and the coin it spends closed.
#[tokio::test]
async fn an_empty_table_keeps_no_mark() {
    let s = storage().await;
    let (user, _) = seed_user(&s).await;
    let first = spending(&[(&"cd".repeat(32), 0)], 1);
    let made = spending(&[(&"cd".repeat(32), 1)], 2);
    let x = spending(&[(&made.0, 0)], 3);
    let proven = |tx: (String, Vec<u8>)| {
        sqlx::query(
            "INSERT INTO proven_txs \
               (proven_tx_id, txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
             VALUES (1, ?, 100, 0, '', '', x'00', ?)",
        )
        .bind(tx.0)
        .bind(tx.1)
    };
    proven(first).execute(s.writer()).await.unwrap();
    s.make_available().await.unwrap();
    let key = mark("proven_txs");
    assert_eq!(mark_of(&s, &key).await, Some(1));

    // Made anew a day ago, after the marks were set.
    exec(&s, "DELETE FROM proven_txs").await;
    let ids = write_as_before(&s, user, &[row(&made, "unproven", Some(&made.1))]).await;
    coin_of(&s, user, ids[0], &made.0, 0).await;
    made_a_day_ago(&s).await;
    let mut w = s.writer_conn().await.unwrap();
    began_on(&mut w, Utc::now() - chrono::Duration::days(2))
        .await
        .unwrap();
    drop(w);
    s.make_available().await.unwrap();
    assert_eq!(mark_of(&s, &key).await, None);
    assert_eq!(coins(&s).await, [(true, None)]);

    let ids = write_as_before(&s, user, &[row(&x, "completed", None)]).await;
    proven(x.clone()).execute(s.writer()).await.unwrap();
    s.make_available().await.unwrap();
    assert!(index_of(&s).await.contains(&(made.0.clone(), 0, x.0)));
    assert_eq!(coins(&s).await, [(false, Some(ids[0]))]);
}

/// An earlier version's store, or its later writes, may hold a coin open that
/// a payment which stands spends: it is closed before a call is served. One an
/// ended payment alone names stays open, and no opening writes for it.
#[tokio::test]
async fn an_open_coin_a_standing_payment_spends_is_closed_by_the_opening() {
    for first in [true, false] {
        let s = storage().await;
        let (user, _) = seed_user(&s).await;
        let made = spending(&[(&"cd".repeat(32), 0)], 1);
        let ids = write_as_before(&s, user, &[row(&made, "completed", Some(&made.1))]).await;
        s.make_available().await.unwrap();
        for vout in 0..2 {
            coin_of(&s, user, ids[0], &made.0, vout).await;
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
        assert_eq!(
            coins(&s).await,
            [(false, Some(by[0])), (true, None)],
            "first {first}"
        );
        let before = changes(&s).await;
        s.make_available().await.unwrap();
        assert_eq!(changes(&s).await, before);
    }
}

/// The first reading notes each confiscation transaction, and no other.
#[tokio::test]
async fn the_first_reading_notes_a_confiscation_transaction() {
    use bsv_rs::transaction::{Transaction, TransactionOutput};
    let s = storage().await;
    let (user, _) = seed_user(&s).await;
    let plain = spending(&[(&"ab".repeat(32), 0)], 1);
    let mut form = Transaction::from_binary(&plain.1).unwrap();
    let first = bsv_rs::script::LockingScript::from_hex("006a04636674780101").unwrap();
    let first = TransactionOutput::new(0, first);
    form.outputs_mut().insert(0, first);
    let form = (form.id(), form.to_binary());
    let rows = [&plain, &form].map(|tx| row(tx, "unproven", Some(&tx.1)));
    write_as_before(&s, user, &rows).await;
    index_again(&s).await;
    let noted: Vec<String> =
        sqlx::query_scalar("SELECT key FROM monitor_state WHERE key LIKE 'confiscation:%'")
            .fetch_all(s.pool())
            .await
            .unwrap();
    assert_eq!(noted, [format!("confiscation:{}", form.0)]);
}
