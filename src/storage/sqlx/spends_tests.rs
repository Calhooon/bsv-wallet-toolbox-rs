//! The two questions of `spends`, over an index that the store's opening has
//! made whole.

use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use sqlx::Row;

use super::*;
use crate::storage::sqlx::reorg_tests::{seed_user, storage};
use crate::storage::sqlx::storage_sqlx::StorageSqlx;
use crate::storage::sqlx::whole_index::tests::index_again;

/// No step of `sql` reads a whole table of the store, or makes an index of
/// its own to do so.
pub(crate) async fn assert_sought(s: &StorageSqlx, sql: &str) {
    let plan: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(format!("EXPLAIN QUERY PLAN {sql}")))
        .fetch_all(s.pool())
        .await
        .unwrap()
        .iter()
        .map(|r| r.get("detail"))
        .collect();
    for step in &plan {
        let whole = step.strip_prefix("SCAN ").is_some_and(|of| {
            ["o", "t", "m", "by", "i", "maker", "tx_inputs", "outputs"]
                .contains(&of.split(' ').next().unwrap())
        });
        let wide = [
            "AUTOMATIC",
            "idx_outputs_spendable",
            "idx_transactions_status",
        ]
        .iter()
        .any(|w| step.contains(w));
        assert!(!whole && !wide, "{step}: {plan:#?}");
    }
}

#[tokio::test]
async fn every_question_seeks_its_rows_by_key() {
    let s = storage().await;
    for sql in [
        AT_COINS_SQL,
        SPENDERS_OF_SQL,
        &line_sql(),
        &format!("SELECT {TOUCHED}"),
    ] {
        assert_sought(&s, sql).await;
    }
    // Whatever statistics a host has made, the coins of a transaction are
    // found by it, and not by a pass over all that are spent.
    for sql in [AT_COINS_SQL, &line_sql()] {
        assert!(!sql.contains(" o.spent_by IS NOT NULL"), "{sql}");
    }
}

/// A transaction that spends `coins`, told apart from others by `n`.
pub(crate) fn spending(coins: &[(&str, u32)], n: u64) -> (String, Vec<u8>) {
    let mut tx = Transaction::new();
    for (txid, vout) in coins {
        let mut input = TransactionInput::new(crate::tid(txid), *vout);
        input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
        tx.inputs_mut().push(input);
    }
    tx.outputs_mut().push(TransactionOutput {
        satoshis: Some(1_000 + n),
        locking_script: LockingScript::from_hex("51").unwrap(),
        change: false,
    });
    (tx.id().to_string(), tx.to_binary())
}

pub(crate) struct Before<'a> {
    pub txid: &'a str,
    pub status: &'a str,
    pub raw: Option<&'a [u8]>,
}

/// Rows as a version from before migration 010 writes them: bytes, and
/// nothing in the index.
pub(crate) async fn write_as_before(s: &StorageSqlx, user: i64, rows: &[Before<'_>]) -> Vec<i64> {
    let mut w = s.write_tx().await.unwrap();
    let mut ids = Vec::new();
    for row in rows {
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, \
             version, lock_time, is_outgoing, raw_tx) \
             VALUES (?1, ?2, ?3, 'ref-' || ?2, 'as before', 0, 1, 0, 1, ?4) RETURNING transaction_id",
        )
        .bind(user)
        .bind(row.txid)
        .bind(row.status)
        .bind(row.raw)
        .fetch_one(&mut *w)
        .await
        .unwrap();
        ids.push(id);
    }
    super::super::storage_sqlx::commit(w).await.unwrap();
    ids
}

pub(crate) async fn indexed(s: &StorageSqlx) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM tx_inputs WHERE source_txid <> ''")
        .fetch_one(s.pool())
        .await
        .unwrap()
}

/// The ids that spend each coin, asked on a reader.
async fn who(s: &StorageSqlx, user: i64, coins: &[Outpoint]) -> Vec<Vec<i64>> {
    let mut conn = s.pool().acquire().await.unwrap();
    let who = who_spends(&mut conn, user, coins, None).await;
    let ids = |at: Vec<Spender>| at.iter().map(|s| s.transaction_id).collect();
    who.unwrap().into_iter().map(ids).collect()
}

async fn built(s: &StorageSqlx, root: i64) -> Vec<(i64, u32)> {
    let mut conn = s.pool().acquire().await.unwrap();
    let line = built_on(&mut conn, &[root]).await.unwrap();
    line.walk(&[root])
}

const COIN: &str = "ab";

/// A coin two transactions spend, one of them ended and then a third built
/// on the second, and a completed one whose bytes its proof's row alone
/// holds.
#[tokio::test]
async fn who_spends_a_coin_and_what_is_built_on_a_transaction() {
    let s = storage().await;
    let (user, _) = seed_user(&s).await;
    let coin = COIN.repeat(32);
    let (a, a_raw) = spending(&[(&coin, 0)], 1);
    let (b, b_raw) = spending(&[(&"cd".repeat(32), 9), (&coin, 0)], 2);
    let (dead, dead_raw) = spending(&[(&coin, 0)], 3);
    let (c, c_raw) = spending(&[(&b, 0)], 4);
    let (d, d_raw) = spending(&[(&c, 0)], 5);
    let (e, e_raw) = spending(&[(&d, 0)], 6);
    // Its bytes are another's: they say nothing of what it spends.
    let lying = "ef".repeat(32);
    let row = |txid, status, raw| Before { txid, status, raw };
    let upper = c.to_uppercase();
    let rows = [
        row(a.as_str(), "unproven", Some(a_raw.as_slice())),
        row(&b, "sending", Some(&b_raw)),
        row(&dead, "failed", Some(&dead_raw)),
        row(&lying, "unproven", Some(&a_raw)),
        row(&upper, "unproven", Some(&c_raw)),
        row(&d, "completed", None),
        row(&e, "unproven", Some(&e_raw)),
    ];
    let ids = write_as_before(&s, user, &rows).await;
    sqlx::query(
        "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx) \
         VALUES (?, 100, 0, '', '', x'00', ?)",
    )
    .bind(&d)
    .bind(&d_raw)
    .execute(s.writer())
    .await
    .unwrap();
    let [c_id, d_id] = [ids[ids.len() - 3], ids[ids.len() - 2]];
    let coins = [(coin.clone(), 0), (coin.clone(), 1), (b.clone(), 0)];
    let spenders = vec![vec![ids[0], ids[1]], vec![], vec![c_id]];
    // No further than the completed one.
    let line = vec![(c_id, 1), (d_id, 2)];

    index_again(&s).await;
    assert_eq!(
        indexed(&s).await,
        7,
        "each input of bytes that are the row's own"
    );
    assert_eq!(who(&s, user, &coins).await, spenders);
    assert_eq!(built(&s, ids[1]).await, line);
}

/// The one read a completion makes says "nothing" of an ordinary payment's
/// coin alone: never beside a coin that
/// another transaction, a maker with no proof or an action not signed
/// touches.
#[tokio::test]
async fn a_coin_anything_else_touches_is_never_called_untouched() {
    for (case, expected) in [
        ("ordinary", false),
        ("another spender", true),
        ("another spender, ended", true),
        ("maker unproven", true),
        ("maker ended", true),
        ("row held by an unsigned one", true),
    ] {
        let s = storage().await;
        let (user, _) = seed_user(&s).await;
        let (maker, maker_raw) = spending(&[(&COIN.repeat(32), 0)], 1);
        let (payment, raw) = spending(&[(&maker, 0)], 2);
        let (rival, rival_raw) = spending(&[(&"cd".repeat(32), 3), (&maker, 0)], 3);
        let maker_word = match case {
            "maker unproven" => "unproven",
            "maker ended" => "failed",
            _ => "completed",
        };
        let row = |txid, status, raw| Before { txid, status, raw };
        let rival_word = if case.ends_with("ended") {
            "failed"
        } else {
            "unproven"
        };
        let mut rows = vec![
            row(maker.as_str(), maker_word, Some(maker_raw.as_slice())),
            row(&payment, "unproven", Some(&raw)),
        ];
        match case {
            "another spender" | "another spender, ended" => {
                rows.push(row(&rival, rival_word, Some(&rival_raw)));
            }
            "row held by an unsigned one" => rows.push(row("unsigned", "unsigned", None)),
            _ => {}
        }
        let ids = write_as_before(&s, user, &rows).await;
        let holder = match case {
            "row held by an unsigned one" => ids[2],
            _ => ids[1],
        };
        sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, satoshis, \
                   provided_by, purpose, type, txid, spent_by, created_at, updated_at) \
                 VALUES (?, ?, 0, 1, 0, 100, 'storage', 'change', 'P2PKH', ?, ?, '2026-01-01', \
                   '2026-01-01')",
        )
        .bind(user)
        .bind(ids[0])
        .bind(&maker)
        .bind(holder)
        .execute(s.writer())
        .await
        .unwrap();
        index_again(&s).await;
        let tx = Transaction::from_binary(&raw).unwrap();
        let mut conn = s.pool().acquire().await.unwrap();
        let answer: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {TOUCHED}")))
            .bind(coins_of(&tx).unwrap())
            .bind(&payment)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(answer, expected, "{case}");
    }
}
