//! The opening of a store an earlier version left with two standing payments
//! of one coin and no record of them: received payments of the wallet, made as
//! rows, with what they spend in the index.

use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{Transaction, TransactionInput, TransactionOutput};
use sqlx::Connection;

use super::LOOKED_FOR;
use crate::storage::sqlx::recovery_records::record_inputs_on;
use crate::{StorageSqlx, WalletStorageWriter};

/// A coin of another's, `at` its number.
fn coin(at: u32) -> (String, u32) {
    ("77".repeat(32), at)
}

fn spending(coins: &[(String, u32)], worth: u64) -> Transaction {
    let input = |(txid, vout): &(String, u32)| {
        let mut input = TransactionInput::new(txid.parse().unwrap(), *vout);
        input.unlocking_script = Some(UnlockingScript::from_hex("").unwrap());
        input
    };
    let output = TransactionOutput::new(worth, LockingScript::from_hex("51").unwrap());
    Transaction::with_params(1, coins.iter().map(input).collect(), vec![output], 0)
}

struct Left {
    store: StorageSqlx,
    user_id: i64,
    path: String,
    _dir: tempfile::TempDir,
}

/// An empty store of one user, in a file.
async fn left() -> Left {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wallet.db").display().to_string();
    let store = StorageSqlx::open(&path).await.unwrap();
    store.migrate("shared", &"02".repeat(33)).await.unwrap();
    let (user, _) = store.find_or_insert_user("02of_the_wallet").await.unwrap();
    Left {
        store,
        user_id: user.user_id,
        path,
        _dir: dir,
    }
}

impl Left {
    /// A received payment of `coins` in a word `status`, as an earlier version
    /// leaves it: with no record. Its row and its txid.
    async fn paid(&self, coins: &[(String, u32)], worth: u64, status: &str) -> (i64, String) {
        let tx = spending(coins, worth);
        let mut write = self.store.write_tx().await.unwrap();
        let id: i64 = sqlx::query_scalar(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, \
             lock_time, description, txid, raw_tx) VALUES (?1, ?2, ?3, 0, 0, 1, 0, 'received', ?3, \
             ?4) RETURNING transaction_id",
        )
        .bind(self.user_id)
        .bind(status)
        .bind(tx.id())
        .bind(tx.to_binary())
        .fetch_one(&mut *write)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO outputs (user_id, transaction_id, vout, satoshis, locking_script, txid, \
             type, spendable, change, provided_by, purpose, output_description) \
             VALUES (?, ?, 0, ?, x'51', ?, 'P2PKH', 1, 1, 'storage', 'receive', 'a coin')",
        )
        .bind(self.user_id)
        .bind(id)
        .bind(i64::try_from(worth).unwrap())
        .bind(tx.id())
        .execute(&mut *write)
        .await
        .unwrap();
        record_inputs_on(&mut write, &tx.id(), &tx.to_binary())
            .await
            .unwrap();
        write.commit().await.unwrap();
        (id, tx.id())
    }

    async fn run(&self, sql: &'static str) {
        sqlx::query(sql).execute(self.store.writer()).await.unwrap();
    }

    async fn opened(&self) {
        self.store.make_available().await.unwrap();
    }

    /// The transactions on record as sharing a coin, and whether the index is
    /// marked as read through.
    async fn recorded(&self) -> (Vec<i64>, bool) {
        let ids = "SELECT DISTINCT json_extract(details, '$.transactionId') FROM monitor_events \
                   WHERE event = 'inputHeldByAnother' ORDER BY 1";
        let ids = sqlx::query_scalar(ids).fetch_all(self.store.pool());
        let mark = "SELECT EXISTS (SELECT 1 FROM monitor_state WHERE key = ?)";
        let mark = sqlx::query_scalar(mark).bind(LOOKED_FOR);
        let mark = mark.fetch_one(self.store.pool());
        (ids.await.unwrap(), mark.await.unwrap())
    }
}

const FORGET: &str = "DELETE FROM monitor_events WHERE event = 'inputHeldByAnother'";

/// A coin the store holds no row of, and one it does: each pair is found, one
/// that ended and one that shares nothing are not; and it is done once.
#[tokio::test]
async fn the_pairs_an_earlier_version_left_are_recorded_once_at_the_opening() {
    let left = left().await;
    assert_eq!(left.recorded().await, (vec![], false), "nothing to look at");
    let (first, txid) = left.paid(&[coin(1)], 1_000, "unproven").await;
    let (second, _) = left.paid(&[coin(1), coin(2)], 1_001, "unproven").await;
    left.paid(&[coin(2)], 1_002, "failed").await;
    left.paid(&[coin(3)], 1_003, "unproven").await;
    let ours = [(txid, 0)];
    let (third, _) = left.paid(&ours, 1_004, "unproven").await;
    let (fourth, _) = left.paid(&ours, 1_005, "sending").await;

    left.opened().await;
    let all = vec![first, second, third, fourth];
    assert_eq!(left.recorded().await, (all, true));
    let of_a_row = "SELECT COUNT(*) FROM monitor_events WHERE event = 'inputHeldByAnother' \
                    AND json_extract(details, '$.outputId') IS NOT NULL";
    let of_a_row: i64 = sqlx::query_scalar(of_a_row)
        .fetch_one(left.store.pool())
        .await
        .unwrap();
    assert_eq!(of_a_row, 2, "the coin the store holds a row of, by its row");

    left.run(FORGET).await;
    left.opened().await;
    assert_eq!(
        left.recorded().await,
        (vec![], true),
        "the mark alone is read"
    );
}

/// Two coinbases an earlier build indexed name no coin in common.
#[tokio::test]
async fn two_coinbases_in_the_index_are_no_pair() {
    let left = left().await;
    let (_, one) = left.paid(&[coin(1)], 1_000, "unproven").await;
    let (_, other) = left.paid(&[coin(2)], 1_001, "unproven").await;
    for txid in [one, other] {
        sqlx::query("INSERT INTO tx_inputs VALUES (?, 4294967295, ?, 0)")
            .bind(super::NO_TRANSACTION)
            .bind(txid)
            .execute(left.store.writer())
            .await
            .unwrap();
    }
    left.opened().await;
    assert_eq!(left.recorded().await, (vec![], true));
}

/// A coin whose place does not read is left, and so is one a payment of which
/// does not read; the others are recorded, the store opens, and it looks again
/// at the next opening.
#[tokio::test]
async fn a_row_that_does_not_read_stops_neither_the_opening_nor_the_other_pairs() {
    for damaged in [
        "UPDATE tx_inputs SET source_vout = 'none' WHERE source_vout = 5",
        "UPDATE transactions SET status = x'ff' WHERE satoshis = 0 AND txid IN \
         (SELECT txid FROM tx_inputs WHERE source_vout = 5)",
    ] {
        let left = left().await;
        for worth in [1_000, 1_001] {
            left.paid(&[coin(5)], worth, "unproven").await;
        }
        let (one, _) = left.paid(&[coin(6)], 1_002, "unproven").await;
        let (other, _) = left.paid(&[coin(6)], 1_003, "unproven").await;
        left.run(damaged).await;
        // The other readers of an opening have their own words for it.
        left.store.record_shared_coins().await;
        assert_eq!(
            left.recorded().await,
            (vec![one, other], false),
            "{damaged}"
        );
        left.run(FORGET).await;
        left.store.record_shared_coins().await;
        assert_eq!(left.recorded().await.0, [one, other], "{damaged}");
    }
}

/// Another process holds the write lock: the store opens, nothing is written,
/// and the next opening does it.
#[tokio::test]
async fn an_opening_beside_another_writer_leaves_it_to_the_next() {
    let left = left().await;
    let (one, _) = left.paid(&[coin(1)], 1_000, "unproven").await;
    let (other, _) = left.paid(&[coin(1)], 1_001, "unproven").await;
    let url = format!("sqlite:{}", left.path);
    let mut writer = sqlx::SqliteConnection::connect(&url).await.unwrap();
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut writer)
        .await
        .unwrap();
    left.opened().await;
    assert_eq!(left.recorded().await, (vec![], false));
    sqlx::query("ROLLBACK").execute(&mut writer).await.unwrap();
    left.opened().await;
    assert_eq!(left.recorded().await, (vec![one, other], true));
}

/// A payment an earlier version stores after the index was read through, which
/// it does not index: the next opening finds its bytes and looks again.
#[tokio::test]
async fn what_an_earlier_version_stores_later_is_looked_at() {
    let left = left().await;
    let (one, _) = left.paid(&[coin(1)], 1_000, "unproven").await;
    left.opened().await;
    assert_eq!(left.recorded().await, (vec![], true));
    let (other, _) = left.paid(&[coin(1)], 1_001, "unproven").await;
    left.run("DELETE FROM tx_inputs WHERE txid = (SELECT txid FROM transactions ORDER BY transaction_id DESC LIMIT 1)")
        .await;
    left.opened().await;
    assert_eq!(left.recorded().await, (vec![one, other], true));
}
