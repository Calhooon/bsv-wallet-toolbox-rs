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
        let mark = "SELECT EXISTS (SELECT 1 FROM monitor_events WHERE event = ?)";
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

/// The index read in again by a call looks for the pairs in that call, with no
/// opening after it.
#[tokio::test]
async fn the_index_read_in_again_finds_the_pairs_itself() {
    let left = left().await;
    let (one, _) = left.paid(&[coin(1)], 1_000, "unproven").await;
    let (other, _) = left.paid(&[coin(1)], 1_001, "failed").await;
    left.opened().await;
    assert_eq!(left.recorded().await, (vec![], true));
    left.run("UPDATE transactions SET status = 'unproven'")
        .await;
    left.store.index_inputs_again().await.unwrap();
    assert_eq!(left.recorded().await, (vec![one, other], true));
}

/// An earlier version's `destroy` empties `monitor_events` and leaves
/// `monitor_state` and the index: the mark goes with the records it speaks of,
/// and the next opening looks again.
#[tokio::test]
async fn the_mark_goes_with_the_records_it_speaks_of() {
    let left = left().await;
    let (one, _) = left.paid(&[coin(1)], 1_000, "unproven").await;
    let (other, _) = left.paid(&[coin(1)], 1_001, "unproven").await;
    left.opened().await;
    left.run("DELETE FROM monitor_events").await;
    left.opened().await;
    assert_eq!(left.recorded().await, (vec![one, other], true));
}

/// An action an earlier version started and did not sign holds its coin by the
/// coin's row alone; a received payment spends that coin by its bytes.
#[tokio::test]
async fn an_action_not_signed_beside_a_received_payment_is_a_pair() {
    let left = left().await;
    let (_, txid) = left.paid(&[coin(1)], 1_000, "unproven").await;
    let (paid, _) = left.paid(&[(txid, 0)], 1_001, "unproven").await;
    left.run(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, \
         lock_time, description) SELECT user_id, 'unsigned', 'ours', 1, 0, 1, 0, 'started' FROM users",
    )
    .await;
    left.run(
        "UPDATE outputs SET spendable = 0, spent_by = (SELECT transaction_id FROM transactions \
         WHERE reference = 'ours') WHERE satoshis = 1000",
    )
    .await;
    left.opened().await;
    assert_eq!(left.recorded().await, (vec![paid, paid + 1], true));
}

/// Beside a locked store an opening waits once where there is a pair to
/// record, and not at all where there is none or the mark is there.
#[tokio::test]
async fn beside_a_locked_store_the_look_waits_only_for_a_pair() {
    for (pair, marked) in [(false, false), (true, false), (true, true)] {
        let left = left().await;
        left.paid(&[coin(1)], 1_000, "unproven").await;
        if pair {
            left.paid(&[coin(1)], 1_001, "unproven").await;
        }
        if marked {
            left.store.record_shared_coins().await;
        }
        let url = format!("sqlite:{}", left.path);
        let mut writer = sqlx::SqliteConnection::connect(&url).await.unwrap();
        let begin = sqlx::query("BEGIN IMMEDIATE").execute(&mut writer);
        begin.await.unwrap();
        let from = std::time::Instant::now();
        left.store.record_shared_coins().await;
        let waited = from.elapsed().as_millis();
        println!("a pair {pair}, the mark {marked}: {waited} ms");
        let waits = pair && !marked;
        assert_eq!(waited >= 200, waits, "{waited} ms");
        assert!(waited < 450, "once: {waited} ms");
        assert_eq!(left.recorded().await.1, marked);
        writer.close().await.unwrap();
    }
}

/// The transactions withheld.
async fn withheld(left: &Left) -> Vec<i64> {
    let mut conn = left.store.pool().acquire().await.unwrap();
    let makers =
        crate::storage::sqlx::contested_change::withheld_makers_on(&mut conn, left.user_id);
    let makers = makers.await.unwrap().map(|(makers, _)| makers);
    makers.unwrap_or_default().into_keys().collect()
}

/// No bytes that can be mined spend a coin beside a coin of what spends it: the
/// child waits, and the parent, though it came later, is offered.
#[tokio::test]
async fn a_child_that_spends_the_coin_its_parent_spends_waits_alone() {
    let left = left().await;
    let parent = spending(&[coin(1)], 1_000).id();
    let ours = [coin(1), (parent, 0)];
    let (child, _) = left.paid(&ours, 1_001, "unproven").await;
    left.paid(&[coin(1)], 1_000, "unproven").await;
    left.opened().await;
    assert_eq!(withheld(&left).await, [child]);
}

/// A coin recorded by its place, before the store held its row, and by its row
/// since is one coin.
#[tokio::test]
async fn a_coin_recorded_by_its_place_and_by_its_row_is_one() {
    let left = left().await;
    let (_, txid) = left.paid(&[coin(1)], 1_000, "unproven").await;
    left.paid(&[(txid.clone(), 0)], 1_001, "unproven").await;
    let (later, _) = left.paid(&[(txid, 0)], 1_002, "unproven").await;
    left.opened().await;
    assert_eq!(withheld(&left).await, [later]);
    left.run(
        "UPDATE monitor_events SET details = (SELECT json_object('transactionId', \
           json_extract(details, '$.transactionId'), 'coin', json_array(txid, 0)) \
           FROM outputs WHERE satoshis = 1000) \
         WHERE event_id = (SELECT MIN(event_id) FROM monitor_events \
           WHERE event = 'inputHeldByAnother')",
    )
    .await;
    let mut conn = left.store.pool().acquire().await.unwrap();
    let judged =
        crate::storage::sqlx::contested_change::coins_recorded(&mut conn, left.user_id).await;
    assert_eq!(judged, 1);
    drop(conn);
    assert_eq!(withheld(&left).await, [later]);
}

/// The time of a first word is kept whatever the case of the letters of the
/// txid a row was written with.
#[tokio::test]
async fn a_first_word_is_kept_of_a_txid_in_capitals() {
    let left = left().await;
    let (_, txid) = left.paid(&[coin(1)], 1_000, "unproven").await;
    left.paid(&[coin(1)], 1_001, "unproven").await;
    left.opened().await;
    left.run("UPDATE transactions SET txid = upper(txid)").await;
    for word in ["seen", "unknown"] {
        let heard = left.store.record_broadcast_seen(&txid, "a node", word);
        heard.await.unwrap();
    }
    let kept = "SELECT key FROM monitor_state WHERE key LIKE 'first_node_word:%'";
    let kept: Vec<String> = sqlx::query_scalar(kept)
        .fetch_all(left.store.pool())
        .await
        .unwrap();
    assert_eq!(kept, [format!("first_node_word:{txid}")]);
}
