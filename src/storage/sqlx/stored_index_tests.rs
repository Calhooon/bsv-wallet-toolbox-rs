//! An index of an output, or a height, that its column holds and no output and
//! no block has: nothing is asked and nothing is written about another in its
//! place, the row is named, and a pass over many rows goes on to the others.

use std::sync::Arc;

use super::ended_line::Ended;
use super::reorg_tests::{insert_proven, open_gate, storage};
use super::{monitor_state, stored_spenders, StorageSqlx};
use crate::services::mock::MockWalletServices;
use crate::storage::{MonitorStorage, WalletStorageProvider, WalletStorageWriter};

#[path = "../../../tests/common/warnings.rs"]
pub(super) mod warnings;
use warnings::Warnings;

/// What a column of an index or a height may hold that is none.
const NONE: [&str; 5] = ["-1", "-9223372036854775808", "4294967296", "0.5", "'x'"];

pub(super) async fn write(s: &StorageSqlx, sql: &str) {
    sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
        .execute(s.writer())
        .await
        .unwrap();
}

/// Which of the two coins are free.
pub(super) async fn free(s: &StorageSqlx) -> Vec<i64> {
    sqlx::query_scalar(
        "SELECT output_id FROM outputs WHERE spendable = 1 AND spent_by IS NULL ORDER BY 1",
    )
    .fetch_all(s.pool())
    .await
    .unwrap()
}

/// Two closed coins of one transaction, output 1 at the index `held` and output
/// 2 at index 7, spent by transaction 2 where `spent`, which reads `failed`.
pub(super) async fn two_coins(held: &str, spent: bool) -> StorageSqlx {
    let s = storage().await;
    let (user, _) = s.find_or_insert_user(&"02".repeat(33)).await.unwrap();
    let user = user.user_id;
    let by = if spent { "2" } else { "NULL" };
    for sql in [
        format!("INSERT INTO transactions (transaction_id, user_id, status, reference, is_outgoing, description, txid) \
                 VALUES (1, {user}, 'completed', 'made', 0, 'coins', '{0}'), (2, {user}, 'failed', 'spent', 1, 'spent', '{1}')",
                "a1".repeat(32), "b2".repeat(32)),
        format!("INSERT INTO outputs (output_id, user_id, transaction_id, vout, satoshis, txid, type, spendable, change, \
                 provided_by, purpose, locking_script, spent_by) \
                 SELECT value ->> 0, {user}, 1, value ->> 1, 100, '{}', 'P2PKH', 0, 1, 'storage', 'change', X'51', {by} \
                 FROM json_each('[[1, 6], [2, 7]]')", "a1".repeat(32)),
        format!("UPDATE outputs SET vout = {held} WHERE output_id = 1"),
    ] {
        write(&s, &sql).await;
    }
    s
}

/// Every coin asked about is unspent, by the services' word.
pub(super) fn unspent(s: &StorageSqlx) -> Arc<MockWalletServices> {
    let services = Arc::new(
        MockWalletServices::builder()
            .is_utxo_response(crate::services::mock::MockResponse::Success(true))
            .build(),
    );
    WalletStorageProvider::set_services(s, services.clone());
    services
}

#[tokio::test]
async fn a_locked_coin_of_no_index_is_asked_of_nobody_and_holds_up_no_other() {
    for held in NONE {
        let s = two_coins(held, true).await;
        let services = unspent(&s);
        let said = s.recheck_locked_inputs(services.as_ref(), 1, true).await;
        said.unwrap_or_else(|e| panic!("{held}: {e}"));
        // One a pass: the row that cannot be asked about does not keep its place.
        let said = s.recheck_locked_inputs(services.as_ref(), 1, true).await;
        said.unwrap_or_else(|e| panic!("{held}: {e}"));
        assert_eq!(free(&s).await, [2], "{held}");
    }
}

#[tokio::test]
async fn an_ended_payment_gives_back_no_coin_of_no_index() {
    for held in NONE {
        let s = two_coins(held, true).await;
        let services = unspent(&s);
        let mut ended = Ended::default();
        ended.with_it.push((2, Some("b2".repeat(32))));
        let settled = s.settle_ended(Some(services.as_ref()), &ended).await;
        assert_eq!((settled.restored, free(&s).await), (1, vec![2]), "{held}");
    }
}

#[tokio::test]
async fn a_withheld_coin_of_no_index_is_not_opened_and_holds_up_no_other() {
    for held in NONE {
        let s = two_coins(held, false).await;
        let mut conn = s.writer().acquire().await.unwrap();
        let now = chrono::Utc::now();
        stored_spenders::record_withheld_of(&mut conn, &"a1".repeat(32), now)
            .await
            .unwrap();
        drop(conn);
        unspent(&s);
        s.un_fail().await.unwrap_or_else(|e| panic!("{held}: {e}"));
        assert_eq!(free(&s).await, [2], "{held}");
    }
}

/// The two heights the monitor keeps, read as an error that names the row.
#[tokio::test]
async fn a_stored_height_that_is_none_is_named() {
    for held in NONE {
        let s = storage().await;
        open_gate(&s, 100).await;
        let mut conn = s.writer().acquire().await.unwrap();
        monitor_state::write_proof_attempt_height_on(&mut conn, 100)
            .await
            .unwrap();
        drop(conn);
        write(&s, &format!("UPDATE monitor_state SET value = {held}")).await;
        let mut conn = s.pool().acquire().await.unwrap();
        for (read, key) in [
            (
                monitor_state::read_proof_gate_on(&mut conn).await,
                monitor_state::MONITOR_STATE_KEY_PROOF_GATE,
            ),
            (
                monitor_state::read_proof_attempt_height_on(&mut conn).await,
                monitor_state::MONITOR_STATE_KEY_PROOF_ATTEMPT_HEIGHT,
            ),
        ] {
            let said = read.map_err(|e| e.to_string()).expect_err(held);
            assert!(
                said.contains(&format!("monitor_state {key}")),
                "{held}: {said}"
            );
        }
    }
}

/// A proof row whose height is no block's: named in one warning where its block
/// is asked for, which answers the others, in no range of heights, and never a
/// proof at another height.
#[tokio::test]
async fn a_proof_of_no_height_is_named_and_holds_up_no_other_of_its_block() {
    let (heard, _guard) = Warnings::heard();
    for held in NONE {
        let s = storage().await;
        let block = "d4".repeat(32);
        for (txid, height) in [("c3", 50), ("c5", 51), ("c7", 51)] {
            insert_proven(&s, &txid.repeat(32), height, &block, &[1], &[1]).await;
        }
        let change = format!("UPDATE proven_txs SET height = {held} WHERE proven_tx_id = 1");
        write(&s, &change).await;
        let of = s.find_proven_txs_by_block_hash(&block).await;
        let of = of.unwrap_or_else(|e| panic!("{held}: {e}"));
        let of: Vec<_> = of.into_iter().map(|p| p.txid).collect();
        assert_eq!(of, ["c5".repeat(32), "c7".repeat(32)], "{held}");
        let said = heard.with("the row of ");
        assert_eq!(said.len(), 1, "{held}: {said:?}");
        assert!(
            said[0].contains("the row of provenTx 1 cannot be read"),
            "{held}: {said:?}"
        );
        let within = s.find_proven_txs_in_heights(0, u32::MAX).await.unwrap();
        let within: Vec<_> = within.iter().map(|p| p.height).collect();
        assert_eq!(within, [51, 51], "{held}");
    }
}
