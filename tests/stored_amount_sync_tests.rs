//! A store that holds a row whose amount is not one is still copied whole but
//! for that row: every call that copies a store completes, the receiving store
//! holds everything else, and the copy says once what it left out.
#![cfg(feature = "sqlite")]

mod sync_support;
#[path = "common/warnings.rs"]
mod warnings;

use std::sync::Arc;

use bsv_wallet_toolbox_rs::managers::WalletStorageManager;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::StorageSqlx;
use sync_support::*;
use warnings::Warnings;

const SUPPLY: i64 = 2_100_000_000_000_000;
const NEW: &str = "3333333333333333333333333333333333333333333333333333333333333333";
const CALLS: [&str; 4] = [
    "update_backups",
    "sync_to_writer",
    "sync_from_reader",
    "set_active",
];

/// A store of `coins` actions, each with one output, one label, one tag on the
/// output, a commission and a request.
async fn holding(coins: i64) -> Arc<StorageSqlx> {
    let s = store(SRC).await;
    let (user, _) = s.find_or_insert_user(ALICE).await.unwrap();
    let user = user.user_id;
    s.find_or_create_default_basket(user).await.unwrap();
    exec(
        &s,
        "UPDATE users SET active_storage = (SELECT storage_identity_key FROM settings)",
    )
    .await;
    let each = format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {coins})"
    );
    let day = "'2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00'";
    for rows in [
        format!("INSERT INTO output_tags (user_id, tag, created_at, updated_at) VALUES ({user}, 'kept', {day})"),
        format!("INSERT INTO tx_labels (user_id, label, created_at, updated_at) VALUES ({user}, 'kept', {day})"),
        format!("{each} INSERT INTO transactions (transaction_id, user_id, status, reference, is_outgoing, satoshis, version, lock_time, description, txid, created_at, updated_at) \
                 SELECT i, {user}, 'unproven', 'r' || i, 0, 100000, 1, 0, 'a coin', printf('%064x', i), {day} FROM n"),
        format!("{each} INSERT INTO outputs (output_id, user_id, transaction_id, basket_id, vout, satoshis, locking_script, script_length, script_offset, txid, type, spendable, change, provided_by, purpose, created_at, updated_at) \
                 SELECT i, {user}, i, 1, 0, 100000, X'51', 1, 0, printf('%064x', i), 'P2PKH', 1, 1, 'storage', 'change', {day} FROM n"),
        format!("{each} INSERT INTO output_tags_map (output_tag_id, output_id, created_at, updated_at) SELECT 1, i, {day} FROM n"),
        format!("{each} INSERT INTO tx_labels_map (tx_label_id, transaction_id, created_at, updated_at) SELECT 1, i, {day} FROM n"),
        format!("{each} INSERT INTO commissions (user_id, transaction_id, satoshis, key_offset, locking_script, created_at, updated_at) SELECT {user}, i, 500, 'k', X'51', {day} FROM n"),
        format!("{each} INSERT INTO proven_tx_reqs (txid, status, raw_tx, created_at, updated_at) SELECT printf('%064x', i), 'unmined', X'01', {day} FROM n"),
    ] {
        exec(&s, &rows).await;
    }
    s
}

/// A store of the same user that holds nothing.
async fn empty(key: &str) -> Arc<StorageSqlx> {
    let s = store(key).await;
    s.find_or_insert_user(ALICE).await.unwrap();
    let row = format!("UPDATE users SET active_storage = '{SRC}'");
    exec(&s, &row).await;
    s
}

/// Copies `held` by `call`: what it said, and the store that received.
async fn copied(held: &Arc<StorageSqlx>, call: &str) -> (String, Arc<StorageSqlx>) {
    let to = empty(DST).await;
    let (from, into) = (
        held.clone() as Arc<dyn MonitorStorage>,
        to.clone() as Arc<dyn MonitorStorage>,
    );
    let said = match call {
        "update_backups" | "set_active" => {
            let m = WalletStorageManager::new(ALICE.to_string(), Some(from), Some(vec![into]));
            m.make_available().await.unwrap();
            if call == "set_active" {
                refusal(&m.set_active(DST).await)
            } else {
                refusal(&m.update_backups().await)
            }
        }
        "sync_to_writer" => {
            let m = WalletStorageManager::new(ALICE.to_string(), Some(from), None);
            m.make_available().await.unwrap();
            refusal(&m.sync_to_writer(ALICE, into).await)
        }
        _ => {
            exec(&to, &format!("UPDATE users SET active_storage = '{DST}'")).await;
            let m = WalletStorageManager::new(ALICE.to_string(), Some(into), None);
            m.make_available().await.unwrap();
            refusal(&m.sync_from_reader(ALICE, from).await)
        }
    };
    (said, to)
}

/// The rows of each table a wallet's coins are in.
async fn held_rows(s: &StorageSqlx) -> Vec<i64> {
    let mut rows = Vec::new();
    for table in [
        "transactions",
        "outputs",
        "output_tags_map",
        "tx_labels_map",
        "commissions",
        "proven_tx_reqs",
    ] {
        rows.push(count(s, &format!("SELECT COUNT(*) FROM {table}")).await);
    }
    rows
}

#[tokio::test]
async fn a_store_with_an_output_that_holds_no_amount_is_copied_without_it() {
    for (coins, amounts) in [
        (31, vec![-1, i64::MIN, SUPPLY + 1, i64::MAX]),
        (1_501, vec![-1]),
    ] {
        for held in amounts {
            for call in CALLS {
                let s = holding(coins).await;
                // The last row sent, so whole chunks go ahead of it.
                let change = format!(
                    "UPDATE outputs SET satoshis = {held}, updated_at = '2026-02-01T00:00:00+00:00' \
                     WHERE output_id = {coins}"
                );
                exec(&s, &change).await;
                let (said, to) = copied(&s, call).await;
                let rows = held_rows(&to).await;
                println!("{coins} coins, {held}, {call}: {said} {rows:?}");
                assert_eq!(said, "ok", "{coins} {held} {call}");
                let less = coins - 1;
                assert_eq!(rows, [coins, less, less, coins, coins, coins], "{call}");
                let whole = "SELECT COALESCE(SUM(satoshis), 0) FROM outputs";
                assert_eq!(count(&to, whole).await, less * 100_000);
                // The row stands where it was, as it was.
                let kept = format!("SELECT satoshis FROM outputs WHERE output_id = {coins}");
                assert_eq!(count(&s, &kept).await, held);
            }
        }
    }
}

/// Each other row whose figure is not one: a commission is left out as an
/// output is, and so is a proof; an action is sent with its figure read as 0
/// and a basket with a new basket's, for the coins they hold are.
#[tokio::test]
async fn a_store_with_any_figure_that_is_not_one_is_copied() {
    let all = [31, 31, 31, 31, 31, 31];
    for (change, rows, figure) in [
        (
            "outputs SET vout = -1 WHERE output_id = 2",
            [31, 30, 30, 31, 31, 31],
            "SUM(vout) FROM outputs",
        ),
        (
            "commissions SET satoshis = -1 WHERE commission_id = 2",
            [31, 31, 31, 31, 30, 31],
            "COUNT(*) FROM commissions WHERE satoshis <> 500",
        ),
        (
            "commissions SET satoshis = 2100000000000001 WHERE commission_id = 2",
            [31, 31, 31, 31, 30, 31],
            "COUNT(*) FROM commissions WHERE satoshis <> 500",
        ),
        (
            "transactions SET satoshis = 2100000000000001 WHERE transaction_id = 2",
            all,
            "SUM(satoshis) - 3000000 FROM transactions",
        ),
        (
            "transactions SET satoshis = -9223372036854775808 WHERE transaction_id = 2",
            all,
            "SUM(satoshis) - 3000000 FROM transactions",
        ),
        (
            "transactions SET satoshis = 0.5 WHERE transaction_id = 2",
            all,
            "SUM(satoshis) - 3000000 FROM transactions",
        ),
        (
            "transactions SET lock_time = -1 WHERE transaction_id = 2",
            all,
            "SUM(lock_time) FROM transactions",
        ),
        (
            "transactions SET lock_time = 4294967296 WHERE transaction_id = 2",
            all,
            "SUM(lock_time) FROM transactions",
        ),
        (
            "transactions SET version = 4294967296 WHERE transaction_id = 2",
            all,
            "SUM(version) - 31 FROM transactions",
        ),
        (
            "outputs SET satoshis = 0.5 WHERE output_id = 2",
            [31, 30, 30, 31, 31, 31],
            "SUM(satoshis) - 3000000 FROM outputs",
        ),
        (
            "outputs SET vout = 2147483648 WHERE output_id = 2",
            [31, 30, 30, 31, 31, 31],
            "SUM(vout) FROM outputs",
        ),
        (
            "commissions SET satoshis = 0.5 WHERE commission_id = 2",
            [31, 31, 31, 31, 30, 31],
            "COUNT(*) FROM commissions WHERE satoshis <> 500",
        ),
        (
            "output_baskets SET number_of_desired_utxos = -1",
            all,
            "number_of_desired_utxos - 6 FROM output_baskets",
        ),
        (
            "output_baskets SET number_of_desired_utxos = 2147483648",
            all,
            "number_of_desired_utxos - 6 FROM output_baskets",
        ),
        (
            "output_baskets SET number_of_desired_utxos = 0.5",
            all,
            "number_of_desired_utxos - 6 FROM output_baskets",
        ),
        (
            "output_baskets SET minimum_desired_utxo_value = -5",
            all,
            "minimum_desired_utxo_value - 10000 FROM output_baskets",
        ),
        (
            "output_baskets SET minimum_desired_utxo_value = 2100000000000001",
            all,
            "minimum_desired_utxo_value - 10000 FROM output_baskets",
        ),
        (
            "output_baskets SET minimum_desired_utxo_value = 'x'",
            all,
            "minimum_desired_utxo_value - 10000 FROM output_baskets",
        ),
        (
            "output_baskets SET number_of_desired_utxos = 0, minimum_desired_utxo_value = 0",
            all,
            "number_of_desired_utxos + minimum_desired_utxo_value FROM output_baskets",
        ),
        (
            "proven_tx_reqs SET attempts = 0.5 WHERE proven_tx_req_id = 2",
            all,
            "SUM(attempts) FROM proven_tx_reqs",
        ),
        (
            "proven_tx_reqs SET attempts = -1 WHERE proven_tx_req_id = 2",
            all,
            "SUM(attempts) FROM proven_tx_reqs",
        ),
        (
            "proven_tx_reqs SET attempts = 2147483648 WHERE proven_tx_req_id = 2",
            all,
            "SUM(attempts) - 2147483647 FROM proven_tx_reqs",
        ),
    ] {
        for call in CALLS {
            let s = holding(31).await;
            let change = format!("UPDATE {change}");
            exec(&s, &change).await;
            // Its own basket is newer than the chunk's: the chunk's is written.
            exec(
                &s,
                "UPDATE output_baskets SET updated_at = '2030-01-01T00:00:00+00:00'",
            )
            .await;
            let (said, to) = copied(&s, call).await;
            assert_eq!(said, "ok", "{change} {call}");
            assert_eq!(held_rows(&to).await, rows, "{change} {call}");
            assert_eq!(
                count(&to, &format!("SELECT {figure}")).await,
                0,
                "{change} {call}"
            );
        }
    }
}

/// A proof whose height or place in its block is none is not sent: its
/// transaction goes without it, and the receiving store asks for its own.
#[tokio::test]
async fn a_proof_of_no_height_is_left_out_of_a_copy() {
    for figure in [
        "height = -1",
        "height = 4294967296",
        "height = 0.5",
        "idx = -1",
    ] {
        for call in CALLS {
            let s = holding(31).await;
            for (at, tag) in [(1, 'p'), (2, 'q')] {
                let proven = proof(at, tag);
                hold(&s, &proven).await;
                for table in ["transactions", "outputs", "proven_tx_reqs"] {
                    let id = ["transaction_id", "proven_tx_req_id"]
                        [usize::from(table == "proven_tx_reqs")];
                    let txid = &proven.txid;
                    exec(
                        &s,
                        &format!("UPDATE {table} SET txid = '{txid}' WHERE {id} = {at}"),
                    )
                    .await;
                }
                exec(&s, &format!("UPDATE transactions SET status = 'completed', proven_tx_id = {at} WHERE transaction_id = {at}")).await;
                exec(&s, &format!("UPDATE proven_tx_reqs SET status = 'completed', proven_tx_id = {at} WHERE proven_tx_req_id = {at}")).await;
            }
            exec(
                &s,
                &format!("UPDATE proven_txs SET {figure} WHERE proven_tx_id = 1"),
            )
            .await;
            let (said, to) = copied(&s, call).await;
            assert_eq!(said, "ok", "{figure} {call}");
            assert_eq!(
                held_rows(&to).await,
                [31, 31, 31, 31, 31, 31],
                "{figure} {call}"
            );
            let sent = "SELECT COUNT(*) * 100 + SUM(txid = (SELECT txid FROM transactions WHERE reference = 'r2')) FROM proven_txs";
            assert_eq!(count(&to, sent).await, 101, "{figure} {call}");
            let none =
                "SELECT COUNT(*) FROM transactions WHERE reference = 'r1' AND proven_tx_id IS NULL";
            assert_eq!(count(&to, none).await, 1, "{figure} {call}");
            to.adopt_unproven_transactions().await.unwrap();
            let asks = "SELECT COUNT(*) FROM transactions t JOIN proven_tx_reqs r USING (txid) WHERE t.reference = 'r1' AND r.status = 'unmined'";
            assert_eq!(count(&to, asks).await, 1, "{figure} {call}");
        }
    }
}

/// One warning a copy, however many chunks it takes, with how many rows of
/// which table; none where every row holds its figure.
#[tokio::test]
async fn a_copy_says_once_what_it_leaves_out() {
    let (warnings, _guard) = Warnings::heard();
    const WORDS: &str = "is left out of a sync";
    for (change, coins, words) in [
        ("", 31, None),
        (
            "UPDATE outputs SET satoshis = -1 WHERE output_id = 2",
            31,
            Some("rows=outputs 1, output_tags_map 1 "),
        ),
        (
            "UPDATE outputs SET satoshis = -1 WHERE output_id > 1498",
            1_501,
            Some("rows=outputs 3, output_tags_map 3 "),
        ),
        (
            "UPDATE outputs SET satoshis = -1",
            1,
            Some("rows=outputs 1, output_tags_map 1 "),
        ),
    ] {
        for call in &CALLS[..3] {
            let s = holding(coins).await;
            if !change.is_empty() {
                exec(&s, change).await;
            }
            warnings.with("");
            assert_eq!(copied(&s, call).await.0, "ok");
            let said = warnings.with(WORDS);
            println!("{call}: {said:?}");
            assert_eq!(said.len(), usize::from(words.is_some()), "{change} {call}");
            if let Some(words) = words {
                assert!(said[0].contains(words), "{call}: {said:?}");
            }
        }
    }
    // The figures sent as another are said in the same warning.
    let s = holding(31).await;
    exec(&s, "UPDATE outputs SET satoshis = -1 WHERE output_id = 2").await;
    exec(
        &s,
        "UPDATE commissions SET satoshis = -1 WHERE commission_id < 3",
    )
    .await;
    exec(
        &s,
        "UPDATE transactions SET satoshis = -2100000000000001 WHERE transaction_id = 3",
    )
    .await;
    exec(
        &s,
        "UPDATE output_baskets SET minimum_desired_utxo_value = -1",
    )
    .await;
    warnings.with("");
    assert_eq!(copied(&s, "sync_to_writer").await.0, "ok");
    let said = warnings.with(WORDS);
    assert_eq!(said.len(), 1, "{said:?}");
    for words in [
        "rows=outputs 1, output_tags_map 1, commissions 2 ",
        "figures=transactions 1, output_baskets 1 ",
    ] {
        assert!(said[0].contains(words), "{said:?}");
    }
}

/// A sync that asks for what changed since a day leaves out, and names, the
/// rows of that part alone; the offsets a peer counts from what it was sent
/// meet every other row once.
#[tokio::test]
async fn a_copy_in_small_chunks_meets_every_other_row_once() {
    let s = holding(40).await;
    exec(
        &s,
        "UPDATE outputs SET satoshis = -1 WHERE output_id % 7 = 0",
    )
    .await;
    exec(&s, "UPDATE outputs SET updated_at = '2026-01-' || printf('%02d', 1 + output_id % 28) || 'T00:00:00+00:00'").await;
    let to = store(NEW).await;
    to.find_or_insert_user(ALICE).await.unwrap();
    let mut args = args_for(ALICE);
    (args.to_storage_identity_key, args.max_items) = (NEW.to_string(), 7);
    let mut sent = Vec::new();
    loop {
        let chunk = s.get_sync_chunk(args.clone()).await.unwrap();
        sent.extend(chunk.outputs.iter().flatten().map(|o| o.output_id));
        let next: Vec<_> = args
            .offsets
            .iter()
            .map(|o| rows_of(&chunk, &o.name))
            .collect();
        let said = to.process_sync_chunk(args.clone(), chunk).await.unwrap();
        if said.done {
            break;
        }
        for (offset, rows) in args.offsets.iter_mut().zip(next) {
            offset.offset += rows;
        }
    }
    sent.sort_unstable();
    let whole: Vec<i64> = (1..=40).filter(|id| id % 7 != 0).collect();
    assert_eq!(sent, whole);
    assert_eq!(held_rows(&to).await, [40, 35, 35, 40, 40, 40]);
}
