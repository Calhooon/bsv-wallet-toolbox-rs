//! A pass over many rows leaves the one it cannot read, whatever column cannot
//! be read, names it in one warning, and does the others.

use std::sync::Arc;
use std::time::Duration;

use super::ended_line::Ended;
use super::held_receipt_scope_tests::{r_raw, seed, write_word, z_spends_c, Writer};
use super::proof_attempt_backstop_tests::{attempts_of, nobody_holds, seed_broadcast, word_of};
use super::reorg_tests::{
    insert_proven, insert_req, mark_checked, single_leaf_bump, storage, txid_of, COINBASE_TXID,
};
use super::spends::tests::spending;
use super::stored_index_tests::warnings::Warnings;
use super::stored_index_tests::{free, two_coins, unspent, write};
use super::{monitor_state, stored_spenders, StorageSqlx};
use crate::services::mock::MockWalletServices;
use crate::storage::{
    AuthId, FindOutputBasketsArgs, FindProvenTxReqsArgs, MonitorStorage, WalletStorageProvider,
    WalletStorageReader, WalletStorageWriter,
};

/// Each column of a coin's row that a pass over closed coins reads, holding
/// what is none of its own.
const COINS: [&str; 5] = [
    "vout = -1",
    "vout = 0.5",
    "satoshis = 0.5",
    "locking_script = 7",
    "txid = X'01'",
];

/// The one warning heard names `row`.
fn named(heard: &Warnings, row: &str, of: &str) {
    let said = heard.with("cannot be read");
    assert_eq!(said.len(), 1, "{of}: {said:?}");
    assert!(
        said[0].contains(&format!("the row of {row} cannot be read")),
        "{of}: {said:?}"
    );
}

async fn count(s: &StorageSqlx, sql: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {sql}")))
        .fetch_one(s.pool())
        .await
        .unwrap()
}

#[tokio::test]
async fn an_ended_payment_gives_back_every_coin_but_the_one_that_cannot_be_read() {
    let (heard, _guard) = Warnings::heard();
    // The amount too, which a coin given back is counted by.
    for change in COINS
        .into_iter()
        .filter(|change| !change.starts_with("txid"))
    {
        let s = two_coins("6", true).await;
        let services = unspent(&s);
        write(
            &s,
            &format!("UPDATE outputs SET {change} WHERE output_id = 1"),
        )
        .await;
        let mut ended = Ended::default();
        ended.with_it.push((2, Some("b2".repeat(32))));
        let settled = s.settle_ended(Some(services.as_ref()), &ended).await;
        assert_eq!((settled.restored, settled.kept), (1, 1), "{change}");
        assert_eq!(free(&s).await, [2], "{change}");
        named(&heard, "output 1", change);
    }
}

#[tokio::test]
async fn a_recovery_opens_every_closed_output_but_the_one_that_cannot_be_read() {
    let (heard, _guard) = Warnings::heard();
    for change in COINS
        .into_iter()
        .filter(|change| !change.starts_with("satoshis"))
    {
        let s = two_coins("6", false).await;
        let mut conn = s.writer().acquire().await.unwrap();
        let now = chrono::Utc::now();
        stored_spenders::record_withheld_of(&mut conn, &"a1".repeat(32), now)
            .await
            .unwrap();
        drop(conn);
        unspent(&s);
        write(
            &s,
            &format!("UPDATE outputs SET {change} WHERE output_id = 1"),
        )
        .await;
        s.un_fail()
            .await
            .unwrap_or_else(|e| panic!("{change}: {e}"));
        assert_eq!(free(&s).await, [2], "{change}");
        named(&heard, "output 1", change);
        // Its record stays, for the pass after its row is put right.
        let kept = "monitor_events WHERE event = 'outputWithheld'";
        assert_eq!(count(&s, kept).await, 1, "{change}");
    }
}

/// Whether a closed output may be offered already, or whose it is, is not
/// known of a row that cannot say so: its record is kept, and the pass after
/// the row is put right opens the coin.
#[tokio::test]
async fn a_closed_output_whose_row_cannot_be_read_keeps_its_record_and_opens_once_mended() {
    let (heard, _guard) = Warnings::heard();
    for (unread, mended) in [
        ("spendable = 0.5", "spendable = 0"),
        ("spendable = 'x'", "spendable = 0"),
        ("spendable = X'01'", "spendable = 0"),
        ("spent_by = 'x'", "spent_by = NULL"),
        ("transaction_id = 0.5", "transaction_id = 1"),
    ] {
        for both in [false, true] {
            let s = two_coins("6", false).await;
            let mut conn = s.writer().acquire().await.unwrap();
            let now = chrono::Utc::now();
            stored_spenders::record_withheld_of(&mut conn, &"a1".repeat(32), now)
                .await
                .unwrap();
            drop(conn);
            unspent(&s);
            write(&s, "PRAGMA foreign_keys = OFF").await;
            let of = if both { "1, 2" } else { "1" };
            write(
                &s,
                &format!("UPDATE outputs SET {unread} WHERE output_id IN ({of})"),
            )
            .await;
            let (open, left) = if both { (vec![], 2) } else { (vec![2], 1) };
            s.un_fail().await.unwrap();
            assert_eq!(free(&s).await, open, "{unread}");
            let kept = "monitor_events WHERE event = 'outputWithheld'";
            assert_eq!(count(&s, kept).await, left, "{unread}: the records kept");
            let said = heard.with("cannot be read");
            assert_eq!(said.len(), 1, "{unread}: one warning a pass: {said:?}");
            for id in 1..=left {
                let row = format!("the row of output {id} cannot be read");
                assert!(said[0].contains(&row), "{unread}: {said:?}");
            }
            write(
                &s,
                &format!("UPDATE outputs SET {mended} WHERE output_id IN ({of})"),
            )
            .await;
            s.un_fail().await.unwrap();
            assert_eq!(free(&s).await, [1, 2], "{unread}: mended");
            assert_eq!(count(&s, kept).await, 0, "{unread}: mended");
        }
    }
}

/// Two received payments, each beaten by a transaction whose proof is stored,
/// beside a payment whose proof is owed: the one whose competitor's proof row
/// cannot be read stays as it is, the other ends, and the proof is asked for.
#[tokio::test]
async fn a_competitors_proof_that_cannot_be_read_holds_up_no_other() {
    let (heard, _guard) = Warnings::heard();
    for (unread, mended) in [
        ("idx = 0.5", "idx = 0"),
        ("idx = 'x'", "idx = 0"),
        ("merkle_path = 7", ""),
    ] {
        let s = storage().await;
        let owed = seed_broadcast(&s, "c1", 0).await.txid;
        nobody_holds(&s, &owed);
        s.set_chain_tracker(Arc::new(
            bsv_rs::transaction::MockChainTracker::always_valid(1000),
        ))
        .await;
        let mut lost = Vec::new();
        for coin in ["e1", "e2"] {
            let coin = coin.repeat(32);
            let (paid, raw) = spending(&[(&coin, 0)], 1);
            let (winner, theirs) = spending(&[(&coin, 0)], 2);
            let path = single_leaf_bump(50, &winner);
            insert_proven(&s, &winner, 50, &"d4".repeat(32), &theirs, &path).await;
            mark_checked(&s, &winner, 50).await;
            insert_req(&s, &paid, &raw, "unsent", 0, None, chrono::Utc::now()).await;
            let raw = hex::encode(raw);
            write(&s, &format!("INSERT INTO transactions (user_id, status, reference, is_outgoing, description, txid, raw_tx, satoshis) \
                                VALUES (1, 'sending', '{paid}', 0, 'received', '{paid}', X'{raw}', 0)")).await;
            write(&s, &format!("INSERT INTO action_relations (transaction_id, other_txid, kind, holds) \
                                SELECT transaction_id, '{winner}', 'beatenBy', 1 FROM transactions WHERE txid = '{paid}'")).await;
            lost.push(paid);
        }
        write(
            &s,
            &format!("UPDATE proven_txs SET {unread} WHERE proven_tx_id = 1"),
        )
        .await;
        s.ask_for_proof_next(&owed).await.unwrap();
        heard.with("");
        s.synchronize_transaction_statuses()
            .await
            .unwrap_or_else(|e| panic!("{unread}: {e}"));
        named(&heard, "provenTx 1", unread);
        assert_eq!(attempts_of(&s, &owed).await.1, 1, "{unread}: asked for");
        let ended =
            |txid: &str| format!("transactions WHERE status = 'failed' AND txid = '{txid}'");
        assert_eq!(count(&s, &ended(&lost[0])).await, 0, "{unread}");
        assert_eq!(count(&s, &ended(&lost[1])).await, 1, "{unread}");
        if !mended.is_empty() {
            write(
                &s,
                &format!("UPDATE proven_txs SET {mended} WHERE proven_tx_id = 1"),
            )
            .await;
            s.synchronize_transaction_statuses().await.unwrap();
            assert_eq!(count(&s, &ended(&lost[0])).await, 1, "{unread}: mended");
        }
    }
}

/// The proof pass writes a proof kept as JSON anew, with the height, hash and
/// root of the header its target names where its row holds no height.
#[tokio::test]
async fn a_proof_kept_as_json_beside_no_height_takes_its_targets() {
    for held in ["0.5", "'x'", "-1"] {
        let s = storage().await;
        let owed = seed_broadcast(&s, "c1", 0).await.txid;
        word_of(&s, &owed, "mined");
        let txid = "c3".repeat(32);
        let path = serde_json::json!({"index": 0, "txOrId": txid, "target": "d4".repeat(32), "nodes": ["e6".repeat(32)]});
        insert_proven(&s, &txid, 0, "", &[1], path.to_string().as_bytes()).await;
        write(&s, &format!("UPDATE proven_txs SET height = {held}")).await;
        s.synchronize_transaction_statuses().await.unwrap();
        let services = s.get_services().unwrap();
        let header = services.hash_to_header(&"d4".repeat(32)).await.unwrap();
        let anew = format!(
            "proven_txs WHERE proven_tx_id = 1 AND height = {} AND block_hash = '{}' \
             AND merkle_root = '{}' AND substr(hex(merkle_path), 1, 2) <> '7B'",
            header.height, header.hash, header.merkle_root
        );
        assert_eq!(count(&s, &anew).await, 1, "{held}");
    }
}

/// An abort beside a coin whose row holds no index: it completes, the coin
/// stays closed and is named, and once its index is put right it is offered
/// only after a pass has looked for another that spends it.
#[tokio::test]
async fn an_abort_keeps_a_coin_of_no_index_closed_until_its_spenders_are_looked_for() {
    let (heard, _guard) = Warnings::heard();
    for held in ["-1", "0.5", "'x'"] {
        for spent in [true, false] {
            let c = seed("sending").await;
            let (user, coin) = (c.x.user_id.unwrap(), 1);
            if spent {
                z_spends_c(&c.s, "unproven").await;
                // One row of the coin: the wallet's own.
                write(&c.s, "DELETE FROM outputs WHERE output_id = 4").await;
                write(
                    &c.s,
                    &format!(
                        "INSERT OR IGNORE INTO tx_inputs VALUES ('{COINBASE_TXID}', 0, '{}', 0)",
                        txid_of(&r_raw())
                    ),
                )
                .await;
            }
            // Another coin of the payment's, which its end gives back.
            write(&c.s, "INSERT INTO outputs (output_id, user_id, transaction_id, basket_id, vout, satoshis, txid, type, spendable, change, \
                         provided_by, purpose, locking_script, derivation_prefix, derivation_suffix, spent_by) \
                         SELECT 90, user_id, transaction_id, basket_id, 7, 100, txid, type, spendable, change, \
                         provided_by, purpose, locking_script, derivation_prefix, derivation_suffix, spent_by FROM outputs WHERE output_id = 1").await;
            write(
                &c.s,
                &format!("UPDATE outputs SET vout = {held} WHERE output_id = {coin}"),
            )
            .await;
            heard.with("");
            assert!(write_word(&c, Writer::Abort).await, "{held}");
            let state = |id: i64| format!("outputs WHERE output_id = {id} AND spendable = 1");
            assert_eq!(count(&c.s, &state(coin)).await, 0, "{held}: closed");
            assert_eq!(count(&c.s, &state(90)).await, 1, "{held}: given back");
            named(&heard, "output 1", held);

            write(
                &c.s,
                &format!("UPDATE outputs SET vout = 0 WHERE output_id = {coin}"),
            )
            .await;
            assert_eq!(count(&c.s, &state(coin)).await, 0, "{held}: mended");
            let basket: i64 =
                sqlx::query_scalar("SELECT basket_id FROM outputs WHERE output_id = 1")
                    .fetch_one(c.s.pool())
                    .await
                    .unwrap();
            let mut picked = Vec::new();
            while let Some(taken) =
                c.s.allocate_change_input(user, basket, 0, false, c.x_row)
                    .await
                    .unwrap()
            {
                picked.push(taken.output_id);
            }
            assert_eq!(picked, [90], "{held}: a pick");

            // The receiver's row of the aborted payment stands beside it.
            write(
                &c.s,
                &format!(
                    "UPDATE transactions SET status = 'failed' WHERE transaction_id = {}",
                    c.y_row
                ),
            )
            .await;
            unspent(&c.s);
            c.s.un_fail().await.unwrap();
            let open = count(&c.s, &state(coin)).await;
            assert_eq!(
                open,
                i64::from(!spent),
                "{held}: after the pass, spent {spent}"
            );
        }
    }
}

/// The passes over requests: the one that sends, the one that asks for proofs
/// and the listing, each over three requests of which the first cannot be read.
#[tokio::test]
async fn a_request_that_cannot_be_read_holds_up_no_other() {
    let (heard, _guard) = Warnings::heard();
    for change in [
        "notified = 0.5",
        "notified = 'x'",
        "history = X'01'",
        "created_at = 'x'",
    ] {
        for pass in ["send", "proof"] {
            let s = storage().await;
            let mut txids = Vec::new();
            for seed in ["c1", "c2", "c3"] {
                txids.push(seed_broadcast(&s, seed, 0).await.txid);
            }
            nobody_holds(&s, &txids[0]);
            if pass == "send" {
                // What they are built on is not held: a bundle was kept with each.
                let kept = hex::encode(bsv_rs::transaction::Beef::new().to_binary().unwrap());
                write(
                    &s,
                    &format!("UPDATE proven_tx_reqs SET input_beef = X'{kept}'"),
                )
                .await;
                write(
                    &s,
                    "UPDATE transactions SET status = 'sending' WHERE status = 'unproven'",
                )
                .await;
                write(&s, "UPDATE proven_tx_reqs SET status = 'unsent', created_at = '2020-01-01T00:00:00Z', updated_at = '2020-01-01T00:00:00Z'").await;
            }
            write(
                &s,
                &format!("UPDATE proven_tx_reqs SET {change} WHERE proven_tx_req_id = 1"),
            )
            .await;
            heard.with("");
            if pass == "send" {
                s.send_waiting_transactions(Duration::ZERO).await.unwrap();
            } else {
                s.ask_for_proof_next(&txids[1]).await.unwrap();
                s.ask_for_proof_next(&txids[2]).await.unwrap();
                s.synchronize_transaction_statuses().await.unwrap();
            }
            named(&heard, "provenTxReq 1", &format!("{change} {pass}"));
            let mut done = Vec::new();
            for txid in &txids {
                let (word, attempts) = attempts_of(&s, txid).await;
                done.push(if pass == "send" {
                    word
                } else {
                    attempts.to_string()
                });
            }
            let all = match pass {
                "send" => ["unsent", "unmined", "unmined"],
                _ => ["0", "1", "1"],
            };
            assert_eq!(done, all, "{change} {pass}");
            let read = s.find_proven_tx_reqs(FindProvenTxReqsArgs::default()).await;
            let read = read.unwrap().into_iter().map(|req| req.proven_tx_req_id);
            let read: Vec<_> = read.filter(|id| *id < 4).collect();
            assert_eq!(read, [2, 3], "{change} {pass}");
            named(&heard, "provenTxReq 1", &format!("{change}, a listing"));
        }
    }
}

/// The unfail pass over ended requests, asked of a request whose txid is none.
#[tokio::test]
async fn an_ended_request_of_no_txid_holds_up_no_other() {
    let (heard, _guard) = Warnings::heard();
    let s = storage().await;
    for seed in ["c1", "c2"] {
        seed_broadcast(&s, seed, 0).await;
    }
    let services = Arc::new(MockWalletServices::new());
    WalletStorageProvider::set_services(&s, services);
    write(
        &s,
        "UPDATE proven_tx_reqs SET status = 'doubleSpend', updated_at = '2020-01-01T00:00:00Z'",
    )
    .await;
    write(
        &s,
        "UPDATE proven_tx_reqs SET txid = X'01' WHERE proven_tx_req_id = 1",
    )
    .await;
    s.un_fail().await.unwrap();
    named(&heard, "provenTxReq 1", "unfail");
    let waits = "proven_tx_reqs WHERE status = 'doubleSpend' AND proven_tx_req_id = 1";
    assert_eq!(count(&s, waits).await, 1);
    let recovered = "proven_tx_reqs WHERE status = 'unmined' AND proven_tx_req_id = 2";
    assert_eq!(count(&s, recovered).await, 1);
}

/// The proofs owed a second look, and the paths a compaction takes.
#[tokio::test]
async fn a_note_and_a_path_that_cannot_be_read_hold_up_no_other() {
    let (heard, _guard) = Warnings::heard();
    let s = storage().await;
    for (n, txid) in ["c3".repeat(32), "c5".repeat(32)].iter().enumerate() {
        insert_proven(
            &s,
            txid,
            50,
            &"d4".repeat(32),
            &[1],
            &single_leaf_bump(50, txid),
        )
        .await;
        let key = format!("proof_to_confirm:{txid}");
        write(
            &s,
            &format!("INSERT INTO monitor_state (key, value) VALUES ('{key}', {n} + 1)"),
        )
        .await;
    }
    write(&s, "UPDATE monitor_state SET value = 0.5 WHERE value = 1").await;
    let mut conn = s.pool().acquire().await.unwrap();
    let owed = monitor_state::owed_proof_checks_on(&mut conn)
        .await
        .unwrap();
    assert_eq!(owed, [("c5".repeat(32), 2)]);
    named(&heard, &format!("txid {}", "c3".repeat(32)), "a note");
}

/// The commissions still owed, one of them of no amount.
#[tokio::test]
async fn a_commission_that_cannot_be_read_is_left_out_of_what_is_owed() {
    let (heard, _guard) = Warnings::heard();
    for held in ["-1", "2100000000000001", "0.5"] {
        let s = storage().await;
        seed_broadcast(&s, "c1", 0).await;
        for (of, satoshis) in [(1, 5), (2, 6)] {
            s.insert_commission(1, of, satoshis, &[0x51], "k")
                .await
                .unwrap();
        }
        write(
            &s,
            &format!("UPDATE commissions SET satoshis = {held} WHERE commission_id = 1"),
        )
        .await;
        let owed = s.get_unredeemed_commissions(1).await.unwrap();
        let owed: Vec<_> = owed.iter().map(|c| c.satoshis).collect();
        assert_eq!(owed, [6], "{held}");
        named(&heard, "commission 1", held);
    }
}

/// The certificates, the baskets and the monitor's events, one row of each with
/// a column that cannot be read, a certificate's field among them: the others
/// are listed.
#[tokio::test]
async fn a_listing_answers_every_row_but_the_one_that_cannot_be_read() {
    let (heard, _guard) = Warnings::heard();
    for (change, row) in [
        (
            "certificates SET signature = X'01' WHERE certificate_id = 2",
            "certificate 2",
        ),
        (
            "certificate_fields SET field_value = X'01' WHERE certificate_id = 2",
            "certificate 2",
        ),
        (
            "output_baskets SET updated_at = 'no date' WHERE basket_id = 2",
            "outputBasket 2",
        ),
        (
            "monitor_events SET details = X'01' WHERE event_id = 2",
            "event 2",
        ),
    ] {
        let s = storage().await;
        let (user, _) = s.find_or_insert_user("02aa").await.unwrap();
        let (user, auth) = (user.user_id, AuthId::with_user_id("02aa", user.user_id));
        for i in 1..=3 {
            for sql in [
                format!("INSERT INTO certificates (user_id, type, serial_number, certifier, subject, revocation_outpoint, signature) VALUES ({user}, 't', 's{i}', 'c', 'j', 'o', 'g')"),
                format!("INSERT INTO certificate_fields (user_id, certificate_id, field_name, field_value, master_key) VALUES ({user}, {i}, 'n', 'v', 'k')"),
                format!("INSERT INTO output_baskets (basket_id, user_id, name) VALUES ({i}, {user}, 'b{i}') ON CONFLICT DO UPDATE SET name = 'b{i}'"),
                format!("INSERT INTO monitor_events (event, details) VALUES ('e{i}', 'd')"),
            ] {
                write(&s, &sql).await;
            }
        }
        write(&s, &format!("UPDATE {change}")).await;
        let args = serde_json::from_str(r#"{"certifiers": [], "types": []}"#).unwrap();
        let listed = s.list_certificates(&auth, args).await.unwrap().certificates;
        let baskets = s
            .find_output_baskets(&auth, FindOutputBasketsArgs::default())
            .await
            .unwrap();
        let events = s.get_monitor_events(10, None).await.unwrap();
        let left = |table: &str| 3 - usize::from(change.starts_with(table));
        let read = (listed.len(), baskets.len(), events.len());
        let all = (
            left("certificate"),
            left("output_baskets"),
            left("monitor_events"),
        );
        assert_eq!(read, all, "{change}");
        named(&heard, row, change);
    }
}
