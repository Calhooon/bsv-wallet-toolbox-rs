//! ONE COIN, TWO TRANSACTIONS OF THE WALLET, no sync anywhere: a `noSend`
//! action the wallet gave up is taken by the network after its coin went to
//! another. The coin's row names the second; when that one is aborted the
//! first still spends the coin, and the coin is not offered. While both
//! stand only one can be mined: the change of the one that came back is not
//! offered beside the other's.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::storage::broadcast::BroadcastOutcome;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, Wallet, WalletStorageWriter};
use common::*;
use std::time::Duration;

const APP: Option<&str> = Some("test.local");
const PREFIX: &str = "dW5mYWlsLXByZWZpeA==";
const SUFFIX: &str = "dW5mYWlsLXN1ZmZpeA==";

type W = Wallet<StorageSqlx, MockWalletServices>;

async fn pay(w: &W, satoshis: u64, no_send: bool, sign: bool) -> CreateActionResult {
    try_pay(w, satoshis, no_send, sign).await.unwrap()
}

async fn try_pay(
    w: &W,
    satoshis: u64,
    no_send: bool,
    sign: bool,
) -> Result<CreateActionResult, bsv_rs::Error> {
    w.create_action(payment_of(satoshis, no_send, sign), APP)
        .await
}

fn payment_of(satoshis: u64, no_send: bool, sign: bool) -> CreateActionArgs {
    let output = CreateActionOutput {
        locking_script: other_lock().to_binary(),
        satoshis,
        output_description: "a payment".into(),
        basket: None,
        custom_instructions: None,
        tags: None,
    };
    CreateActionArgs {
        description: "a payment out".into(),
        input_beef: None,
        inputs: None,
        outputs: Some(vec![output]),
        lock_time: None,
        version: None,
        labels: Some(vec!["underReceivedRule".into()]),
        options: Some(CreateActionOptions {
            sign_and_process: Some(sign),
            no_send: Some(no_send),
            accept_delayed_broadcast: Some(true),
            ..Default::default()
        }),
    }
}

/// A wallet that received one coin of 9500 satoshis.
async fn funded() -> (StorageSqlx, W) {
    let root = PrivateKey::random();
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("two", &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    let services = MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(true))
        .build();
    let w: W = Wallet::new(Some(root.clone()), store.clone(), services)
        .await
        .unwrap();
    let sender = PrivateKey::random().public_key();
    let (tx, _) = paying_derived(&root, &sender, PREFIX, SUFFIX);
    let args = InternalizeActionArgs {
        tx,
        outputs: vec![payment(0, PREFIX, SUFFIX, &sender.to_hex())],
        description: "a payment in".into(),
        labels: None,
        seek_permission: None,
    };
    w.internalize_action(args, APP).await.unwrap();
    (store, w)
}

fn id(paid: CreateActionResult) -> String {
    paid.txid.unwrap().to_string()
}

async fn abort(w: &W, reference: &str) {
    let reference = reference.to_string();
    w.abort_action(AbortActionArgs { reference }, APP)
        .await
        .unwrap();
}

/// A status frame says the network has seen it.
async fn seen(store: &StorageSqlx, txid: &str) {
    MonitorStorage::mark_transaction_seen_on_network(store, txid)
        .await
        .unwrap();
}

async fn sql(store: &StorageSqlx, statement: &'static str, bind: &str) {
    sqlx::query(statement)
        .bind(bind)
        .execute(store.writer())
        .await
        .unwrap();
}

/// The received coin: (spendable, the txid of its spender).
async fn coin(s: &StorageSqlx) -> (bool, Option<String>) {
    sqlx::query_as(
        "SELECT o.spendable, t.txid FROM outputs o \
         LEFT JOIN transactions t ON t.transaction_id = o.spent_by \
         ORDER BY o.output_id LIMIT 1",
    )
    .fetch_one(s.pool())
    .await
    .unwrap()
}

/// The second spender signed and never sent, signed and waiting to be sent,
/// and never signed: each ends by the abort its status calls for.
#[tokio::test]
async fn a_coin_a_standing_transaction_spends_is_opened_by_no_abort() {
    for (no_send, sign) in [(true, true), (false, true), (false, false)] {
        let case = format!("noSend {no_send} signed {sign}");
        let (store, w) = funded().await;
        let x = pay(&w, 1000, true, true).await.txid.unwrap().to_string();
        abort(&w, &x).await;
        assert_eq!(coin(&store).await, (true, None), "{case}");
        let y = pay(&w, 1100, no_send, sign).await;
        let y = match y.signable_transaction {
            Some(s) => bsv_rs::primitives::to_base64(&s.reference),
            None => y.txid.unwrap().to_string(),
        };
        seen(&store, &x).await;
        abort(&w, &y).await;
        assert_eq!(coin(&store).await, (false, Some(x)), "{case}");
    }
}

/// Two signed transactions of one user spend one coin and the coin names the
/// second. Whatever the first one's word, `completed` meanwhile included, the
/// second's abort leaves the coin spent by it.
#[tokio::test]
async fn a_coin_two_signed_transactions_spend_stays_with_the_one_that_stands() {
    for word in ["nosend", "sending", "unproven", "completed"] {
        let (store, w) = funded().await;
        let x = id(pay(&w, 1000, true, true).await);
        sql(&store, FREE_THE_COINS_OF, &x).await;
        let y = id(pay(&w, 1100, true, true).await);
        assert_eq!(coin(&store).await, (false, Some(y.clone())), "{word}");
        sqlx::query("UPDATE transactions SET status = ?, updated_at = ? WHERE txid = ?")
            .bind(word)
            .bind(chrono::Utc::now())
            .bind(&x)
            .execute(store.writer())
            .await
            .unwrap();
        abort(&w, &y).await;
        assert_eq!(coin(&store).await, (false, Some(x)), "{word}");
    }
}

const FREE_THE_COINS_OF: &str = "UPDATE outputs SET spendable = 1, spent_by = NULL \
     WHERE spent_by = (SELECT transaction_id FROM transactions WHERE txid = ?)";

/// The abandoned-action task ends an action never signed as the abort does.
#[tokio::test]
async fn the_abandoned_action_task_opens_no_coin_a_standing_transaction_spends() {
    let (store, w) = funded().await;
    let x = id(pay(&w, 1000, true, true).await);
    abort(&w, &x).await;
    pay(&w, 1100, false, false).await;
    seen(&store, &x).await;
    MonitorStorage::abort_abandoned(&store, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(coin(&store).await, (false, Some(x)));
}

/// The operator's retirement of a transaction no source holds, with an
/// explorer that lists the coin unspent.
#[tokio::test]
async fn a_retired_chain_opens_no_coin_a_standing_transaction_spends() {
    let (store, w) = funded().await;
    let x = id(pay(&w, 1000, true, true).await);
    abort(&w, &x).await;
    let y = id(pay(&w, 1100, false, true).await);
    seen(&store, &x).await;
    let services = MockWalletServices::builder()
        .is_utxo_response(MockResponse::Success(true))
        .build();
    store
        .retire_poisoned_chain(&services, &y, "invalid", true)
        .await
        .unwrap();
    let status: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(&y)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(status, "failed");
    assert_eq!(coin(&store).await, (false, Some(x)));
}

/// The recovery of a transaction opens its own outputs: the change that a
/// child still standing spends stays closed, with no spender on its row and
/// with a given-up one there.
#[tokio::test]
async fn a_recovery_opens_no_output_a_standing_transaction_spends() {
    for given_up in [false, true] {
        let (store, w) = funded().await;
        let x = id(pay(&w, 1000, true, true).await);
        seen(&store, &x).await;
        let first = id(pay(&w, 2000, true, true).await);
        sql(&store, FREE_THE_COINS_OF, &first).await;
        let child = id(pay(&w, 2100, true, true).await);
        sql(
            &store,
            "UPDATE transactions SET status = 'failed' WHERE txid = ?",
            &first,
        )
        .await;
        sql(&store, FREE_THE_COINS_OF, &x).await;
        // The abort of a sent transaction closes its outputs so.
        sql(
            &store,
            "UPDATE outputs SET spendable = 0, spent_by = NULL WHERE change = 1 \
             AND transaction_id = (SELECT transaction_id FROM transactions WHERE txid = ?)",
            &x,
        )
        .await;
        if given_up {
            sqlx::query(
                "UPDATE outputs SET spent_by = (SELECT transaction_id FROM transactions WHERE txid = ?) \
                 WHERE change = 1 AND txid = ?",
            )
            .bind(&first)
            .bind(&x)
            .execute(store.writer())
            .await
            .unwrap();
        }
        sql(
            &store,
            "UPDATE transactions SET status = 'failed' WHERE txid = ?",
            &x,
        )
        .await;
        seen(&store, &x).await;
        let change: (bool, Option<String>) = sqlx::query_as(
            "SELECT o.spendable, t.txid FROM outputs o \
             LEFT JOIN transactions t ON t.transaction_id = o.spent_by \
             WHERE o.change = 1 AND o.txid = ?",
        )
        .bind(&x)
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(change, (false, Some(child)), "given up {given_up}");
    }
}

/// The change `listOutputs` lists, by its transaction, and its total.
async fn listed(w: &W) -> (Vec<String>, u64) {
    let args = ListOutputsArgs {
        basket: "default".into(),
        ..serde_json::from_str(r#"{"basket":"default"}"#).unwrap()
    };
    let listed = w.list_outputs(args, APP).await.unwrap();
    let ids = listed
        .outputs
        .iter()
        .map(|o| o.outpoint.txid.to_string())
        .collect();
    (ids, listed.total_outputs)
}

/// The change coins a payment of `satoshis` would take: made unsigned, read,
/// aborted.
async fn taken_by(store: &StorageSqlx, w: &W, satoshis: u64) -> Result<Vec<String>, String> {
    let made = try_pay(w, satoshis, false, false)
        .await
        .map_err(|e| e.to_string())?;
    let taken = sqlx::query_scalar(
        "SELECT txid FROM outputs WHERE spent_by = (SELECT MAX(transaction_id) FROM transactions)",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    let reference = bsv_rs::primitives::to_base64(&made.signable_transaction.unwrap().reference);
    abort(w, &reference).await;
    Ok(taken)
}

/// X (change near 8500) is given up, E (change near 4500) takes its coin, X
/// is back by `late`: a status frame, or the answer to its own post.
async fn contested(late: bool) -> (StorageSqlx, W, String, String) {
    let (store, w) = funded().await;
    let x = id(pay(&w, 1000, !late, true).await);
    abort(&w, &x).await;
    let e = id(pay(&w, 5000, true, true).await);
    if late {
        store
            .update_transaction_status_after_broadcast(&x, &BroadcastOutcome::Success)
            .await
            .unwrap();
    } else {
        seen(&store, &x).await;
    }
    assert_eq!(coin(&store).await, (false, Some(e.clone())));
    (store, w, x, e)
}

/// One coin, two standing transactions: the coin's worth is offered once,
/// from the change of the one that holds it.
#[tokio::test]
async fn the_change_of_a_recovered_action_is_not_offered_beside_its_competitors() {
    for late in [false, true] {
        let (store, w, x, e) = contested(late).await;
        seen(&store, &e).await;
        let answer = (
            listed(&w).await,
            taken_by(&store, &w, 6000).await,
            taken_by(&store, &w, 3000).await,
        );
        assert_eq!(answer.0, (vec![e.clone()], 1), "late {late}");
        let refused = answer.1.unwrap_err();
        assert!(refused.contains("nsufficient"), "late {late}: {refused}");
        assert_eq!(answer.2, Ok(vec![e.clone()]), "late {late}");
        assert_eq!(
            w.balance().await.unwrap().total,
            change_of(&store, &e).await
        );

        // Named by the host, X's change is refused; the offer of it covers
        // nothing.
        let output_id: i64 =
            sqlx::query_scalar("SELECT output_id FROM outputs WHERE change = 1 AND txid = ?")
                .bind(&x)
                .fetch_one(store.pool())
                .await
                .unwrap();
        for (named, text) in [
            (vec![output_id], "another transaction of the wallet spends"),
            (vec![], "nsufficient"),
        ] {
            let refused = w
                .create_action_offering(payment_of(100, false, false), APP, &[output_id], &named)
                .await
                .unwrap_err()
                .to_string();
            assert!(refused.contains(text), "late {late}: {refused}");
        }

        // No purge forgets it.
        store.cleanup_monitor_events(Duration::ZERO).await.unwrap();
        assert_eq!(listed(&w).await.1, 1, "late {late}");

        // X is mined: its change is offered.
        sql(
            &store,
            "UPDATE transactions SET status = 'completed' WHERE txid = ?",
            &x,
        )
        .await;
        let taken = taken_by(&store, &w, 6000).await.unwrap();
        assert!(taken.contains(&x), "late {late}: {taken:?}");
    }
}

async fn change_of(store: &StorageSqlx, txid: &str) -> u64 {
    let sum: i64 =
        sqlx::query_scalar("SELECT SUM(satoshis) FROM outputs WHERE change = 1 AND txid = ?")
            .bind(txid)
            .fetch_one(store.pool())
            .await
            .unwrap();
    sum as u64
}

/// The other action's abort gives the recovered one its coin and its change.
#[tokio::test]
async fn the_change_of_a_recovered_action_is_offered_once_its_competitor_is_dead() {
    let (store, w, x, e) = contested(false).await;
    assert_eq!(listed(&w).await, (vec![e.clone()], 1));
    abort(&w, &e).await;
    assert_eq!(coin(&store).await, (false, Some(x.clone())));
    assert_eq!(listed(&w).await, (vec![x.clone()], 1));
    assert_eq!(taken_by(&store, &w, 6000).await, Ok(vec![x]));
}

/// A child that stands on the recovered action's change stands or falls with
/// it: its change is withheld too, and comes back with it.
#[tokio::test]
async fn the_change_of_a_child_of_a_recovered_action_is_withheld_with_it() {
    let (store, w) = funded().await;
    let x = id(pay(&w, 1000, true, true).await);
    seen(&store, &x).await;
    let child = id(pay(&w, 1000, true, true).await);
    seen(&store, &child).await;
    sql(
        &store,
        "UPDATE transactions SET status = 'failed' WHERE txid = ?",
        &x,
    )
    .await;
    sql(&store, FREE_THE_COINS_OF, &x).await;
    sql(
        &store,
        "UPDATE outputs SET spendable = 0 WHERE txid = ?",
        &child,
    )
    .await;
    let e = id(pay(&w, 5000, true, true).await);
    sql(
        &store,
        "UPDATE outputs SET spendable = 1 WHERE txid = ?",
        &child,
    )
    .await;
    seen(&store, &x).await;
    assert_eq!(listed(&w).await, (vec![e.clone()], 1));
    abort(&w, &e).await;
    assert_eq!(listed(&w).await, (vec![child], 1));
}

/// What an abort costs on a wallet with 20 payments in flight, by the
/// `completed` ones behind them and by those since. Printed; run by hand.
#[tokio::test]
#[ignore = "a measurement"]
async fn the_abort_doors_cost() {
    for (behind, since) in [(0, 0), (10_000, 0), (0, 10_000)] {
        let (store, w) = funded().await;
        let x = id(pay(&w, 1000, true, true).await);
        seed(&store, 20, "unproven", chrono::Utc::now()).await;
        let old = chrono::Utc::now() - chrono::Duration::days(1);
        seed(&store, behind, "completed", old).await;
        let mut runs = Vec::new();
        for round in 0..21 {
            sql(&store, FREE_THE_COINS_OF, &x).await;
            let y = id(pay(&w, 1100 + round, true, true).await);
            if round == 0 {
                seed(&store, since, "completed", chrono::Utc::now()).await;
            }
            let started = std::time::Instant::now();
            abort(&w, &y).await;
            runs.push(started.elapsed());
        }
        runs.sort();
        println!(
            "completed behind {behind}, since {since}: median abort {:?}",
            runs[10]
        );
    }
}

/// `count` signed transactions of the wallet, one output each, ids below the
/// ones made after.
async fn seed(store: &StorageSqlx, count: i64, word: &str, at: chrono::DateTime<chrono::Utc>) {
    let raw: Vec<u8> =
        sqlx::query_scalar("SELECT raw_tx FROM transactions WHERE is_outgoing = 1 LIMIT 1")
            .fetch_one(store.pool())
            .await
            .unwrap();
    // The same shape over another coin.
    let mut raw = raw;
    raw[10] ^= 0xff;
    sqlx::query(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?1) \
         INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, description, \
             txid, raw_tx, created_at, updated_at) \
         SELECT 1, ?2, ?2 || ?3 || i, 1, 0, 'seeded', lower(hex(randomblob(32))), ?4, ?3, ?3 FROM n \
         WHERE ?1 > 0",
    )
    .bind(count)
    .bind(word)
    .bind(at)
    .bind(raw)
    .execute(store.writer())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO outputs (user_id, transaction_id, spendable, change, vout, satoshis, \
             provided_by, purpose, type, txid) \
         SELECT 1, transaction_id, 0, 0, 0, 1, 'you', '', 'custom', txid FROM transactions \
         WHERE description = 'seeded' AND transaction_id NOT IN (SELECT transaction_id FROM outputs)",
    )
    .execute(store.writer())
    .await
    .unwrap();
}
