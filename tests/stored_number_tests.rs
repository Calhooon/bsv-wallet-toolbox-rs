//! A stored row may hold, in a column of whole numbers, a number that is none
//! of the column's: a fraction, one past its end, a text. An output whose
//! amount or index is such a one is no coin: it is in no listing, no total and
//! no copy, and one warning names it. No call that is not about the row ends
//! for any of them.
#![cfg(feature = "sqlite")]

mod sync_support;
#[path = "common/warnings.rs"]
mod warnings;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{ListActionsArgs, ListOutputsArgs, QueryMode};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet};
use sync_support::*;
use warnings::Warnings;

/// What an output's row may hold that is no amount, or no index of an output,
/// and the warning's words for it.
const NO_COIN: [(&str, &str, &str); 12] = [
    ("satoshis", "0.5", "0.5"),
    ("satoshis", "1.5", "1.5"),
    ("satoshis", "-0.5", "-0.5"),
    ("satoshis", "100000.5", "100000.5"),
    ("satoshis", "2100000000000000.5", "2100000000000000.5"),
    ("satoshis", "'many'", "\"many\""),
    ("vout", "-1", "vout -1"),
    ("vout", "-9223372036854775808", "vout -9223372036854775808"),
    ("vout", "2147483648", "vout 2147483648"),
    ("vout", "4294967296", "vout 4294967296"),
    ("vout", "1.5", "vout 1.5"),
    ("vout", "'x'", "vout \"x\""),
];

struct Held {
    store: Arc<StorageSqlx>,
    wallet: Wallet<StorageSqlx, MockWalletServices>,
    auth: AuthId,
}

/// A completed action of three outputs, of 500, 600 and 700 satoshis, tagged
/// `kept`, each spent by a second action where `spent`; and a row of every
/// other table that holds a number.
async fn held(spent: bool) -> Held {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("numbers", SRC).await.unwrap();
    store.make_available().await.unwrap();
    let root = PrivateKey::from_hex(&format!("{:064x}", 1)).unwrap();
    let services = MockWalletServices::new();
    let wallet = Wallet::new(Some(root), store.clone(), services)
        .await
        .unwrap();
    let identity = wallet.get_identity_key();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    store
        .find_or_create_default_basket(user.user_id)
        .await
        .unwrap();
    let of_a_proof = proof(1, 'a');
    let id = hold(&store, &of_a_proof).await;
    for (reference, txid, link) in [
        ("a", of_a_proof.txid.clone(), id.to_string()),
        ("b", "b".repeat(64), "NULL".to_string()),
    ] {
        exec(&store, &format!(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, description, txid, version, lock_time, proven_tx_id, raw_tx) \
             VALUES (1, 'completed', '{reference}', 1, -7, 'an action', '{txid}', 1, 0, {link}, X'01')"
        )).await;
    }
    let (spendable, spent_by) = if spent { (0, "2") } else { (1, "NULL") };
    for rows in [
        "INSERT INTO output_tags (user_id, tag) VALUES (1, 'kept')".to_string(),
        format!(
            "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, txid, type, spendable, change, \
             provided_by, purpose, spent_by, derivation_prefix, derivation_suffix, locking_script) \
             SELECT 1, 1, 1, value, 500 + 100 * value, '{}', 'P2PKH', {spendable}, 1, 'storage', 'change', {spent_by}, 'p', 's', X'51' \
             FROM json_each('[0, 1, 2]')",
            of_a_proof.txid
        ),
        "INSERT INTO output_tags_map (output_tag_id, output_id) SELECT 1, output_id FROM outputs".to_string(),
        "INSERT INTO commissions (user_id, transaction_id, satoshis, key_offset, locking_script) VALUES (1, 1, 5, 'k', X'51')".to_string(),
        format!("INSERT INTO proven_tx_reqs (txid, status, raw_tx) VALUES ('{}', 'unmined', X'')", "b".repeat(64)),
    ] {
        exec(&store, &rows).await;
    }
    let auth = AuthId::with_user_id(&identity, user.user_id);
    let store = Arc::new(store);
    Held {
        store,
        wallet,
        auth,
    }
}

fn outputs_args(tagged: bool, limit: u32) -> ListOutputsArgs {
    ListOutputsArgs {
        basket: "default".to_string(),
        tags: tagged.then(|| vec!["kept".to_string()]),
        tag_query_mode: tagged.then_some(QueryMode::All),
        include: None,
        include_custom_instructions: None,
        include_tags: None,
        include_labels: None,
        limit: Some(limit),
        offset: Some(0),
        seek_permission: None,
    }
}

fn actions_args() -> ListActionsArgs {
    serde_json::from_value(serde_json::json!({
        "labels": [], "includeOutputs": true, "includeInputs": true, "limit": 100
    }))
    .unwrap()
}

/// Sets `column` of output 2.
async fn set(store: &StorageSqlx, column: &str, value: &str) {
    exec(
        store,
        &format!("UPDATE outputs SET {column} = {value} WHERE output_id = 2"),
    )
    .await;
}

#[tokio::test]
async fn an_output_of_no_amount_or_no_index_is_in_no_listing_and_no_count() {
    let (warnings, _guard) = Warnings::heard();
    for (column, value, words) in NO_COIN {
        let h = held(false).await;
        set(&h.store, column, value).await;
        let named = format!("outputs.outputId 2 holds {words}");
        for tagged in [false, true] {
            for limit in [100, 1] {
                warnings.with("");
                let args = outputs_args(tagged, limit);
                let said = h.store.list_outputs(&h.auth, args).await.unwrap();
                assert_eq!(said.total_outputs, 2, "{column} {value}");
                let of: Vec<_> = said.outputs.iter().map(|o| o.satoshis).collect();
                assert_eq!(of, [500, 700][..of.len()], "{column} {value}");
                let warned = warnings.with("holds");
                assert_eq!(warned.len(), 1, "{column} {value}: {warned:?}");
                assert!(warned[0].contains(&named), "{warned:?}");
            }
        }
        assert_eq!(h.wallet.balance().await.unwrap().total, 1_200);
        let counted = h.store.count_change_inputs(1, 1, false).await.unwrap();
        assert_eq!(counted, 2, "{column} {value}");
        warnings.with("");
        let found = h.store.find_outputs(&h.auth, FindOutputsArgs::default());
        let found: Vec<_> = found.await.unwrap().iter().map(|o| o.satoshis).collect();
        assert_eq!(found, [500, 700], "{column} {value}");
        let warned = warnings.with("holds");
        assert_eq!(warned.len(), 1, "{column} {value}: {warned:?}");
        assert!(warned[0].contains(&named), "{warned:?}");
        // Taken for a payment one by one: never the row, and no call fails.
        let mut taken = Vec::new();
        while let Some(coin) = h
            .store
            .allocate_change_input(1, 1, 600, false, 2)
            .await
            .unwrap()
        {
            taken.push(coin.output_id);
        }
        taken.sort_unstable();
        assert_eq!(taken, [1, 3], "{column} {value}");
    }
}

#[tokio::test]
async fn an_action_is_listed_without_an_output_of_no_amount_or_no_index() {
    let (warnings, _guard) = Warnings::heard();
    for (column, value, words) in NO_COIN {
        let h = held(true).await;
        set(&h.store, column, value).await;
        warnings.with("");
        let said = h.store.list_actions(&h.auth, actions_args()).await.unwrap();
        let made = said.actions[0].outputs.as_ref().unwrap();
        let made: Vec<_> = made.iter().map(|o| (o.output_index, o.satoshis)).collect();
        assert_eq!(made, [(0, 500), (2, 700)], "{column} {value}");
        let spent = said.actions[1].inputs.as_ref().unwrap().iter();
        let spent: Vec<_> = spent
            .map(|i| (i.source_outpoint.vout, i.source_satoshis))
            .collect();
        assert_eq!(spent, [(0, 500), (2, 700)], "{column} {value}");
        let warned = warnings.with(&format!("outputs.outputId 2 holds {words}"));
        assert_eq!(warned.len(), 1, "{column} {value}");
    }
}

/// An action's figures that are shown and nothing else.
#[tokio::test]
async fn an_action_whose_figures_are_none_is_listed_with_what_an_unset_one_reads() {
    let h = held(false).await;
    for (column, values) in [
        ("satoshis", ["0.5", "2100000000000001", "'x'"]),
        ("version", ["1.5", "4294967296", "'x'"]),
        ("lock_time", ["-1", "4294967296", "0.5"]),
    ] {
        for value in values {
            exec(&h.store, "UPDATE transactions SET satoshis = 0, version = 1, lock_time = 0 WHERE transaction_id = 1").await;
            let change =
                format!("UPDATE transactions SET {column} = {value} WHERE transaction_id = 1");
            exec(&h.store, &change).await;
            let said = h.store.list_actions(&h.auth, actions_args()).await;
            let said = said.unwrap();
            let action = &said.actions[0];
            assert_eq!(
                (action.satoshis, action.version, action.lock_time),
                (0, 1, 0),
                "{column} {value}"
            );
        }
    }
}

/// What a call said: `ok`, its error, or `panic`.
async fn said<T: Send + 'static>(
    call: impl std::future::Future<Output = bsv_wallet_toolbox_rs::Result<T>> + Send + 'static,
) -> String {
    match tokio::spawn(call).await {
        Ok(said) => refusal(&said),
        Err(ended) if ended.is_panic() => "panic".to_string(),
        Err(ended) => ended.to_string(),
    }
}

/// Every reader and every pass of a store, one after another.
async fn every_call(h: &Held) -> Vec<(&'static str, String)> {
    let mut calls = Vec::new();
    macro_rules! call {
        ($name:expr, |$s:ident, $auth:ident| $call:expr) => {
            let ($s, $auth) = (h.store.clone(), h.auth.clone());
            calls.push(($name, said(async move { $call.await }).await));
        };
    }
    call!("listOutputs", |s, a| s
        .list_outputs(&a, outputs_args(false, 100)));
    call!("listOutputs by tag", |s, a| s
        .list_outputs(&a, outputs_args(true, 100)));
    call!("listActions", |s, a| s.list_actions(&a, actions_args()));
    call!("find outputs", |s, a| s
        .find_outputs(&a, FindOutputsArgs::default()));
    call!("find baskets", |s, a| s
        .find_output_baskets(&a, FindOutputBasketsArgs::default()));
    call!("find requests", |s, _a| s
        .find_proven_tx_reqs(FindProvenTxReqsArgs::default()));
    call!("find proofs", |s, _a| s
        .find_proven_txs_in_heights(0, u32::MAX));
    call!("commissions", |s, _a| s.get_unredeemed_commissions(1));
    call!("count", |s, _a| s.count_change_inputs(1, 1, false));
    call!("send", |s, a| {
        let mut args = args_for(&a.identity_key);
        args.to_storage_identity_key = DST.to_string();
        async move { s.get_sync_chunk(args).await }
    });
    // The whole copy, and a payment's own first read of its basket.
    call!("copy", |s, a| {
        let mut args = args_for(&a.identity_key);
        args.to_storage_identity_key = DST.to_string();
        async move {
            let chunk = s.get_sync_chunk(args.clone()).await?;
            let copy = store(DST).await;
            copy.find_or_insert_user(&a.identity_key).await?;
            copy.process_sync_chunk(args, chunk).await
        }
    });
    call!("default basket", |s, _a| s.find_or_create_default_basket(1));
    call!("review", |s, _a| MonitorStorage::review_status(&*s));
    call!("proofs pass", |s, _a| s.synchronize_transaction_statuses());
    call!("send pass", |s, _a| s
        .send_waiting_transactions(Duration::ZERO));
    call!("unfail pass", |s, _a| s.un_fail());
    call!("abandoned", |s, _a| s.abort_abandoned(Duration::ZERO));
    calls
}

/// Every whole-number column of every table a wallet's rows are in, at each
/// value that is not one of its own: none of these calls is about that row, so
/// each answers.
#[tokio::test]
async fn every_call_answers_whatever_a_number_of_a_row_holds() {
    let mut wrong = Vec::new();
    for (table, id, columns) in [
        (
            "outputs",
            "output_id = 2",
            "basket_id spendable change vout satoshis spent_by sequence_number script_length script_offset",
        ),
        (
            "transactions",
            "transaction_id = 1",
            "proven_tx_id is_outgoing satoshis version lock_time",
        ),
        (
            "output_baskets",
            "basket_id = 1",
            "number_of_desired_utxos minimum_desired_utxo_value is_deleted",
        ),
        ("proven_txs", "proven_tx_id = 1", "height idx"),
        (
            "proven_tx_reqs",
            "proven_tx_req_id = 1",
            "proven_tx_id attempts notified",
        ),
        ("commissions", "commission_id = 1", "satoshis is_redeemed"),
    ] {
        for column in columns.split(' ') {
            for value in ["-1", "4294967296", "9223372036854775807", "0.5", "'x'"] {
                let h = held(false).await;
                h.store.set_services(Arc::new(MockWalletServices::new()));
                exec(&h.store, "PRAGMA foreign_keys = OFF").await;
                let change = format!("UPDATE {table} SET {column} = {value} WHERE {id}");
                exec(&h.store, &change).await;
                for (call, words) in every_call(&h).await {
                    if words != "ok" {
                        wrong.push(format!("{table}.{column} = {value}, {call}: {words}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}
