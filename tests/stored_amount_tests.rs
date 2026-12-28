//! A stored output row that holds no amount (a negative one): it is never
//! shown as money, no listing fails for it and the store names it; and
//! `process_sync_chunk` stores no such row, nor a basket that asks for one.
#![cfg(feature = "sqlite")]

mod sync_support;
#[path = "common/warnings.rs"]
mod warnings;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{ListActionsArgs, ListOutputsArgs, QueryMode};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet};
use sync_support::*;
use warnings::Warnings;

const SUPPLY: i64 = 2_100_000_000_000_000;

/// What a row may hold that is not an amount.
const NONE: [i64; 4] = [-1, i64::MIN, SUPPLY + 1, i64::MAX];

struct Held {
    store: StorageSqlx,
    wallet: Wallet<StorageSqlx, MockWalletServices>,
    auth: AuthId,
}

/// One completed action whose outputs hold `amounts`, each in the default
/// basket and tagged `kept`, and spent by a second action where `spent`.
async fn held(amounts: &[i64], spent: bool) -> Held {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate("amounts", DST).await.unwrap();
    store.make_available().await.unwrap();
    let root = PrivateKey::from_hex(&format!("{:064x}", 1)).unwrap();
    let wallet = Wallet::new(Some(root), store.clone(), MockWalletServices::new())
        .await
        .unwrap();
    let identity = wallet.get_identity_key();
    let (user, _) = store.find_or_insert_user(&identity).await.unwrap();
    let user = user.user_id;
    let basket = store.find_or_create_default_basket(user).await.unwrap();
    let basket = basket.basket_id;
    let mut actions = Vec::new();
    for fill in ["a", "b"] {
        let txid = fill.repeat(64);
        let row = format!(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, description, txid) \
             VALUES ({user}, 'completed', '{fill}', 1, -7, 'an action', '{txid}')"
        );
        actions.push(exec(&store, &row).await);
    }
    let tag = format!("INSERT INTO output_tags (user_id, tag) VALUES ({user}, 'kept')");
    let tag = exec(&store, &tag).await;
    let (spendable, spent_by) = match spent {
        true => (0, actions[1].to_string()),
        false => (1, "NULL".to_string()),
    };
    for (vout, satoshis) in amounts.iter().enumerate() {
        let row = format!(
            "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, txid, type, \
             spendable, change, provided_by, purpose, spent_by) \
             VALUES ({user}, {}, {basket}, {vout}, {satoshis}, '{}', 'P2PKH', {spendable}, 1, \
             'storage', 'change', {spent_by})",
            actions[0],
            "a".repeat(64)
        );
        let output = exec(&store, &row).await;
        let map = format!(
            "INSERT INTO output_tags_map (output_tag_id, output_id) VALUES ({tag}, {output})"
        );
        exec(&store, &map).await;
    }
    let auth = AuthId::with_user_id(&identity, user);
    Held {
        store,
        wallet,
        auth,
    }
}

fn outputs_args(tagged: bool, limit: u32, offset: i32) -> ListOutputsArgs {
    ListOutputsArgs {
        basket: "default".to_string(),
        tags: tagged.then(|| vec!["kept".to_string()]),
        tag_query_mode: tagged.then_some(QueryMode::All),
        include: None,
        include_custom_instructions: None,
        include_tags: None,
        include_labels: None,
        limit: Some(limit),
        offset: Some(offset),
        seek_permission: None,
    }
}

fn actions_args() -> ListActionsArgs {
    serde_json::from_value(serde_json::json!({
        "labels": [], "includeOutputs": true, "includeInputs": true, "limit": 100
    }))
    .unwrap()
}

/// The amounts `listOutputs` lists, and its total.
async fn listed(held: &Held, args: ListOutputsArgs) -> (Vec<u64>, u64) {
    let said = held.store.list_outputs(&held.auth, args).await.unwrap();
    let amounts = said.outputs.iter().map(|o| o.satoshis).collect();
    (amounts, said.total_outputs)
}

#[tokio::test]
async fn an_output_that_holds_no_amount_is_not_listed_and_not_counted() {
    for no_amount in NONE {
        let held = held(&[500, no_amount, 0, 700], false).await;
        for tagged in [false, true] {
            let all = listed(&held, outputs_args(tagged, 100, 0)).await;
            assert_eq!(all, (vec![500, 0, 700], 3), "{no_amount} tagged {tagged}");
            // A full page, whose total is the count, and pages past the row.
            let first = listed(&held, outputs_args(tagged, 2, 0)).await;
            assert_eq!(first, (vec![500, 0], 3), "{no_amount} tagged {tagged}");
            let next = listed(&held, outputs_args(tagged, 1, 2)).await;
            assert_eq!(next, (vec![700], 3), "{no_amount} tagged {tagged}");
            let newest = listed(&held, outputs_args(tagged, 2, -1)).await;
            assert_eq!(newest, (vec![700, 0], 3), "{no_amount} tagged {tagged}");
        }
        assert_eq!(held.wallet.balance().await.unwrap().total, 1_200);
        let whole = held.wallet.balance_and_utxos().await.unwrap();
        assert_eq!((whole.total, whole.utxos.len()), (1_200, 3));
    }
}

/// The action is listed, its own net amount negative as it may be, with every
/// output and input but the one whose row holds no amount.
#[tokio::test]
async fn an_action_is_listed_without_an_amount_that_is_not_one() {
    for no_amount in NONE {
        let held = held(&[500, no_amount, 700], true).await;
        let said = held.store.list_actions(&held.auth, actions_args()).await;
        let said = said.unwrap();
        assert_eq!(said.total_actions, 2);
        let nets: Vec<i64> = said.actions.iter().map(|a| a.satoshis).collect();
        assert_eq!(nets, [-7, -7]);
        let made = said.actions[0].outputs.as_ref().unwrap();
        let made: Vec<_> = made.iter().map(|o| (o.output_index, o.satoshis)).collect();
        assert_eq!(made, [(0, 500), (2, 700)], "{no_amount}");
        let spent = said.actions[1].inputs.as_ref().unwrap();
        let spent = spent
            .iter()
            .map(|i| (i.source_outpoint.vout, i.source_satoshis));
        assert_eq!(
            spent.collect::<Vec<_>>(),
            [(0, 500), (2, 700)],
            "{no_amount}"
        );
    }
}

/// One warning a call, whatever the call reads; none where every row holds an
/// amount.
#[tokio::test]
async fn a_row_that_holds_no_amount_is_named_once_a_call() {
    let (warnings, _guard) = Warnings::heard();
    let said = || warnings.with("");
    for (amounts, spent, words) in [
        (
            vec![500, -1, 700],
            true,
            Some("outputs.outputId 2 holds -1"),
        ),
        (
            vec![500, -1, 700, i64::MIN],
            false,
            Some("outputs.outputId 2 holds -1, outputs.outputId 4 holds -9223372036854775808"),
        ),
        (vec![500, 0, 700], false, None),
    ] {
        let held = held(&amounts, spent).await;
        said();
        let actions = held.store.list_actions(&held.auth, actions_args()).await;
        actions.unwrap();
        let mut calls = vec![("listActions", said())];
        for (name, tagged) in [("listOutputs", false), ("listOutputs by tag", true)] {
            listed(&held, outputs_args(tagged, 1, 0)).await;
            calls.push((name, said()));
        }
        held.wallet.balance().await.unwrap();
        calls.push(("balance", said()));
        for (call, warned) in calls {
            println!("{call}: {warned:?}");
            // A listing of outputs reads the spendable ones alone.
            let words = words.filter(|_| call == "listActions" || !spent);
            assert_eq!(warned.len(), usize::from(words.is_some()), "{call}");
            if let Some(words) = words {
                assert!(warned[0].contains(words), "{call}: {warned:?}");
            }
        }
    }
}

/// The balance reads page by page and says so once; a listing by tag names
/// the rows of its tag alone.
#[tokio::test]
async fn a_listing_names_the_rows_it_reads_and_a_balance_names_them_once() {
    let (warnings, _guard) = Warnings::heard();
    let mut amounts = vec![1; 2_300];
    for row in [3, 1_200, 2_299] {
        amounts[row] = -1;
    }
    let held = held(&amounts, false).await;
    let rows = "outputs.outputId 4 holds -1, outputs.outputId 1201 holds -1, outputs.outputId 2300 holds -1";
    warnings.with("");
    assert_eq!(held.wallet.balance().await.unwrap().total, 2_297);
    let said = warnings.with("holds no amount");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains(rows), "{said:?}");
    let whole = held.wallet.balance_and_utxos().await.unwrap();
    assert_eq!((whole.total, whole.utxos.len()), (2_297, 2_297));
    assert_eq!(warnings.with("holds no amount").len(), 1);
    // Untagged, a row is no part of the listing by tag.
    exec(
        &held.store,
        "UPDATE output_tags_map SET is_deleted = 1 WHERE output_id = 4",
    )
    .await;
    exec(
        &held.store,
        "DELETE FROM output_tags_map WHERE output_id = 1201",
    )
    .await;
    let listing = listed(&held, outputs_args(true, 10, 0)).await;
    assert_eq!(listing.1, 2_297);
    let said = warnings.with("holds no amount");
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("rows=outputs.outputId 2300 holds -1 "),
        "{said:?}"
    );
    exec(
        &held.store,
        "DELETE FROM output_tags_map WHERE output_id = 2300",
    )
    .await;
    listed(&held, outputs_args(true, 10, 0)).await;
    assert_eq!(warnings.with("holds no amount"), Vec::<String>::new());
}

/// An action whose net amount is none is listed with 0 for it, and named.
#[tokio::test]
async fn an_action_whose_net_amount_is_none_is_listed_with_0() {
    let (warnings, _guard) = Warnings::heard();
    let held = held(&[500], false).await;
    for (net, shown) in [
        (SUPPLY, SUPPLY),
        (-SUPPLY, -SUPPLY),
        (SUPPLY + 1, 0),
        (-SUPPLY - 1, 0),
        (i64::MIN, 0),
        (i64::MAX, 0),
    ] {
        let row = format!("UPDATE transactions SET satoshis = {net} WHERE transaction_id = 1");
        exec(&held.store, &row).await;
        warnings.with("");
        let said = held.store.list_actions(&held.auth, actions_args()).await;
        let nets: Vec<i64> = said.unwrap().actions.iter().map(|a| a.satoshis).collect();
        assert_eq!(nets, [shown, -7], "{net}");
        let named = warnings.with(&format!("transactions.transactionId 1 holds {net}"));
        assert_eq!(named.len(), usize::from(net != shown), "{net}");
    }
}

/// Every row of every table, but for the user's.
async fn rows(s: &StorageSqlx) -> i64 {
    let mut rows = 0;
    for table in [
        "output_baskets",
        "transactions",
        "outputs",
        "sync_states",
        "tx_labels",
        "commissions",
        "proven_tx_reqs",
        "proven_txs",
    ] {
        rows += count(s, &format!("SELECT COUNT(*) FROM {table}")).await;
    }
    rows
}

/// The commission of the chunk's action.
fn commission(id: i64, satoshis: i64) -> TableCommission {
    TableCommission {
        commission_id: id,
        user_id: 1,
        transaction_id: 5,
        satoshis,
        payer_locking_script: vec![0x51],
        key_offset: "k".to_string(),
        is_redeemed: false,
        created_at: at(0),
        updated_at: at(0),
    }
}

/// The request of the chunk's action.
fn request(id: i64, attempts: i32) -> TableProvenTxReq {
    serde_json::from_value(serde_json::json!({
        "provenTxReqId": id, "txid": "a".repeat(64), "status": "unmined", "attempts": attempts,
        "history": "{}", "notified": false, "notify": "{}", "rawTx": [1],
        "created_at": at(0), "updated_at": at(0),
    }))
    .unwrap()
}

/// A chunk of one basket, a label, one action and one output of it, changed
/// by `change`.
async fn sent(change: impl FnOnce(&mut SyncChunk)) -> (String, i64, i64) {
    let s = store(DST).await;
    s.find_or_insert_user(ALICE).await.unwrap();
    let before = rows(&s).await;
    let txid = "a".repeat(64);
    let mut chunk = chunk_for(ALICE);
    chunk.output_baskets = Some(vec![basket(7, "coins")]);
    chunk.transactions = Some(vec![transaction(5, "r1", Some(&txid))]);
    let mut output = output_row(9, 5, &txid);
    output.basket_id = Some(7);
    chunk.outputs = Some(vec![output]);
    change(&mut chunk);
    let said = s.process_sync_chunk(args_for(ALICE), chunk).await;
    (refusal(&said), before, rows(&s).await)
}

#[tokio::test]
async fn a_chunk_with_a_row_that_holds_no_amount_is_refused_whole() {
    for held in NONE {
        let said = sent(|c| c.outputs.as_mut().unwrap()[0].satoshis = held).await;
        println!("{}", said.0);
        let words = format!(
            "Sync error: sync chunk output 9 holds {held} satoshis, which is not an amount"
        );
        assert_eq!((said.0, said.2), (words, said.1));
    }
    for held in [-1, i32::MIN] {
        let said = sent(|c| c.output_baskets.as_mut().unwrap()[0].number_of_desired_utxos = held);
        let said = said.await;
        println!("{}", said.0);
        let words = format!("Sync error: sync chunk outputBasket 7 holds {held} as numberOfDesiredUtxos, which is below nothing");
        assert_eq!((said.0, said.2), (words, said.1));
    }
    for held in NONE {
        let said =
            sent(|c| c.output_baskets.as_mut().unwrap()[0].minimum_desired_utxo_value = held);
        let said = said.await;
        println!("{}", said.0);
        let words = format!("Sync error: sync chunk outputBasket 7 holds {held} as minimumDesiredUtxoValue, which is not an amount");
        assert_eq!((said.0, said.2), (words, said.1));
    }
    for held in NONE {
        let said = sent(|c| c.commissions = Some(vec![commission(3, held)])).await;
        println!("{}", said.0);
        let words = format!(
            "Sync error: sync chunk commission 3 holds {held} satoshis, which is not an amount"
        );
        assert_eq!((said.0, said.2), (words, said.1));
    }
    for held in [-1, i32::MIN] {
        let said = sent(|c| c.proven_tx_reqs = Some(vec![request(4, held)])).await;
        println!("{}", said.0);
        let words = format!(
            "Sync error: sync chunk provenTxReq 4 holds {held} as attempts, which is below nothing"
        );
        assert_eq!((said.0, said.2), (words, said.1));
    }
    for held in [-1, i32::MIN] {
        let said = sent(|c| c.outputs.as_mut().unwrap()[0].vout = held).await;
        println!("{}", said.0);
        let words =
            format!("Sync error: sync chunk output 9 holds {held} as vout, which is below nothing");
        assert_eq!((said.0, said.2), (words, said.1));
    }
    // A block's height, a transaction's place in it and a lock time.
    for held in [-1, i64::MIN, 4_294_967_296, i64::MAX] {
        let said = sent(|c| {
            let mut proven = proof(6, 'p');
            proven.height = held;
            c.proven_txs = Some(vec![proven]);
        });
        let said = said.await;
        println!("{}", said.0);
        let words = format!(
            "Sync error: sync chunk provenTx 6 holds {held} as height, which is no block's"
        );
        assert_eq!((said.0, said.2), (words, said.1));
        let said = sent(|c| c.transactions.as_mut().unwrap()[0].lock_time = held).await;
        println!("{}", said.0);
        let words = format!(
            "Sync error: sync chunk transaction 5 holds {held} as lockTime, which is no lock time"
        );
        assert_eq!((said.0, said.2), (words, said.1));
    }
    for held in [-1, i64::MIN] {
        let said = sent(|c| {
            let mut proven = proof(6, 'p');
            proven.index = held;
            c.proven_txs = Some(vec![proven]);
        });
        let said = said.await;
        println!("{}", said.0);
        let words = format!(
            "Sync error: sync chunk provenTx 6 holds {held} as index, which is below nothing"
        );
        assert_eq!((said.0, said.2), (words, said.1));
    }
    // An action's amount is a net one: refused for its size alone.
    for held in [-SUPPLY - 1, i64::MIN, SUPPLY + 1, i64::MAX] {
        let said = sent(|c| c.transactions.as_mut().unwrap()[0].satoshis = held).await;
        println!("{}", said.0);
        let words = format!("Sync error: sync chunk transaction 5 holds {held} satoshis, more than an amount can be");
        assert_eq!((said.0, said.2), (words, said.1));
    }
}

/// The ends of what a row may hold are stored: a basket, an action, an output,
/// a commission, a request, a proof and the sync's own row.
#[tokio::test]
async fn a_chunk_whose_rows_hold_amounts_is_stored() {
    for held in [0, 1, SUPPLY] {
        for net in [held, -held] {
            let (said, before, after) = sent(|c| {
                c.outputs.as_mut().unwrap()[0].satoshis = held;
                c.transactions.as_mut().unwrap()[0].satoshis = net;
                let basket = &mut c.output_baskets.as_mut().unwrap()[0];
                basket.number_of_desired_utxos = i32::try_from(held).unwrap_or(i32::MAX);
                basket.minimum_desired_utxo_value = held;
                c.commissions = Some(vec![commission(3, held)]);
                let attempts = i32::try_from(held).unwrap_or(i32::MAX);
                c.proven_tx_reqs = Some(vec![request(4, attempts)]);
                let mut proven = proof(6, 'p');
                proven.height = held.min(i64::from(u32::MAX));
                proven.index = held;
                c.transactions.as_mut().unwrap()[0].lock_time = proven.height;
                c.proven_txs = Some(vec![proven]);
            })
            .await;
            assert_eq!((said.as_str(), after - before), ("ok", 7), "{held} {net}");
        }
    }
}
