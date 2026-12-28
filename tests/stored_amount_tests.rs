//! A stored output row that holds no amount (a negative one): it is never
//! shown as money, no listing fails for it and the store names it.
#![cfg(feature = "sqlite")]

mod sync_support;

use std::sync::{Arc, Mutex};

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{ListActionsArgs, ListOutputsArgs, QueryMode};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{StorageSqlx, Wallet};
use sync_support::*;

/// Every warning of this thread while the guard lives, its fields as
/// `name=value` text.
struct Warnings(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, of: &tracing::Metadata<'_>) -> bool {
        *of.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{}={value:?} ", field.name()));
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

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
    for no_amount in [-1, i64::MIN] {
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
    for no_amount in [-1, i64::MIN] {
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
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let _guard = tracing::subscriber::set_default(Warnings(warnings.clone()));
    let said = || std::mem::take(&mut *warnings.lock().unwrap());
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
