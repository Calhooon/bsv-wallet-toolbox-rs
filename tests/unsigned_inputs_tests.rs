//! WHAT AN ACTION NOT SIGNED YET NAMES (#967): from the moment `createAction`
//! answers, the coins it names are its inputs, those the store holds no row
//! of too. One that arrives later arrives spent.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::collections::HashMap;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::StorageSqlx;
use standing::*;

/// M: a payment whose output 0 anyone may spend, not in the store.
struct Outside {
    beef: Vec<u8>,
    txid: String,
}

fn outside() -> Outside {
    // Of the parent the wallet's own coins have: one block has one root.
    let (beef, txid) = common::spend_beef(10, common::anyone_lock());
    Outside { beef, txid }
}

/// An action that names M's output 0 and is not signed; its reference.
async fn names(w: &W, m: &Outside) -> String {
    let mut args = payment_of(100, true, false);
    args.input_beef = Some(m.beef.clone());
    args.inputs = Some(vec![CreateActionInput {
        outpoint: Outpoint {
            txid: bsv_rs::Txid::from_hex(&m.txid).unwrap(),
            vout: 0,
        },
        input_description: "a coin from outside".into(),
        unlocking_script: None,
        unlocking_script_length: Some(1),
        sequence_number: None,
    }]);
    let made = w.create_action(args, APP).await.unwrap();
    to_base64(&made.signable_transaction.unwrap().reference)
}

async fn sign(w: &W, reference: &str) -> Result<String, String> {
    let spend = SignActionSpend {
        unlocking_script: common::anyone_unlock().to_binary(),
        sequence_number: None,
    };
    let args = SignActionArgs {
        spends: HashMap::from([(0, spend)]),
        reference: reference.into(),
        options: Some(SignActionOptions {
            no_send: Some(true),
            ..Default::default()
        }),
    };
    let signed = w.sign_action(args, APP).await.map_err(|e| e.to_string())?;
    Ok(signed.txid.unwrap().to_string())
}

/// M arrives, its output 0 inserted into the basket `tokens`.
async fn arrives(w: &W, m: &Outside) {
    let args = InternalizeActionArgs {
        tx: m.beef.clone(),
        outputs: vec![InternalizeOutput {
            output_index: 0,
            protocol: "basket insertion".into(),
            payment_remittance: None,
            insertion_remittance: Some(BasketInsertion {
                basket: "tokens".into(),
                custom_instructions: None,
                tags: None,
            }),
        }],
        description: "a token in".into(),
        labels: None,
        seek_permission: None,
    };
    w.internalize_action(args, APP).await.unwrap();
}

async fn tokens(w: &W) -> usize {
    let args = serde_json::from_value(serde_json::json!({ "basket": "tokens" })).unwrap();
    w.list_outputs(args, APP).await.unwrap().outputs.len()
}

/// Output 0 of M: spendable, and the reference of the action its row names.
async fn held_by(store: &StorageSqlx, m: &Outside) -> (bool, Option<String>) {
    sqlx::query_as(
        "SELECT o.spendable, t.reference FROM outputs o \
         LEFT JOIN transactions t ON t.transaction_id = o.spent_by WHERE o.txid = ?",
    )
    .bind(&m.txid)
    .fetch_one(store.pool())
    .await
    .unwrap()
}

#[tokio::test]
async fn a_coin_an_unsigned_action_names_arrives_spent() {
    let (store, w, _) = funded(1).await;
    let m = outside();
    let action = names(&w, &m).await;
    arrives(&w, &m).await;
    seen(&store, &m.txid).await;
    assert_eq!(tokens(&w).await, 0);
    assert_eq!(held_by(&store, &m).await, (false, Some(action.clone())));
    let t = sign(&w, &action).await.unwrap();
    assert_eq!(tokens(&w).await, 0);
    assert_eq!(coin(&store, &m.txid).await, (false, Some(t)));
}

/// The coin comes back with the end of the action, signed or not.
#[tokio::test]
async fn the_coin_is_free_once_the_action_ends() {
    for signed in [false, true] {
        let (store, w, _) = funded(1).await;
        let m = outside();
        let action = names(&w, &m).await;
        arrives(&w, &m).await;
        seen(&store, &m.txid).await;
        if signed {
            sign(&w, &action).await.unwrap();
        }
        abort(&w, &action).await;
        assert_eq!(held_by(&store, &m).await, (true, None), "signed {signed}");
        assert_eq!(tokens(&w).await, 1, "signed {signed}");
    }
}

/// An action that ended before the coin arrived holds nothing.
#[tokio::test]
async fn an_ended_action_holds_no_coin_that_arrives() {
    let (store, w, _) = funded(1).await;
    let m = outside();
    let action = names(&w, &m).await;
    abort(&w, &action).await;
    arrives(&w, &m).await;
    seen(&store, &m.txid).await;
    assert_eq!(tokens(&w).await, 1);
}

/// The same coin as a payment to the wallet: its amount is offered to none.
#[tokio::test]
async fn a_payment_an_unsigned_action_names_arrives_spent() {
    let root = PrivateKey::random();
    let (store, w) = open(&root, "1").await;
    takes_received_coins_as_any(&store).await;
    fund(&root, &w, SUFFIXES[1]).await;
    let sender = PrivateKey::random().public_key();
    let (beef, txid) = common::paying_derived(&root, &sender, PREFIX, SUFFIXES[0]);
    let m = Outside { beef, txid };
    let action = names(&w, &m).await;
    let args = InternalizeActionArgs {
        tx: m.beef.clone(),
        outputs: vec![common::payment(0, PREFIX, SUFFIXES[0], &sender.to_hex())],
        description: "a payment in".into(),
        labels: None,
        seek_permission: None,
    };
    w.internalize_action(args, APP).await.unwrap();
    seen(&store, &m.txid).await;
    assert_eq!(held_by(&store, &m).await, (false, Some(action)));
    assert!(listed(&w).await.is_empty());
    assert!(!offered(&store, &w, &m.txid).await);
}

/// The same, the coin brought by a sync.
#[tokio::test]
async fn a_coin_a_sync_brings_beside_an_unsigned_action_is_spent() {
    let root = PrivateKey::random();
    let who = root.public_key().to_hex();
    let (from, from_w) = open(&root, "1").await;
    let (to, to_w) = open(&root, "2").await;
    fund(&root, &to_w, SUFFIXES[0]).await;
    let m = outside();
    let action = names(&to_w, &m).await;
    arrives(&from_w, &m).await;
    seen(&from, &m.txid).await;
    sync(&from, &to, &who).await;
    assert_eq!(held_by(&to, &m).await, (false, Some(action)));
    assert_eq!(tokens(&to_w).await, 0);
}

/// Two actions name one coin: the coin is the first one's when it arrives,
/// and to sign the second is refused by the coin's name, with nothing
/// written, until the first ends.
#[tokio::test]
async fn one_coin_is_signed_for_one_action() {
    for first_signed in [false, true] {
        let (store, w, _) = funded(2).await;
        let m = outside();
        let first = names(&w, &m).await;
        let second = names(&w, &m).await;
        arrives(&w, &m).await;
        seen(&store, &m.txid).await;
        if first_signed {
            sign(&w, &first).await.unwrap();
        }
        let refused = sign(&w, &second).await.unwrap_err();
        assert!(refused.contains(&format!("{}.0", m.txid)), "{refused}");
        assert_eq!(held_by(&store, &m).await, (false, Some(first.clone())));
        let word: String =
            sqlx::query_scalar("SELECT status FROM transactions WHERE reference = ?")
                .bind(&second)
                .fetch_one(store.pool())
                .await
                .unwrap();
        assert_eq!(word, "unsigned");

        abort(&w, &first).await;
        assert_eq!(held_by(&store, &m).await, (false, Some(second.clone())));
        let t = sign(&w, &second).await.unwrap();
        assert_eq!(coin(&store, &m.txid).await, (false, Some(t)));
        assert_eq!(tokens(&w).await, 0);
    }
}

/// An action another store made: what it names did not travel, so its coin
/// is free here until it is signed here, which takes the coin.
#[tokio::test]
async fn to_sign_takes_a_coin_that_is_free() {
    let (store, w, _) = funded(1).await;
    let m = outside();
    let action = names(&w, &m).await;
    sqlx::query("DELETE FROM action_relations")
        .execute(store.writer())
        .await
        .unwrap();
    arrives(&w, &m).await;
    seen(&store, &m.txid).await;
    assert_eq!(tokens(&w).await, 1);
    let t = sign(&w, &action).await.unwrap();
    assert_eq!(coin(&store, &m.txid).await, (false, Some(t)));
    assert_eq!(tokens(&w).await, 0);
}

/// A coin the store holds is the action's by its row, as before.
#[tokio::test]
async fn an_action_of_coins_the_store_holds_records_nothing_more() {
    let (store, w, _) = funded(1).await;
    unsigned(&w, 100).await;
    let records: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM action_relations")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(records, 0);
}

/// Two actions signed over one coin of another's, as two versions of one
/// payment are: once the coin is the wallet's, the change of one is offered.
#[tokio::test]
async fn once_the_coin_arrives_one_of_two_versions_offers_its_change() {
    let (store, w, _) = funded(2).await;
    takes_received_coins_as_any(&store).await;
    let m = outside();
    let first = names(&w, &m).await;
    let second = names(&w, &m).await;
    let first = sign(&w, &first).await.unwrap();
    let second = sign(&w, &second).await.unwrap();
    for txid in [&first, &second] {
        seen(&store, txid).await;
    }
    assert_eq!(listed(&w).await, only(&[&first, &second]));
    arrives(&w, &m).await;
    seen(&store, &m.txid).await;
    assert_eq!(coin(&store, &m.txid).await, (false, Some(first.clone())));
    assert_eq!(listed(&w).await, only(&[&first]));
}
