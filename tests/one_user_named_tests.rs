//! Three things a store does that the reference's does not: the pass that ages
//! out old actions leaves a payment that waits to be sent, a signed
//! transaction spends its action's inputs, and a call for a txid the store holds
//! no transaction of is refused.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/one_wallet.rs"]
mod one_wallet;
#[path = "common/posted.rs"]
mod posted;
#[path = "common/roads.rs"]
mod roads;

use std::time::Duration;

use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{BroadcastOutcome, Error};
use one_wallet::*;
use posted::Records;

/// Every word a request may read, and whether the send task sends it.
const REQUESTS: [(&str, bool); 15] = [
    ("unsent", true),
    ("sending", true),
    ("unprocessed", false),
    ("nosend", false),
    ("nonfinal", false),
    ("pending", false),
    ("inProgress", false),
    ("unknown", false),
    ("unmined", false),
    ("callback", false),
    ("unconfirmed", false),
    ("unfail", false),
    ("invalid", false),
    ("doubleSpend", false),
    ("failed", false),
];

/// The pass over an old payment, then two days of the monitor's other passes:
/// one that waits to be sent keeps its coin and is sent once, and nothing is
/// posted for one the pass ended.
#[tokio::test]
async fn the_age_out_pass_leaves_a_payment_that_waits_to_be_sent() {
    let mut wrong = Vec::new();
    for row in ["unsigned", "unprocessed"] {
        for (request, waits) in REQUESTS {
            let f = Fixture::new().await;
            let services = Records::new();
            f.store.set_services(services.clone());
            let t = raw(Some(&f.coin_a.0), 0x71, 1_000);
            let id = f.tx(f.a, &t, row, "a-payment", true).await;
            f.out(f.a, id, &t.0, 1_000, false, None).await;
            ::sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE txid = ?")
                .bind(id)
                .bind(&f.coin_a.0)
                .execute(f.store.writer())
                .await
                .unwrap();
            f.req(&t, request, &[id], 1).await;
            f.store.abort_abandoned(Duration::ZERO).await.unwrap();
            let coin = f.coin(&f.coin_a.0).await;
            let ended = f.word(id).await == "failed";
            let s = &f.store;
            for _ in 0..2 {
                s.send_waiting_transactions(Duration::ZERO).await.unwrap();
                s.synchronize_transaction_statuses().await.unwrap();
                s.un_fail().await.unwrap();
                MonitorStorage::review_status(s).await.unwrap();
                s.abort_abandoned(Duration::ZERO).await.unwrap();
            }
            let posts = services.take().len();
            let case = format!("{row}, {request}");
            if waits && (ended || coin != (false, Some(id)) || posts != 1) {
                wrong.push(format!("{case}: ended {ended}, {coin:?}, {posts} posts"));
            }
            if ended && (coin != (true, None) || posts != 0) {
                wrong.push(format!("{case}: ended, {coin:?}, {posts} posts"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// How a signed transaction differs from what its action holds.
const WAYS: [&str; 7] = [
    "its own",
    "its coin twice",
    "its coin that another action took",
    "a free coin beside",
    "another action's coin beside",
    "a stranger's coin beside",
    "a held coin left out",
];

/// Any other transaction than the action's is refused, over the storage
/// client too, by the class that ends the action, and nothing is written.
#[tokio::test]
async fn a_signed_transaction_spends_its_actions_inputs() {
    let mut wrong = Vec::new();
    for road in ["store", "client"] {
        for way in WAYS {
            let f = Fixture::new().await;
            let (made, own, _) = f.action_of_a().await;
            let mut inputs: Vec<_> = made
                .inputs
                .iter()
                .map(|i| (i.source_txid.clone(), i.source_vout))
                .collect();
            let coin = raw(None, 0xa2, 50_000);
            let row = f.tx(f.a, &coin, "completed", "a-coin", false).await;
            let (spent, spender) = if way == "another action's coin beside" {
                let other = raw(Some(&coin.0), 0x72, 40_000);
                let other = f.tx(f.a, &other, "unsigned", "a-other", true).await;
                (true, Some(other))
            } else {
                (false, None)
            };
            f.out(f.a, row, &coin.0, 50_000, !spent, spender).await;
            match way {
                "its own" => {}
                "its coin twice" => inputs.push(inputs[0].clone()),
                // A signed payment that stands spends it meanwhile.
                "its coin that another action took" => {
                    let theirs = raw(Some(&inputs[0].0), 0x73, 40_000);
                    f.tx(f.a, &theirs, "unproven", "a-other", true).await;
                    ::sqlx::query("INSERT INTO tx_inputs (source_txid, source_vout, txid, vin) VALUES (?, ?, ?, 0)")
                        .bind(&inputs[0].0)
                        .bind(inputs[0].1)
                        .bind(&theirs.0)
                        .execute(f.store.writer())
                        .await
                        .unwrap();
                }
                "a stranger's coin beside" => inputs.push(("5e".repeat(32), 0)),
                "a held coin left out" => inputs = vec![(coin.0.clone(), 0)],
                _ => inputs.push((coin.0.clone(), 0)),
            }
            let t = if way.starts_with("its own") || way.ends_with("action took") {
                own
            } else {
                let read = bsv_rs::transaction::Transaction::from_binary(&own.1).unwrap();
                let outputs = read.outputs().iter();
                let outputs: Vec<_> = outputs
                    .map(|o| (o.satoshis.unwrap(), o.locking_script.to_binary()))
                    .collect();
                signed(&inputs, &outputs, 0x41)
            };
            let before = f.rows().await;
            let road = roads::road(&f, road).await;
            let args = StorageProcessActionArgs {
                is_no_send: false,
                is_delayed: true,
                ..roads::sign(&made, &t)
            };
            let answer = road.storage.process_action(&road.auth, args).await;
            let case = way.to_string();
            let refused = answer.as_ref().map(drop).map_err(Error::to_string);
            let right = match (way, &refused) {
                ("its own", answer) => answer.is_ok(),
                (_, Ok(())) => false,
                // The transaction is right: its action stays, and the refusal
                // names the one that has the coin.
                ("its coin that another action took", Err(text)) => {
                    text.contains("is spent by another action of this wallet (reference a-other)")
                }
                _ => matches!(&answer, Err(Error::TransactionRefused(text)) if text.starts_with(
                    "The rawTx parameter must be the transaction of its action: ",
                )),
            } && (refused.is_ok() || f.rows().await == before);
            if !right {
                wrong.push(format!("{case}: {answer:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A call about the post of a transaction the store does not hold is refused
/// by the txid's name, and nothing is written; one of its own is not.
#[tokio::test]
async fn a_word_about_a_transaction_the_store_does_not_hold_is_refused() {
    let f = Fixture::new().await;
    let t = raw(Some(&f.coin_a.0), 0x71, 1_000);
    // A request with no transaction beside it.
    f.req(&t, "unsent", &[], 1).await;
    let before = f.rows().await;
    let refused = BroadcastOutcome::InvalidTx { details: vec![] };
    for outcome in [&BroadcastOutcome::Success, &refused] {
        for posted in [false, true] {
            let s = &f.store;
            let answer = if posted {
                s.update_transaction_status_after_post(&t.0, outcome, &[], None)
                    .await
            } else {
                s.update_transaction_status_after_broadcast(&t.0, outcome)
                    .await
            };
            match answer {
                Err(Error::NotFound { entity, id }) => {
                    assert_eq!((entity.as_str(), &id), ("Transaction", &t.0));
                }
                other => panic!("{outcome:?}: {other:?}"),
            }
        }
    }
    assert_eq!(f.rows().await, before);
    let id = f.tx(f.a, &t, "sending", "a-payment", true).await;
    f.store
        .update_transaction_status_after_broadcast(&t.0, &BroadcastOutcome::Success)
        .await
        .unwrap();
    assert_eq!(f.word(id).await, "unproven");
}
