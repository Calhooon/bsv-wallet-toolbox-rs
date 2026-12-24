//! Two things a store does alike whether it holds one user or several: the
//! pass that ages out old actions leaves a payment that waits to be sent, and
//! a signed transaction spends its action's inputs.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/posted.rs"]
mod posted;
#[path = "common/roads.rs"]
mod roads;
#[path = "common/two_users.rs"]
mod two_users;

use std::time::Duration;

use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::Error;
use posted::Records;
use two_users::*;

/// A's store: A alone in it, or beside B.
async fn store_of(users: usize) -> Fixture {
    let f = Fixture::new().await;
    if users == 1 {
        for table in [
            "outputs",
            "transactions",
            "output_baskets",
            "certificates",
            "users",
        ] {
            let sql = format!("DELETE FROM {table} WHERE user_id = {}", f.b);
            let sql = ::sqlx::query(::sqlx::AssertSqlSafe(sql));
            sql.execute(f.store.writer()).await.unwrap();
        }
    }
    let held: i64 = ::sqlx::query_scalar("SELECT COUNT(*) FROM users")
        .fetch_one(f.store.writer())
        .await
        .unwrap();
    assert_eq!(held, i64::try_from(users).unwrap());
    f
}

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
    for users in [1, 2] {
        for row in ["unsigned", "unprocessed"] {
            for (request, waits) in REQUESTS {
                let f = store_of(users).await;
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
                let coin = f.coin(f.a, &f.coin_a.0, 0).await;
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
                let case = format!("{users} user(s), {row}, {request}");
                if waits && (ended || coin != (false, Some(id)) || posts != 1) {
                    wrong.push(format!("{case}: ended {ended}, {coin:?}, {posts} posts"));
                }
                if ended && (coin != (true, None) || posts != 0) {
                    wrong.push(format!("{case}: ended, {coin:?}, {posts} posts"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// How a signed transaction differs from what its action holds.
const WAYS: [&str; 5] = [
    "its own",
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
    for users in [1, 2] {
        for road in ["store", "client"] {
            for way in WAYS {
                let f = store_of(users).await;
                let (made, own, _) = f.action_of_a().await;
                let mut inputs: Vec<_> = made
                    .inputs
                    .iter()
                    .map(|i| (i.source_txid.clone(), i.source_vout))
                    .collect();
                let coin = raw(None, 0xa2, 50_000);
                let row = f.tx(f.a, &coin, "completed", "a-coin", false).await;
                let (spent, spender) = if way == WAYS[2] {
                    let other = raw(Some(&coin.0), 0x72, 40_000);
                    let other = f.tx(f.a, &other, "unsigned", "a-other", true).await;
                    (true, Some(other))
                } else {
                    (false, None)
                };
                f.out(f.a, row, &coin.0, 50_000, !spent, spender).await;
                match way {
                    "its own" => {}
                    "a stranger's coin beside" => inputs.push(("5e".repeat(32), 0)),
                    "a held coin left out" => inputs = vec![(coin.0.clone(), 0)],
                    _ => inputs.push((coin.0.clone(), 0)),
                }
                let t = if way == "its own" {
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
                let case = format!("{users} user(s), {way}");
                let right = match &answer {
                    Ok(_) => way == "its own",
                    Err(Error::TransactionRefused(text)) => {
                        way != "its own"
                            && text.starts_with(
                                "The rawTx parameter must be the transaction of its action: ",
                            )
                            && f.rows().await == before
                    }
                    Err(_) => false,
                };
                if !right {
                    wrong.push(format!("{case}: {answer:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
