//! `abortAction` ends the send: once it answers yes, no pass of the monitor
//! posts the payment, whatever word its request read.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/one_wallet.rs"]
mod one_wallet;
#[path = "common/posted.rs"]
mod posted;
#[path = "common/roads.rs"]
mod roads;
#[path = "common/with_and_without.rs"]
mod with_and_without;

use std::time::Duration;
use with_and_without::{scenes, the_same_each_time};

use bsv_rs::wallet::AbortActionArgs;
use bsv_wallet_toolbox_rs::storage::*;
use one_wallet::*;
use posted::Records;

/// The wallet's payment of its coin, the row and the request in these words.
async fn payment(f: &Fixture, row: &str, request: &str) -> (Tx, i64) {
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
    (t, id)
}

/// Every pass the monitor makes, over rows days old.
async fn passes(f: &Fixture) {
    let s = &f.store;
    for _ in 0..2 {
        for table in ["transactions", "proven_tx_reqs"] {
            let old = chrono::Utc::now() - chrono::Duration::days(2);
            let sql = format!("UPDATE {table} SET created_at = ?1, updated_at = ?1");
            ::sqlx::query(::sqlx::AssertSqlSafe(sql))
                .bind(old)
                .execute(s.writer())
                .await
                .unwrap();
        }
        s.synchronize_transaction_statuses().await.unwrap();
        s.send_waiting_transactions(Duration::ZERO).await.unwrap();
        s.abort_abandoned(Duration::ZERO).await.unwrap();
        s.un_fail().await.unwrap();
        MonitorStorage::review_status(s).await.unwrap();
    }
}

const REQUESTS: [&str; 14] = [
    "unsent",
    "sending",
    "unprocessed",
    "nosend",
    "nonfinal",
    "pending",
    "inProgress",
    "unknown",
    "unmined",
    "callback",
    "unconfirmed",
    "unfail",
    "invalid",
    "doubleSpend",
];

/// The pair (`unprocessed`, `unsent`) is a payment that waits to be sent, as
/// a sync can bring it. This crate's own delayed broadcast is (`sending`,
/// `unsent`).
#[tokio::test]
async fn an_aborted_payment_is_never_posted() {
    never_posted_once_aborted("store").await;
}

/// The same histories, the abort called over the storage client.
#[tokio::test]
async fn a_payment_aborted_over_the_client_is_never_posted() {
    never_posted_once_aborted("client").await;
}

async fn never_posted_once_aborted(road: &str) {
    let mut wrong = Vec::new();
    let mut aborted = Vec::new();
    for row in ["unprocessed", "sending", "nosend", "nonfinal", "unsigned"] {
        for request in REQUESTS {
            let f = Fixture::new().await;
            with_and_without::on(f.store.writer()).await;
            let services = Records::new();
            f.store.set_services(services.clone());
            let (t, id) = payment(&f, row, request).await;
            let args = AbortActionArgs {
                reference: "a-payment".into(),
            };
            let road = roads::road(&f, road).await;
            let answer = road.storage.abort_action(&road.auth, args).await;
            with_and_without::heard(&answer);
            if answer.is_err() {
                continue;
            }
            aborted.push((row, request));
            let word = f.request(&t.0).await.0;
            passes(&f).await;
            let posts = services.take().len();
            let now = (f.word(id).await, f.coin(&f.coin_a.0).await);
            if posts > 0 || now != ("failed".into(), (true, None)) {
                wrong.push(format!(
                    "{row}, {request}: the request {word} after the abort; {posts} posts, {now:?}"
                ));
            }
        }
    }
    println!("{} pairs aborted: {aborted:?}", aborted.len());
    assert!(aborted.contains(&("unprocessed", "unsent")));
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A signed payment the monitor is to send is not abandoned: the pass that
/// ages out old actions leaves it and its coin, and it is sent. An old
/// action with nothing to send is ended as before.
#[tokio::test]
async fn a_payment_waiting_to_be_sent_is_not_abandoned() {
    for (request, sent) in [("unsent", true), ("sending", true), ("unprocessed", false)] {
        let f = Fixture::new().await;
        with_and_without::on(f.store.writer()).await;
        let services = Records::new();
        f.store.set_services(services.clone());
        let (_, id) = payment(&f, "unprocessed", request).await;
        f.store.abort_abandoned(Duration::ZERO).await.unwrap();
        let after = (f.word(id).await, f.coin(&f.coin_a.0).await);
        f.store
            .send_waiting_transactions(Duration::ZERO)
            .await
            .unwrap();
        let posts = services.take().len();
        println!("{request}: {after:?}, {posts} posts");
        if sent {
            assert_eq!(after, ("unprocessed".into(), (false, Some(id))));
        } else {
            assert_eq!(after, ("failed".into(), (true, None)));
        }
        assert_eq!(posts, usize::from(sent), "{request}");
    }
}

/// THE RECORD OF WHAT EACH SERVICE SAID IS NO GROUND OF THE ABORT (#1094):
/// every scene here, with it, without it and with one that says all.
#[test]
fn the_abort_answers_the_same_with_and_without_the_record() {
    the_same_each_time(
        include_str!("abort_ends_the_send_tests.rs"),
        scenes![
            an_aborted_payment_is_never_posted,
            a_payment_aborted_over_the_client_is_never_posted,
            a_payment_waiting_to_be_sent_is_not_abandoned
        ],
    );
}
