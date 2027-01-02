//! What each door of the store that asks whether a payment is alive answers
//! where the question cannot be settled: no status source answers, or one has
//! the payment beside a stored rival for whose root no header service answers.
//! An error is read by its type, the first word of its Debug; its text is for
//! a log. Beside each answer, the tables the call wrote.
//! The words of a reading: `common/coins_back.rs`.
#![cfg(feature = "sqlite")]

#[path = "common/coins_back.rs"]
mod coins_back;
#[path = "common/received_spend.rs"]
mod common;

use std::collections::BTreeMap;
use std::fmt::Debug;

use bsv_wallet_toolbox_rs::{Error, Result};
use coins_back::*;
use sqlx::Row;

/// Every public door that reaches the check.
#[derive(Clone, Copy, Debug)]
enum Door {
    Payment,
    Chain,
    ChainListed,
    ChainFrom,
    ChainJudged,
    Raise,
}

const DOORS: [Door; 6] = [
    Door::Payment,
    Door::Chain,
    Door::ChainListed,
    Door::ChainFrom,
    Door::ChainJudged,
    Door::Raise,
];

/// The text of the error, whichever service did not answer.
const UNSETTLED: &str = "Service error: whether P is alive could not be settled \
    (a status or a header service did not answer, or the store lacks its bytes): \
    nothing retired, ask again";

/// A chain's report where a source has its root and that word waits.
const HELD: &str = "Held, executed false, failed 0, [\"a status source holds it, and its word \
    cannot be applied: a real run notes why in the request's history\"]";

/// P spends A and B and every broadcaster refused it; X, in the store with a
/// proof nobody checked, spends A, and no header service answers for X's root.
async fn scene() -> Scene {
    let mut s = Scene::with(&["A", "B"]).await;
    s.net.answers_any(Word::Refuses);
    s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
    let x = s.stranger("X", "A");
    let height = s.net.mines(&x);
    s.stored_unchecked("X", &x, height, "A").await;
    s.net.root_of(&x.id(), Root::NoAnswer);
    s
}

/// An error's type and text, or the answer `read` makes of a value.
fn told<T: Debug>(s: &Scene, answer: Result<T>, read: impl Fn(T) -> String) -> String {
    match answer {
        Ok(value) => read(value),
        Err(e) => {
            let debug = format!("{e:?}");
            let kind = debug.split(|c: char| !c.is_alphanumeric()).next();
            format!("{}, {}", kind.unwrap(), s.in_names(&e.to_string()))
        }
    }
}

async fn asks(s: &Scene, door: Door) -> String {
    let (store, net, p) = (&s.store, &s.net, s.txid("P"));
    let report = match door {
        Door::Payment => {
            let done = store.retire_undeliverable_txid(net, &p, "invalid").await;
            return told(s, done, |outcome| format!("{outcome:?}"));
        }
        Door::Raise => {
            let done = store.raise_if_held(net, &p).await;
            return told(s, done, |raised| format!("raised: {raised}"));
        }
        Door::Chain => store.retire_poisoned_chain(net, &p, "invalid", true).await,
        Door::ChainListed => store.retire_poisoned_chain(net, &p, "invalid", false).await,
        Door::ChainFrom => {
            let from = store.retire_poisoned_chain_from(net, &p, "invalid", true, 30);
            from.await
        }
        Door::ChainJudged => store.retire_judged_chain(net, &p, "invalid", &[]).await,
    };
    told(s, report, |report| {
        let left: Vec<&str> = report.left.iter().map(|tx| tx.why.as_str()).collect();
        let (outcome, executed, failed) = (report.outcome, report.executed, report.failed);
        format!("{outcome:?}, executed {executed}, failed {failed}, {left:?}")
    })
}

/// Every row of every table, each column as SQLite writes it.
async fn tables(s: &Scene) -> BTreeMap<String, Vec<String>> {
    let pool = s.store.pool();
    let names = "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name";
    let names: Vec<String> = sqlx::query_scalar(names).fetch_all(pool).await.unwrap();
    let mut all = BTreeMap::new();
    for name in names {
        let columns = sqlx::query_scalar("SELECT name FROM pragma_table_info(?)").bind(&name);
        let columns: Vec<String> = columns.fetch_all(pool).await.unwrap();
        let quoted: Vec<String> = columns.iter().map(|c| format!("quote(\"{c}\")")).collect();
        let rows = format!("SELECT {} AS r FROM \"{name}\"", quoted.join(" || ',' || "));
        let rows = sqlx::query(sqlx::AssertSqlSafe(rows)).fetch_all(pool).await;
        let rows = rows.unwrap();
        all.insert(name, rows.iter().map(|row| row.get("r")).collect());
    }
    all
}

/// The answer of each door over a scene of its own, and what it wrote.
async fn each_door(status_source_answers: bool) -> Vec<(Door, String, Vec<String>)> {
    let mut all = Vec::new();
    for door in DOORS {
        let s = scene().await;
        if status_source_answers {
            s.net.knows(&s.txid("P"), s.bytes("P").await);
        } else {
            s.net.down(true);
        }
        let before = tables(&s).await;
        let answer = asks(&s, door).await;
        let mut after = tables(&s).await;
        after.retain(|name, rows| before[name] != *rows);
        let written = after.into_keys().collect();
        s.forget_who_was_asked();
        s.reads(
            &format!("{door:?} could not look"),
            "A: held by X
            B: held by P
            P sending/unsent, outputs free
            X unproven/no request, outputs none
            balance 7962
            asked: nobody",
        )
        .await;
        all.push((door, answer, written));
    }
    all
}

/// The type of the error for a question nobody could settle.
const TYPE: &str = "RetireUnsettled";

/// No status source answers: every door says so by the type of its error, and
/// no row of the store moves.
#[tokio::test]
async fn every_door_says_by_type_that_no_status_source_answered() {
    for (door, answer, written) in each_door(false).await {
        assert_eq!(answer, format!("{TYPE}, {UNSETTLED}"), "{door:?}");
        assert!(written.is_empty(), "{door:?} wrote {written:?}");
    }
}

/// A status source has the payment and no header service answers for the
/// rival's root. The retire of the payment says so by the type of its error; a
/// chain's answers the outcome `Held`, with why its root is left, and the
/// raise that it raised nothing. A call that is no listing notes why on the
/// payment's request, and writes nothing else.
#[tokio::test]
async fn every_door_says_by_type_that_no_header_service_answered() {
    for (door, answer, written) in each_door(true).await {
        let expected = match door {
            Door::Payment => format!("{TYPE}, {UNSETTLED}"),
            Door::Raise => "raised: false".to_string(),
            _ => HELD.to_string(),
        };
        assert_eq!(answer, expected, "{door:?}");
        let noted: &[&str] = match door {
            Door::ChainListed => &[],
            _ => &["proven_tx_reqs"],
        };
        assert_eq!(written, noted, "{door:?}");
    }
}

/// What a host matches on: the variant names the payment, and a fault of the
/// store is another. A wallet's caller reads a fault of the services.
#[tokio::test]
async fn a_host_matches_on_the_type_and_reads_the_payment_from_it() {
    let s = scene().await;
    s.net.down(true);
    let p = s.txid("P");
    let waits = s.store.retire_undeliverable_txid(&s.net, &p, "invalid");
    let error = waits.await.unwrap_err();
    assert!(matches!(&error, Error::RetireUnsettled { txid, .. } if *txid == p));
    let text = error.to_string();
    match bsv_rs::Error::from(error) {
        bsv_rs::Error::WalletFault(fault) => {
            assert_eq!(fault.family, bsv_rs::WalletFaultFamily::Service);
            assert_eq!(fault.message, text);
        }
        other => panic!("{other:?}"),
    }
    s.store.pool().close().await;
    let fault = s.store.retire_undeliverable_txid(&s.net, &p, "invalid");
    let fault = fault.await.unwrap_err();
    assert!(!matches!(fault, Error::RetireUnsettled { .. }), "{fault:?}");
}
