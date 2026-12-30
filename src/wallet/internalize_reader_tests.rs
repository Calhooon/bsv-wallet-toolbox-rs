//! `internalizeAction` at the wallet beside the storage answer it reads: the
//! call answers `accepted` for what `StorageInternalizeActionResult::answer`
//! reads as taken and refuses everything else, over a local store and over a
//! remote one. One reader, so a host on the storage trait and a host on the
//! wallet hear the same.

use super::busy_door_tests::a_received_payment;
use super::named_input_tests::ORIGINATOR;
use super::remote_refusal_tests::Remote;
use crate::storage::{ReceivedAnswer, StorageInternalizeActionResult};
use bsv_rs::wallet::{
    ReviewActionResultStatus as Review, ReviewActionsRefusal, SendWithResultStatus as Send,
    WalletInterface,
};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

const HELD: &str = "The payment is valid and held";

/// What the wallet answers.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Says {
    Accepted,
    /// One send result `sending` for the payment, its review this one;
    /// `told`, the message says that it is valid and held.
    Held {
        status: Review,
        told: bool,
    },
    /// One send result `failed` for the payment, its review this one.
    Failed(Review),
}

/// The two fields a store answers, `txid` the payment's, and what the wallet
/// says of them.
fn cases(txid: &str) -> Vec<(Value, Value, Says)> {
    let (other, rival) = ("bb".repeat(32), "cc".repeat(32));
    let send = |status: &str| json!({"txid": txid, "status": status});
    let review = |status: &str| json!({"txid": txid, "status": status});
    let beside = json!({"txid": txid, "status": "doubleSpend", "competingTxs": [rival]});
    let held = |status| Says::Held { status, told: true };
    let unread = |status| Says::Held {
        status,
        told: false,
    };
    let null = Value::Null;
    vec![
        // What a store of this crate, or the reference's, answers.
        (null.clone(), null.clone(), Says::Accepted),
        (json!([]), json!([]), Says::Accepted),
        (json!([send("unproven")]), null.clone(), Says::Accepted),
        (
            json!([send("unproven")]),
            json!([review("success")]),
            Says::Accepted,
        ),
        (
            json!([send("sending")]),
            json!([review("serviceError")]),
            held(Review::ServiceError),
        ),
        (
            json!([send("sending")]),
            json!([review("invalidTx")]),
            held(Review::InvalidTx),
        ),
        (
            json!([send("sending")]),
            json!([beside]),
            held(Review::DoubleSpend),
        ),
        (
            json!([send("failed")]),
            json!([beside]),
            Says::Failed(Review::DoubleSpend),
        ),
        (
            json!([send("failed")]),
            json!([review("invalidTx")]),
            Says::Failed(Review::InvalidTx),
        ),
        // What the call cannot read as a take.
        (
            json!([send("mined")]),
            null.clone(),
            unread(Review::ServiceError),
        ),
        (
            json!([send("mined")]),
            json!([review("success")]),
            unread(Review::Success),
        ),
        (
            json!([{"txid": other, "status": "unproven"}]),
            null.clone(),
            unread(Review::ServiceError),
        ),
        (
            null.clone(),
            json!([review("serviceError")]),
            unread(Review::ServiceError),
        ),
        (
            json!([]),
            json!([review("invalidTx")]),
            unread(Review::InvalidTx),
        ),
        (
            json!([send("unproven"), send("unproven")]),
            null.clone(),
            unread(Review::ServiceError),
        ),
        (
            json!([send("unproven")]),
            json!([beside]),
            unread(Review::DoubleSpend),
        ),
        // `sending` is said of another transaction, not of the payment.
        (
            json!([{"txid": other, "status": "sending"}]),
            json!([review("serviceError")]),
            unread(Review::ServiceError),
        ),
        (
            json!([send("unproven"), {"txid": other, "status": "sending"}]),
            json!([review("serviceError")]),
            unread(Review::ServiceError),
        ),
    ]
}

/// What a refusal says, its send results and reviews those of `txid`.
fn said(refusal: &ReviewActionsRefusal, txid: &str) -> Result<Says, String> {
    let ([send], [review]) = (
        &refusal.send_with_results[..],
        &refusal.review_action_results[..],
    ) else {
        return Err(format!("not one of each: {refusal:?}"));
    };
    let named = review.txid.map(|t| t.to_string());
    if send.txid != txid || named.as_deref() != Some(txid) {
        return Err(format!("not of the payment: {refusal:?}"));
    }
    let told = refusal.message.contains(HELD);
    match send.status {
        Send::Sending => Ok(Says::Held {
            status: review.status,
            told,
        }),
        Send::Failed if !told => Ok(Says::Failed(review.status)),
        _ => Err(format!("neither held nor failed: {refusal:?}")),
    }
}

fn read(answer: bsv_rs::Result<()>, txid: &str) -> Result<Says, String> {
    match answer {
        Ok(()) => Ok(Says::Accepted),
        Err(bsv_rs::Error::WalletReviewActions(refusal)) => said(&refusal, txid),
        Err(other) => Err(format!("{other:?}")),
    }
}

#[tokio::test]
async fn the_wallet_reads_a_stores_answer_as_the_storage_call_does() {
    let remote = Remote::new().await;
    let local = &remote.scene.wallet;
    let (args, txid) = a_received_payment(local);
    let fields = Arc::new(Mutex::new((Value::Null, Value::Null)));
    let answered = Arc::clone(&fields);
    let change = move |result: &mut Value| {
        let (sends, reviews) = answered.lock().unwrap().clone();
        result["sendWithResults"] = sends;
        result["notDelayedResults"] = reviews;
    };
    *remote.server.internalized.lock().unwrap() = Some(Box::new(change));

    let mut wrong = Vec::new();
    for (sends, reviews, says) in cases(&txid) {
        let result: StorageInternalizeActionResult = serde_json::from_value(json!({
            "accepted": true, "isMerge": false, "txid": txid, "satoshis": 1,
            "sendWithResults": sends, "notDelayedResults": reviews,
        }))
        .unwrap();
        let kind = match (result.answer(), says) {
            (ReceivedAnswer::Taken, Says::Accepted) => true,
            (ReceivedAnswer::Held { status, .. }, Says::Held { status: s, .. })
            | (ReceivedAnswer::Failed { status, .. }, Says::Failed(s)) => {
                format!("{status:?}") == format!("{s:?}")
            }
            _ => false,
        };
        assert!(kind, "{says:?} is not what the call reads: {result:?}");

        let over_local = read(local.refuse_unless_taken(&result).await, &txid);
        *fields.lock().unwrap() = (sends.clone(), reviews.clone());
        let answer = remote
            .wallet
            .internalize_action(args.clone(), Some(ORIGINATOR));
        let over_remote = read(answer.await.map(|_| ()), &txid);
        for (over, answer) in [("local", over_local), ("remote", over_remote)] {
            if answer != Ok(says) {
                wrong.push(format!(
                    "{over}, {sends} {reviews}: {answer:?}, not {says:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Each answer in which a store says `failed` of the payment, and the refusal
/// as the wallet raised it before the storage call was there to read it:
/// what each is, the two fields, and the refusal whole ([`written`]).
/// `{txid}` stands for the id of the payment.
fn failed_answers() -> Vec<(String, Value, Value, String)> {
    serde_json::from_str(include_str!(
        "../../tests/vectors/received_failed_refusals.json"
    ))
    .unwrap()
}

fn written(answer: bsv_rs::Result<()>, txid: &str) -> String {
    format!("{answer:?}").replace(txid, "{txid}")
}

/// A payment its store answered `failed` is refused with that store's results
/// and reviews as given, whatever the review says and however many it names,
/// over a local store and a remote one.
#[tokio::test]
async fn the_refusal_of_a_failed_payment_carries_the_stores_word_as_given() {
    let remote = Remote::new().await;
    let (args, txid) = a_received_payment(&remote.scene.wallet);
    let fields = Arc::new(Mutex::new((Value::Null, Value::Null)));
    let answered = Arc::clone(&fields);
    let change = move |result: &mut Value| {
        let (sends, reviews) = answered.lock().unwrap().clone();
        result["sendWithResults"] = sends;
        result["notDelayedResults"] = reviews;
    };
    *remote.server.internalized.lock().unwrap() = Some(Box::new(change));

    let mut wrong = Vec::new();
    for (what, sends, reviews, refusal) in failed_answers() {
        let of_the_payment = |fields: Value| -> Value {
            let text = fields.to_string().replace("{txid}", &txid);
            serde_json::from_str(&text).unwrap()
        };
        let (sends, reviews) = (of_the_payment(sends), of_the_payment(reviews));
        *fields.lock().unwrap() = (sends.clone(), reviews.clone());
        let answer = remote
            .wallet
            .internalize_action(args.clone(), Some(ORIGINATOR));
        let over_remote = written(answer.await.map(|_| ()), &txid);
        let result: StorageInternalizeActionResult = serde_json::from_value(json!({
            "accepted": true, "isMerge": false, "txid": txid, "satoshis": 1,
            "sendWithResults": sends, "notDelayedResults": reviews,
        }))
        .unwrap();
        let local = &remote.scene.wallet;
        let over_local = written(local.refuse_unless_taken(&result).await, &txid);
        println!("{what}: {over_remote}");
        for (over, answer) in [("local", over_local), ("remote", over_remote)] {
            if answer != refusal {
                wrong.push(format!("{what}, {over}: {answer}\nnot {refusal}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
