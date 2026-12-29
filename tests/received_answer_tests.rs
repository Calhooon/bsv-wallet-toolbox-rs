//! What `internalizeAction` answers for a payment at each word it stands on,
//! whole, and what a host reads of it beside: a payer reads that the payment
//! is valid and held, on which word, and that nothing is left to do.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;

use bsv_rs::wallet::{ActionStatus, InternalizeActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{ReceivedTake, ReceivedWord, Wallet, WalletOptions};
use common::{held, services, taken, Post, World, ORIGIN};
use ReceivedWord::{Broadcaster, CheckedProof, NoBroadcaster, Node};

const BYTES: Post = Post::Takes(TakenBy::Broadcaster);
const NODE: Post = Post::Takes(TakenBy::Node);

/// The answer's statuses and its message.
async fn answer(w: &World, args: &InternalizeActionArgs) -> (String, String) {
    let answer = w
        .wallet
        .internalize_action(args.clone(), Some(ORIGIN))
        .await;
    let message = match &answer {
        Err(bsv_rs::Error::WalletReviewActions(refusal)) => refusal.message.clone(),
        _ => String::new(),
    };
    (common::read_answer(answer), message)
}

/// The held answer with `said` between the reference's sentence and the
/// broadcaster's own words.
fn held_answer(said: &str, words: &str) -> (String, String) {
    (
        "review [ServiceError] [Sending]".to_string(),
        format!(
            "Undelayed createAction or signAction results require review. \
             The payment is valid and held: {said}; the payer has nothing more to do. {words}"
        ),
    )
}

#[tokio::test]
async fn the_answer_says_the_payment_is_held_on_which_word_and_asks_nothing() {
    let accepted = || ("accepted".to_string(), String::new());
    let on_its_bytes = || {
        held_answer(
            "a broadcaster has received its bytes and no node has answered yet. \
             It is still being sent and will be counted once a node holds it",
            "arc: \"success []\"",
        )
    };

    // Held on a broadcaster's receipt alone, and presented again while held.
    let w = World::new(&[BYTES], &["unknown"]).await;
    for turn in ["first", "again"] {
        assert_eq!(answer(&w, &w.paid.unmined).await, on_its_bytes(), "{turn}");
        assert_eq!(w.seen().await, held(Broadcaster), "{turn}");
    }

    // Its action is listed as `sending`.
    let every = serde_json::from_value(serde_json::json!({ "labels": [] })).unwrap();
    let actions = w.wallet.list_actions(every, Some(ORIGIN)).await.unwrap();
    let states: Vec<_> = actions.actions.iter().map(|a| a.status).collect();
    assert_eq!(states, [ActionStatus::Sending]);

    // Mined, with its proof.
    assert_eq!(answer(&w, &w.paid.mined).await, accepted());
    assert_eq!(w.seen().await, taken(CheckedProof));

    // A node holds it.
    let w = World::new(&[NODE], &["unknown"]).await;
    for turn in ["first", "again"] {
        assert_eq!(answer(&w, &w.paid.unmined).await, accepted(), "{turn}");
        assert_eq!(w.seen().await, taken(Node), "{turn}");
    }

    // Nobody answered.
    let w = World::new(&[Post::Silent], &["unknown"]).await;
    let none = held_answer(
        "no broadcaster has answered for it yet. \
         It is still being sent and will be counted once a node holds it",
        "arc: \"error [no answer]\"",
    );
    assert_eq!(answer(&w, &w.paid.unmined).await, none);
    assert_eq!(w.seen().await, held(NoBroadcaster));

    // A host that waits for the proof.
    let w = World::asking(&[NODE], &["unknown"], ReceivedTake::CheckedProof).await;
    let waits = held_answer(
        "a node holds it. It will be counted once its proof is checked",
        "arc: \"success []\"",
    );
    assert_eq!(answer(&w, &w.paid.unmined).await, waits);
    assert_eq!(w.seen().await, held(Node));
}

/// Two wallets of one store, built with different values: the store keeps the
/// last, and the answer of each names the word the store takes it on.
#[tokio::test]
async fn the_answer_names_the_word_the_store_takes_it_on_whichever_wallet_answers() {
    use ReceivedTake::{CheckedProof as Proof, Node as ANode};
    let bytes = "a broadcaster has received its bytes and no node has answered yet. \
                 It is still being sent and will be counted once";
    let node = "a node holds it. It will be counted once";
    let proof = "its proof is checked";
    for (first, then, post, said) in [
        (ANode, Proof, BYTES, format!("{bytes} {proof}")),
        (Proof, ANode, BYTES, format!("{bytes} a node holds it")),
        (ANode, Proof, NODE, format!("{node} {proof}")),
    ] {
        let w = World::asking(&[post], &["unknown"], first).await;
        let options = WalletOptions {
            received_take: Some(then),
            ..Default::default()
        };
        let services = services(&w.paid, &[post], &["unknown"]);
        let _second =
            Wallet::with_options(Some(w.root.clone()), w.store().clone(), services, options)
                .await
                .unwrap();
        let words = "arc: \"success []\"";
        let answer = answer(&w, &w.paid.unmined).await;
        assert_eq!(answer, held_answer(&said, words), "{first:?} then {then:?}");
    }
}
