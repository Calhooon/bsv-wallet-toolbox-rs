//! What `internalizeAction` answers for a payment at each word it stands on,
//! whole, and what a host reads of it beside: a payer reads that the payment
//! is valid and held, on which word, and that nothing is left to do.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;

use bsv_rs::wallet::{InternalizeActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{ReceivedTake, ReceivedWord};
use common::{held, taken, Post, World, ORIGIN};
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
