//! A received payment that is held, presented again: the door asks the status
//! sources about it by its id, once in five seconds, and posts nothing. The
//! posts are the send-waiting pass's. Every test counts what the broadcaster
//! and the status source received.

#![cfg(feature = "sqlite")]

#[path = "common/received_word.rs"]
mod common;

use std::time::{Duration, Instant};

use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::ReceivedWord::{Broadcaster, CheckedProof, NoBroadcaster, Node};
use common::{held, taken, Post, World};

const BYTES: Post = Post::Takes(TakenBy::Broadcaster);
const NODE: Post = Post::Takes(TakenBy::Node);

/// How long the answer to one ask is used again.
const DOOR_WAIT: Duration = Duration::from_secs(5);

/// The payment presented and held; what was received by then.
async fn held_world(post: Post, statuses: &[&str]) -> (World, usize, usize) {
    // A broadcaster that would take it on a node's word at any second post.
    let w = World::new(&[post, NODE], statuses).await;
    assert_eq!(w.presented().await, "held", "{post:?}");
    let (posts, reads) = (w.posts(), w.reads());
    assert_eq!((posts, reads), (1, 0), "{post:?}");
    (w, posts, reads)
}

/// No source knows it: held each time, and no post.
#[tokio::test]
async fn presented_again_and_not_known_it_is_held_and_posted_to_nobody() {
    for (post, word) in [(BYTES, Broadcaster), (Post::Silent, NoBroadcaster)] {
        let (w, posts, reads) = held_world(post, &["unknown"]).await;
        for turn in 1..=5 {
            assert_eq!(w.presented().await, "held", "{post:?} {turn}");
            assert_eq!(w.seen().await, held(word), "{post:?} {turn}");
        }
        println!("{post:?}: posts {} asks {}", w.posts() - posts, w.reads());
        assert_eq!(w.posts() - posts, 0, "{post:?}");
        assert_eq!(w.reads() - reads, 1, "{post:?}");
        assert_eq!(w.words().await, ("sending".into(), "unsent".into()));
    }
}

/// A source holds it: that call lifts and counts it, with no post.
#[tokio::test]
async fn presented_again_and_known_it_is_taken_by_that_call_with_no_post() {
    for status in ["known", "mined"] {
        for post in [BYTES, Post::Silent] {
            let (w, posts, reads) = held_world(post, &[status]).await;
            assert_eq!(w.presented().await, "accepted", "{post:?} {status}");
            assert_eq!(w.seen().await, taken(Node), "{post:?} {status}");
            assert_eq!(w.words().await, ("unproven".into(), "unmined".into()));
            assert_eq!(w.presented().await, "accepted", "{post:?} {status}");
            println!("{post:?}: posts {} asks {}", w.posts() - posts, w.reads());
            assert_eq!((w.posts() - posts, w.reads() - reads), (0, 1));
        }
    }
}

/// With its checked proof it is proven by that call: no post and no ask.
#[tokio::test]
async fn presented_again_with_its_proof_it_is_proven_with_no_post_and_no_ask() {
    let (w, posts, reads) = held_world(BYTES, &["unknown"]).await;
    assert_eq!(w.presented_mined().await, "accepted");
    assert_eq!(w.seen().await, taken(CheckedProof));
    println!("posts {} asks {}", w.posts() - posts, w.reads());
    assert_eq!((w.posts() - posts, w.reads() - reads), (0, 0));
}

/// A hundred repeats inside the door's wait are one read of the sources; one
/// after it asks again, and is taken where a node has it by then.
#[tokio::test]
async fn a_hundred_repeats_in_five_seconds_are_one_ask_and_the_next_asks_again() {
    let (w, posts, reads) = held_world(BYTES, &["unknown", "known"]).await;
    let first = Instant::now();
    for turn in 1..=100 {
        assert_eq!(w.presented().await, "held", "{turn}");
    }
    let took = first.elapsed();
    println!("100 repeats in {took:?}: asks {}", w.reads() - reads);
    assert!(
        took < DOOR_WAIT,
        "the repeats are inside the wait: {took:?}"
    );
    assert_eq!((w.posts() - posts, w.reads() - reads), (0, 1));

    tokio::time::sleep(DOOR_WAIT).await;
    assert_eq!(w.presented().await, "accepted");
    assert_eq!(w.seen().await, taken(Node));
    assert_eq!((w.posts() - posts, w.reads() - reads), (0, 2));
}

/// The same of repeats at once: they wait for the one ask and use its answer.
#[tokio::test]
async fn repeats_at_once_are_one_ask() {
    let (w, posts, reads) = held_world(BYTES, &["unknown"]).await;
    let answers = futures::future::join_all((0..20).map(|_| w.presented())).await;
    assert!(answers.iter().all(|a| *a == "held"), "{answers:?}");
    assert_eq!((w.posts() - posts, w.reads() - reads), (0, 1));

    let (w, posts, reads) = held_world(BYTES, &["known"]).await;
    let answers = futures::future::join_all((0..20).map(|_| w.presented())).await;
    assert!(answers.iter().all(|a| *a == "accepted"), "{answers:?}");
    assert_eq!(w.seen().await, taken(Node));
    assert_eq!((w.posts() - posts, w.reads() - reads), (0, 1));
}

/// The post of a held payment is the send-waiting pass's, at its own pace,
/// whatever was presented meanwhile.
#[tokio::test]
async fn the_send_waiting_pass_still_offers_a_held_payment_presented_again() {
    let (w, posts, _) = held_world(BYTES, &["unknown"]).await;
    assert_eq!(w.presented().await, "held");
    assert_eq!(w.posts() - posts, 0);
    w.after(120).await;
    w.pass().await;
    assert_eq!(w.posts() - posts, 1, "the pass's own post");
    assert_eq!(w.seen().await, taken(Node));
}
