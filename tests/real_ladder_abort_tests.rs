//! `abortAction` after a post through the REAL LADDER (#1021): the crate's
//! own `Services` with its real provider types, each at its production
//! address, answered in the process by a table of recorded answers
//! (`LoopbackTable`: no socket, nothing leaves this host). Every row runs in
//! the mode with Arcade and in the classic one, and in both ways a post
//! walks the rungs.
//!
//! The ladder, its recorded answers and the payment: `common/real_ladder.rs`.

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/internalize_payment.rs"]
mod common;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/real_ladder.rs"]
mod real_ladder;
#[path = "common/sendwith_seed.rs"]
mod seed;
#[path = "common/with_and_without.rs"]
mod with_and_without;

use real_ladder::*;
use with_and_without::{scenes, the_same_each_time};

/// ROW (a): the first rung refuses and both explorers relay their node's
/// refusal, whatever its reason. After that one post alone, by the create
/// door or by the monitor, the abort is granted and the coin is free.
#[tokio::test]
async fn a_payment_every_rung_refuses_is_aborted_after_one_post() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        for refusal in [Says::Refuses, Says::MissingInputs, Says::ScriptFails] {
            for by_the_door in [true, false] {
                let p = payment(ladder, !by_the_door, &|_| refusal).await;
                if !by_the_door {
                    p.posted(ladder, &|_| refusal).await;
                }
                let record = p.record().await;
                let answer = p.abort().await;
                if answer != FREED {
                    wrong.push(format!(
                        "{ladder:?} {refusal:?} by the door {by_the_door}: {answer:?} {record}"
                    ));
                }
            }
        }
    }
    all_as_told(&wrong);
}

/// ROW (b): one rung does not answer, each in turn: held. A later post
/// alone that every rung answers with a refusal: granted.
#[tokio::test]
async fn a_silent_rung_holds_until_every_rung_refuses_a_later_post() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        for silent in 0..ladder.0.rungs().len() {
            let p = payment(ladder, true, &|_| Says::Silent).await;
            let one = |place| [Says::Refuses, Says::Silent][usize::from(place == silent)];
            p.posted(ladder, &one).await;
            let held = p.abort().await;
            p.posted(ladder, &|_| Says::Refuses).await;
            let record = p.record().await;
            let answers = (held, p.abort().await);
            if answers != (HELD, FREED) {
                wrong.push(format!(
                    "{ladder:?} rung {silent} silent: {answers:?} {record}"
                ));
            }
        }
    }
    all_as_told(&wrong);
}

/// ROW (c): any one rung takes it, or has it already, and the others
/// refuse: the abort is refused.
#[tokio::test]
async fn a_payment_any_rung_took_is_not_aborted() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        for taker in 0..ladder.0.rungs().len() {
            for word in [Says::Takes, Says::Has] {
                let p = payment(ladder, true, &|_| Says::Silent).await;
                let one = |place| [Says::Refuses, word][usize::from(place == taker)];
                p.posted(ladder, &one).await;
                let answer = p.abort().await;
                if answer != HELD {
                    wrong.push(format!("{ladder:?} rung {taker} {word:?}: {answer:?}"));
                }
            }
        }
    }
    all_as_told(&wrong);
}

/// ROW (d): the first rung answers a double-spend word, by which it keeps
/// the transaction contending, and the explorers refuse: held.
#[tokio::test]
async fn a_double_spend_word_of_the_first_rung_holds() {
    let mut wrong = Vec::new();
    for ladder in LADDERS {
        let p = payment(ladder, true, &|_| Says::Silent).await;
        let first = |place| [Says::Refuses, Says::DoubleSpend][usize::from(place == 0)];
        p.posted(ladder, &first).await;
        let record = p.record().await;
        let answer = p.abort().await;
        if answer != HELD {
            wrong.push(format!("{ladder:?}: {answer:?} {record}"));
        }
    }
    all_as_told(&wrong);
}

/// THE RECORD OF WHAT EACH SERVICE SAID IS NO GROUND OF THE ABORT (#1094):
/// every scene here, with it, without it and with one that says all.
#[test]
fn the_abort_answers_the_same_with_and_without_the_record() {
    the_same_each_time(
        include_str!("real_ladder_abort_tests.rs"),
        scenes![
            a_payment_every_rung_refuses_is_aborted_after_one_post,
            a_silent_rung_holds_until_every_rung_refuses_a_later_post,
            a_payment_any_rung_took_is_not_aborted,
            a_double_spend_word_of_the_first_rung_holds
        ],
    );
}
