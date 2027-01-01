//! A host retires a payment that a status source has, beside a stored rival
//! whose proof this store has not checked: whether the payment is beaten hangs
//! on the rival's root, and a header service that does not answer for it says
//! neither. Such a retire ends nothing and says so; asked again once the header
//! service answers, it ends the payment where the root stands and leaves it
//! alive where it does not. The words of a reading: `common/coins_back.rs`.
#![cfg(feature = "sqlite")]

#[path = "common/coins_back.rs"]
mod coins_back;
#[path = "common/received_spend.rs"]
mod common;

use coins_back::*;

/// What the retire answers while no header service answers for X's root.
const COULD_NOT_LOOK: &str = "Service error: whether P is alive could not be settled \
    (a status or a header service did not answer, or the store lacks its bytes): \
    nothing retired, ask again";

/// P spends A and B and every broadcaster refused it, a status source has it
/// all the same, and X, in the store with a proof nobody checked, spends A. No
/// header service answers for X's root, and a host retires P.
async fn retired_while_no_header_answers() -> Scene {
    let mut s = Scene::with(&["A", "B"]).await;
    s.net.answers_any(Word::Refuses);
    s.pay("P", &["A", "B"], 12_000, Made::Posted).await;
    let x = s.stranger("X", "A");
    let height = s.net.mines(&x);
    s.stored_unchecked("X", &x, height, "A").await;
    s.net.root_of(&x.id(), Root::NoAnswer);
    s.net.knows(&s.txid("P"), s.bytes("P").await);
    s.forget_who_was_asked();
    assert_eq!(s.host_retires("P").await, COULD_NOT_LOOK);
    s.reads(
        "the retire could not look",
        "A: held by X
        B: held by P
        P sending/unsent, outputs free
        X unproven/no request, outputs none
        balance 7962
        asked: root X x1, status P x1",
    )
    .await;
    s
}

/// Asked again while still no header service answers, the retire ends nothing
/// again.
#[tokio::test]
async fn a_retire_ends_nothing_while_no_header_answers_for_the_rival() {
    let s = retired_while_no_header_answers().await;
    assert_eq!(s.host_retires("P").await, COULD_NOT_LOOK);
    s.reads(
        "the retire could not look, twice",
        "A: held by X
        B: held by P
        P sending/unsent, outputs free
        X unproven/no request, outputs none
        balance 7962
        asked: root X x1, status P x1",
    )
    .await;
}

/// The header service answers that X's root stands: P is beaten, and the retire
/// ends it whatever the status source says.
#[tokio::test]
async fn the_retire_asked_again_ends_the_payment_once_the_rivals_root_stands() {
    let s = retired_while_no_header_answers().await;
    s.net.root_of(&s.txid("X"), Root::Stands);
    assert_eq!(
        s.host_retires("P").await,
        "Retired { restored: 0, kept: 1 }"
    );
    s.reads(
        "P is retired",
        "A: held by X
        B: held by P (unknown)
        P failed/invalid, outputs closed
        X unproven/no request, outputs none
        balance 0
        asked: root X x1, status P x1",
    )
    .await;
}

/// The header service answers that X's root does not stand: the status source's
/// word is taken, and P is alive.
#[tokio::test]
async fn the_retire_asked_again_finds_the_payment_alive_once_the_rivals_root_is_refuted() {
    let s = retired_while_no_header_answers().await;
    s.net.root_of(&s.txid("X"), Root::Gone);
    assert_eq!(s.host_retires("P").await, "Alive");
    s.reads(
        "P is alive",
        "A: held by X
        B: held by P
        P unproven/unmined, outputs free
        X unproven/no request, outputs none
        balance 7962
        asked: root X x1, status P x1",
    )
    .await;
}
