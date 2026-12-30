//! A PAYMENT WITH A PROOF NEEDS NOTHING OF WHAT IT WAS BUILT ON, whoever
//! carried the bytes: C stands on the ended P (`common/ended_parent.rs`), C is
//! mined, and the store holds its checked proof. What is built on C is made,
//! signed and posted on every road, and no bundle that leaves carries P,
//! whether the caller's `inputBEEF` or the bundle the action was made with
//! was written while C had no proof.
//!
//! A row is `road: answer | the actions and the coins they hold | calls`.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/ended_parent.rs"]
mod ended_parent;
#[path = "common/ended_parent_roads.rs"]
mod roads;
#[path = "common/standing.rs"]
mod standing;

use ended_parent::*;
use roads::*;

/// The kept coin of C, named beside a bundle that carries C over P.
const NAMED: &str = "
    kept noSend: SIGNED BYTES of T1, a BEEF of C+T1 | T1 nosend/nosend holds C.1 | no call
    - sendWith: no bytes, sendWith sending | T1 sending/unsent holds C.1 | no call
    - send pass: sent [unproven] | T1 unproven/unmined holds C.1 | post_beef 1
    - send pass: nothing due | T1 unproven/unmined holds C.1 | no call
    - review: {review} | T1 unproven/unmined holds C.1 | no call
    - age-out: aged out | T1 unproven/unmined holds C.1 | no call
    - abort: {taken} | T1 unproven/unmined holds C.1 | no call
    kept unsigned noSend: an unsigned template | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: SIGNED BYTES, a BEEF of C+G+T1 | T1 nosend/nosend holds C.1 C.2 G.0 | no call
    - abort: granted | T1 failed/invalid holds nothing | no call
    kept: SIGNED BYTES of T1, a BEEF of C+T1, sendWith unproven | T1 unproven/unmined holds C.1 | post_beef 1
    - abort: {taken} | T1 unproven/unmined holds C.1 | no call
    kept unsigned: an unsigned template | T1 unsigned/none holds C.1 C.2 G.0 | no call
    - sign: SIGNED BYTES, a BEEF of C+G+T1, sendWith unproven | T1 unproven/unmined holds C.1 C.2 G.0 | post_beef 1
    - abort: {taken} | T1 unproven/unmined holds C.1 C.2 G.0 | no call
    kept delayed: SIGNED BYTES of T1, a BEEF of C+T1, sendWith sending | T1 sending/unsent holds C.1 | no call
    - send pass: sent [unproven] | T1 unproven/unmined holds C.1 | post_beef 1
    - send pass: nothing due | T1 unproven/unmined holds C.1 | no call
    - review: {review} | T1 unproven/unmined holds C.1 | no call
    - age-out: aged out | T1 unproven/unmined holds C.1 | no call
    - abort: {taken} | T1 unproven/unmined holds C.1 | no call
";

/// After each answer, whether each post was too short to carry P.
const MADE_BEFORE: &str = "
    sign noSend: SIGNED BYTES, a BEEF of C+T1 | T1 nosend/nosend holds C.1 C.2 | no call []
    sign: SIGNED BYTES, a BEEF of C+T1, sendWith unproven | T1 unproven/unmined holds C.1 C.2 | post_beef 1 [true]
    sign delayed: SIGNED BYTES, a BEEF of C+T1, sendWith sending | T1 sending/unsent holds C.1 C.2 | no call []
    sendWith: no bytes, sendWith unproven | T1 unproven/unmined holds C.1 C.2 | post_beef 1 [true]
    sendWith later: no bytes, sendWith sending | T1 sending/unsent holds C.1 C.2 | no call []
    beside another: SIGNED BYTES of T2, a BEEF of G+T2, sendWith unproven,unproven | T1 unproven/unmined holds C.1 C.2; T2 unproven/unmined holds G.0 | post_beef 1 [true]
    send pass: sent [unproven] | T1 unproven/unmined holds C.1 C.2 | post_beef 1 [true]
";

/// C's kept coin named with the bundle C was made with, C over P.
#[tokio::test]
async fn a_proven_payment_named_with_its_old_bundle_is_spent_on_every_road() {
    let mut rows = Vec::new();
    for road in KEPT_ROADS {
        let (_file, mut run) = scene(KEEP).await;
        run.bundle = Some(run.unproven_bundle().await);
        run.c_is_mined().await;
        rows.extend(run.kept_road(road).await);
        close(run.store).await;
    }
    same(&rows, "reviewed", NAMED);
}

/// The action was made while C had no proof; its proof came before the rest of
/// its road.
#[tokio::test]
async fn what_was_made_before_the_proof_leaves_without_the_failed_one() {
    let mut rows = Vec::new();
    for road in [
        "sign noSend",
        "sign",
        "sign delayed",
        "sendWith",
        "sendWith later",
        "beside another",
        "send pass",
    ] {
        let (no_send, sign, delayed) = match road {
            "send pass" => (false, true, true),
            road if road.starts_with("sign") => (false, false, false),
            _ => (true, true, false),
        };
        let coins = [KEPT, OF_C];
        let (_file, run, made) = left_holding(&coins, "", no_send, sign, delayed).await;
        run.c_is_mined().await;
        let answer = match road {
            "sign noSend" => run.sign(&made, Some(true), None, None).await,
            "sign" => run.sign(&made, None, None, None).await,
            "sign delayed" => run.sign(&made, None, Some(true), None).await,
            "sendWith" => run.send_with(&made, false).await,
            "sendWith later" => run.send_with(&made, true).await,
            "send pass" => run.send_pass().await,
            _ => run.beside(&made, false).await,
        };
        let whole: &[i64] = if road == "beside another" {
            &[3, 4, 5, 6]
        } else {
            &[3, 5]
        };
        let posts = run.posted_without_p(whole).await;
        rows.push(format!("{} {posts:?}", run.row(road, &answer).await));
        close(run.store).await;
    }
    same(&rows, "", MADE_BEFORE);
}
