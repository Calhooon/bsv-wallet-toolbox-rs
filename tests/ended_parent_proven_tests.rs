//! A PAYMENT WITH A PROOF NEEDS NOTHING OF WHAT IT WAS BUILT ON, whoever
//! carried the bytes: C stands on the ended P (`common/ended_parent.rs`), C is
//! mined, and the store holds its checked proof. What is built on C is made,
//! signed and posted on every road, and no bundle that leaves carries P,
//! whether the caller's `inputBEEF`, P whole in it or by its txid alone, or the bundle the action was made with
//! was written while C had no proof.
//!
//! A row is `road: answer | the actions and the coins they hold | calls`.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/ended_parent.rs"]
mod ended_parent;
#[path = "common/forwarding.rs"]
mod forwarding;
#[path = "common/ended_parent_roads.rs"]
mod roads;
#[path = "common/standing.rs"]
mod standing;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use bsv_rs::primitives::to_base64;
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::Wallet;
use ended_parent::*;
use forwarding::Forwarding;
use roads::*;
use standing::*;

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
    for by_txid in [false, true] {
        let mut rows = Vec::new();
        for road in KEPT_ROADS {
            let (_file, mut run) = scene(KEEP).await;
            run.bundle = Some(match by_txid {
                true => run.bundle_naming_p().await,
                false => run.unproven_bundle().await,
            });
            run.c_is_mined().await;
            rows.extend(run.kept_road(road).await);
            close(run.store).await;
        }
        same(&rows, "reviewed", NAMED);
    }
}

/// With no proof of C the same call is refused: by C's record, else by P.
#[tokio::test]
async fn a_failed_payment_named_by_its_txid_refuses_what_has_no_proof() {
    for (fault, refused) in [
        (FAULT, ENDED),
        (
            "",
            "InvalidParameter: Validation error: inputs[0]: output C.1 is not spendable: ",
        ),
    ] {
        for road in KEPT_ROADS {
            let (_file, mut run) = scene(&format!("{KEEP}{fault}")).await;
            run.bundle = Some(run.bundle_naming_p().await);
            let rows = run.kept_road(road).await;
            assert!(
                rows[0].starts_with(&format!("{road}: {refused}")),
                "{}",
                rows[0]
            );
            assert!(rows[0].ends_with(" | no action | no call"), "{}", rows[0]);
            close(run.store).await;
        }
    }
}

/// C's proof is stored and nobody checked it. A road that asks the headers
/// checks it and goes on without P; one that asks nobody takes it for none.
#[tokio::test]
async fn a_stored_proof_nobody_has_checked_cuts_nothing_until_it_is_checked() {
    for (road, answer) in [
        ("sign", ENDED),
        ("sendWith later", ENDED),
        ("sendWith", "no bytes, sendWith unproven"),
    ] {
        let sign = road != "sign";
        let (file, run, made) = left_holding(&[KEPT, OF_C], "", sign, sign, false).await;
        run.c_is_mined().await;
        let unchecked = of("DELETE FROM proof_root_checks WHERE txid = {C}");
        write_in(&file, &unchecked).await;
        let said = match road {
            "sign" => run.sign(&made, Some(true), None, None).await,
            _ => run.send_with(&made, road == "sendWith later").await,
        };
        assert_eq!(said, answer, "{road}");
        assert_eq!(
            run.posted_without_p(&[3, 5]).await.len(),
            usize::from(road == "sendWith")
        );
        close(run.store).await;
    }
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

/// What `signAction` hands out of an action made on C's change before P
/// failed, and how often it read a request of the store, one of this process
/// or of another: C proven since, or P standing yet.
async fn signed_through(far: bool, posts: bool, proven: bool) -> (String, usize) {
    let (file, run) = scene(
        "UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2; \
         UPDATE outputs SET spendable = 0 WHERE output_id = 8;",
    )
    .await;
    let mut store = Forwarding::new(run.store.clone(), Arc::default());
    store.far = far;
    let read = store.requests_read.clone();
    let w = Wallet::new(Some(root()), store, unspent()).await.unwrap();
    run.store.set_chain_tracker(Arc::new(Headers)).await;
    let made = w.create_action(args(SMALL, !posts, false, false), APP);
    let reference = made.await.unwrap().signable_transaction.unwrap().reference;
    if proven {
        let failed = "UPDATE transactions SET status = 'failed' WHERE transaction_id = 2";
        write_in(&file, failed).await;
        run.c_is_mined().await;
    }
    read.store(0, Ordering::SeqCst);
    let sign = SignActionArgs {
        spends: std::collections::HashMap::new(),
        reference: to_base64(&reference),
        options: None,
    };
    let signed = w.sign_action(sign, APP).await.unwrap();
    let read = read.load(Ordering::SeqCst);
    assert_eq!(w.services().call_count("post_beef"), usize::from(posts));
    let carried = run.carried(&signed.tx.unwrap()).await;
    close(run.store).await;
    (carried, read)
}

/// The store says in its answer that it cut the bundle, and the wallet reads
/// nothing back, whether it did or not. One of another process says it over no
/// wire: the bundle leaves as the action was made with.
#[tokio::test]
async fn the_store_says_that_it_cut_the_bundle_and_is_asked_nothing_more() {
    for posts in [false, true] {
        for far in [false, true] {
            for proven in [false, true] {
                let carried = match proven && !far {
                    true => "C+T1",
                    false => "C+FUND+P+T1",
                };
                let signed = signed_through(far, posts, proven).await;
                let case = format!("posts {posts}, far {far}, proven {proven}");
                assert_eq!(signed, (carried.to_string(), 0), "{case}");
            }
        }
    }
}
