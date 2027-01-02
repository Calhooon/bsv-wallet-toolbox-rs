//! A take heard after the wallet's own abort recovers the transaction, in
//! the one write that applies the take (the keeper's reading 18 of
//! section 30, the broadcaster charter's B4 (d)).
//!
//! The state: the wallet's own action is posted; `abortAction` lands while
//! the post is in flight (the transaction `failed`, its request `invalid`,
//! its inputs released); then an instance's take arrives. The rule: a
//! request `unmined` beside a `failed` row with its inputs released never
//! stands. A `failed` the host's abort wrote (its mark on the request's
//! history) goes back to `unproven` with each input still free marked
//! spent by it again and the outputs it closed opened again, the cause on
//! the request's history (`takenAfterAbort`); an input another action
//! spent meanwhile stays with that action. A `failed` that is not a
//! release on no evidence (a competitor's checked proof, the retire path's
//! `failed` with its inputs locked) is not recovered by a take. Nor is a
//! received transaction by a broadcaster's receipt of its bytes, which leaves
//! its request `invalid`; a node's word, a status source's among them, brings
//! it back with its request (`ended_received_take_tests.rs`).
//!
//! The matrix: the take's writer (send-waiting with the abort landing during its post, the
//! retire path's status source, the unfail task, the wallet's own post, answered
//! by a node's word and by a broadcaster's receipt) by
//! the row's cause and its inputs (the abort with every input free, with
//! one spent meanwhile by another action, with one spent by an action
//! that is itself proven; a `failed` on a competitor's checked proof; the
//! retire path's `failed`, its inputs locked; a received transaction). The fixture is `common/abort_take.rs`.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;

#[path = "common/abort_take.rs"]
mod abort_take;

use abort_take::*;

/// The cell's rule; `None` when it holds, else what is wrong.
fn judge(act: Act, cause: Cause, got: &Reading) -> Option<String> {
    if got.half() {
        return Some(format!(
            "{act:?} {cause:?}: the half state, the request unmined beside a failed row with an input released: {got:?}"
        ));
    }
    let want_inputs = |zero: &str| vec![(false, zero.to_string()), (false, "own".to_string())];
    let ok = match cause {
        Cause::AbortFree | Cause::AbortSpentByOther => {
            let zero = if cause == Cause::AbortFree {
                "own"
            } else {
                "other"
            };
            got.row.as_deref() == Some("unproven")
                && got.request.as_deref() == Some("unmined")
                && got.inputs == want_inputs(zero)
                && got.own_output_spendable == Some(true)
                && got.taken_after_abort
                && got.balance == 500
        }
        // The guard holds: the proven spender's proof stands.
        Cause::AbortSpentByProven => {
            got.row.as_deref() == Some("failed")
                && got.request.as_deref() == Some("invalid")
                && got.inputs[0] == (false, "other".to_string())
                && !got.taken_after_abort
        }
        // The verdict's word stays, the retire path's write after its refused
        // promotion included (#944: it wrote `invalid` over it). The unfail task's
        // pass then re-checks the loser's inputs (a provider answers both
        // unspent): the one the proven competitor spends stays closed, the
        // other, which nothing spends, comes back.
        Cause::Competitor => {
            got.row.as_deref() == Some("failed")
                && got.request.as_deref() == Some("doubleSpend")
                && got.inputs
                    == if act == Act::Unfail {
                        vec![(false, "own".to_string()), (true, "none".to_string())]
                    } else {
                        want_inputs("own")
                    }
                && !got.taken_after_abort
        }
        // Its inputs still locked (the retire path's `failed`): a take does
        // not lift the row and the request keeps its word; the unfail
        // task's recovery on chain evidence lifts it, as it did.
        Cause::Refusal => {
            let lifted = act == Act::Unfail;
            let request = match act {
                Act::Unfail => "unmined",
                _ => "invalid",
            };
            got.row.as_deref() == Some(if lifted { "unproven" } else { "failed" })
                && got.request.as_deref() == Some(request)
                && got.inputs == want_inputs("own")
                && !got.taken_after_abort
        }
        // Ended, it is not posted by the send-waiting pass, which so hears no
        // take of it; a broadcaster's receipt brings nothing back; a node's
        // word, by each other writer, does.
        Cause::Received => {
            let lifted = !matches!(act, Act::SendWaiting | Act::OwnReceipt);
            let request = if lifted { "unmined" } else { "invalid" };
            got.row.as_deref() == Some(if lifted { "unproven" } else { "failed" })
                && got.request.as_deref() == Some(request)
                // Recovered, it is the spender of the coins it consumed.
                && got.inputs
                    == vec![(false, if lifted { "own" } else { "none" }.to_string()); 2]
                && !got.taken_after_abort
        }
        // The rule by state: `held_answer_release_take_tests.rs`.
        Cause::Unmarked | Cause::Evidence | Cause::Mixed => false,
    };
    (!ok).then(|| format!("{act:?} {cause:?}: {got:?}"))
}

async fn matrix(act: Act) {
    let mut wrong = Vec::new();
    for cause in CAUSES {
        let got = cell(act, cause).await;
        println!(
            "MATRIX {act:?} {cause:?} -> row {:?} request {:?} inputs {:?} own output {:?} takenAfterAbort {} takeNotCounted {} balance {} listActions {:?}",
            got.row,
            got.request,
            got.inputs,
            got.own_output_spendable,
            got.taken_after_abort,
            got.take_not_counted,
            got.balance,
            got.listed
        );
        if let Some(w) = judge(act, cause, &got) {
            wrong.push(w);
        }
    }
    assert!(wrong.is_empty(), "{act:?}:\n{}", wrong.join("\n"));
}

#[tokio::test]
async fn a_take_heard_by_send_waiting_after_the_hosts_abort_recovers_it() {
    matrix(Act::SendWaiting).await;
}

#[tokio::test]
async fn a_take_heard_by_the_retire_path_after_the_hosts_abort_recovers_it() {
    matrix(Act::Retire).await;
}

#[tokio::test]
async fn a_take_heard_by_unfail_after_the_hosts_abort_recovers_it() {
    matrix(Act::Unfail).await;
}

#[tokio::test]
async fn a_take_of_the_wallets_own_post_after_the_hosts_abort_recovers_it() {
    matrix(Act::OwnPost).await;
}

#[tokio::test]
async fn a_receipt_of_the_wallets_own_post_after_the_hosts_abort_recovers_it() {
    matrix(Act::OwnReceipt).await;
}

/// The recovered action reads `unproven` to the host, and a second take
/// recovers nothing twice.
#[tokio::test]
async fn the_host_reads_its_abort_undone_and_why() {
    let got = cell(Act::OwnPost, Cause::AbortFree).await;
    assert_eq!(got.listed.as_deref(), Some("Unproven"), "{got:?}");
    assert!(got.taken_after_abort, "{got:?}");
}

#[test]
fn the_matrix_names_every_act_and_cause() {
    assert_eq!(ACTS.len() * CAUSES.len(), 24);
}

/// A hand-over is no take (#1000): with the record that the payment's bytes
/// were given to its caller, every cell answers as it does without it.
#[tokio::test]
async fn the_record_of_a_hand_over_changes_no_answer() {
    let mut wrong = Vec::new();
    for act in [Act::SendWaiting, Act::Retire, Act::Unfail, Act::OwnPost] {
        for cause in CAUSES {
            for other_live in [false, true] {
                let with = cell_over(act, cause, other_live, other_live, true).await;
                let without = cell_over(act, cause, other_live, other_live, false).await;
                if with != without {
                    wrong.push(format!("{act:?} {cause:?}: {without:?} -> {with:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
