//! WHAT THE STATUS REVIEW ENDS of the actions that wait to be signed or sent
//! over a payment that is `failed`: those over one that is over, and no other.
//! Where P may come back (chain evidence of it, a request of it that waits)
//! the action is left with its coins; once P is back the send pass posts it;
//! once P is over the review ends it; and its host may abort it at any time.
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
#[path = "common/warnings.rs"]
mod warnings;

use bsv_wallet_toolbox_rs::MonitorStorage;
use ended_parent::*;
use roads::*;

/// What says that P may come back, and what takes that word away.
const MAY_COME_BACK: [(&str, &str); 3] = [
    (
        "UPDATE broadcast_seen SET status = 'mined' WHERE provider = 'arc' AND txid = {P}",
        "UPDATE broadcast_seen SET status = 'rejected' WHERE provider = 'arc' AND txid = {P}",
    ),
    (
        "INSERT INTO broadcast_seen (txid, provider, status) VALUES ({P}, 'chain', 'seen')",
        "DELETE FROM broadcast_seen WHERE provider = 'chain' AND txid = {P}",
    ),
    (
        "UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = {P}",
        "UPDATE proven_tx_reqs SET status = 'invalid' WHERE txid = {P}",
    ),
];

const HELD: &str = "holds C.1 C.2 G.0";

/// Left over two reviews; ended by the first one after P is over, its coins
/// free: the good one pays the next action.
#[tokio::test]
async fn what_waits_is_ended_once_the_failed_payment_is_over() {
    for (back, over) in MAY_COME_BACK {
        for (sign, was, is) in [
            (true, "sending/unsent", "failed/invalid"),
            (false, "unsigned/none", "failed/none"),
        ] {
            let (file, run, _) = left(&of(back), false, sign, sign).await;
            for _ in 0..2 {
                assert_eq!(run.review().await, "reviewed");
                // The send pass comes to one that is queued, and posts nothing.
                let pass = if sign { "sent []" } else { "nothing due" };
                assert_eq!(run.send_pass().await, pass);
                assert_eq!(run.w.services().call_count("post_beef"), 0);
                assert_eq!(run.stands().await, format!("T1 {was} {HELD}"), "{back}");
            }
            write_in(&file, &of(over)).await;
            assert_eq!(run.review().await, "reviewed");
            assert_eq!(run.stands().await, format!("T1 {is} holds nothing"));
            let next = run.create(args(SMALL, true, true, false)).await.answer;
            assert_eq!(next, "SIGNED BYTES of T2, a BEEF of G+T2");
            close(run.store).await;
        }
    }
}

/// P comes back, by a proof of it or as the unfail task writes it: the action
/// left is posted with its coins, or signed.
#[tokio::test]
async fn what_waits_is_posted_once_the_failed_payment_is_back() {
    let unfail = "UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2; \
                  UPDATE proven_tx_reqs SET status = 'unmined' WHERE txid = {P}";
    for ((back, _), by_proof) in MAY_COME_BACK.into_iter().zip([true, false, true]) {
        for sign in [true, false] {
            let (file, run, made) = left(&of(back), false, sign, sign).await;
            assert_eq!(run.review().await, "reviewed");
            if by_proof {
                run.p_is_mined().await;
            } else {
                write_in(&file, &of(unfail)).await;
            }
            assert_eq!(run.review().await, "reviewed");
            if sign {
                assert_eq!(run.send_pass().await, "sent [unproven]");
            } else {
                let signed = run.sign(&made, None, None, None).await;
                let bytes = "SIGNED BYTES, a BEEF of C+FUND+G+P+T1, sendWith unproven";
                assert_eq!(signed, bytes);
            }
            let posted = format!("T1 unproven/unmined {HELD}");
            assert_eq!(run.stands().await, posted);
            close(run.store).await;
        }
    }
}

/// While it waits its host may abort it, which frees its coins at once.
#[tokio::test]
async fn what_waits_is_its_hosts_to_abort() {
    for (back, _) in MAY_COME_BACK {
        for sign in [true, false] {
            let (_file, run, _) = left(&of(back), false, sign, sign).await;
            assert_eq!(run.review().await, "reviewed");
            assert_eq!(run.abort_last().await, "granted");
            assert!(run.stands().await.ends_with(" holds nothing"));
            let next = run.create(args(SMALL, true, true, false)).await.answer;
            assert_eq!(next, "SIGNED BYTES of T2, a BEEF of G+T2");
            close(run.store).await;
        }
    }
}

/// Of two actions left over C, the first does not read: it is left, named
/// once, and the other one is ended.
#[tokio::test]
async fn one_that_does_not_read_stops_no_other() {
    let (heard, _guard) = warnings::Warnings::heard();
    let (file, run) =
        scene("UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2").await;
    for coin in [KEPT, OF_C] {
        let args = args(SMALL, false, true, true);
        let made = run.offering(args, &[coin], &[]).await;
        assert!(made.txid.is_some());
    }
    // With no request of P the review comes to them by their bundles alone.
    let damage = "DELETE FROM proven_tx_reqs \
                  WHERE txid = (SELECT txid FROM transactions WHERE transaction_id = 2); \
                  UPDATE transactions SET status = 'failed' WHERE transaction_id = 2; \
                  UPDATE transactions SET raw_tx = 7 WHERE transaction_id = 5;";
    write_in(&file, damage).await;
    MonitorStorage::review_status(&run.store).await.unwrap();
    let stands = "T1 sending/unsent holds C.1; T2 failed/invalid holds nothing";
    assert_eq!(run.stands().await, stands);
    let named = heard.with("unsent_over_failed_left_unread");
    assert!(
        named.len() == 1 && named[0].contains("the action 5 is left"),
        "{named:?}"
    );
    close(run.store).await;
}
