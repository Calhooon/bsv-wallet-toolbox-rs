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

use std::sync::Arc;

use bsv_rs::transaction::{ChainTracker, ChainTrackerError};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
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

/// A header service that does not answer.
struct NoAnswer;

#[async_trait::async_trait]
impl ChainTracker for NoAnswer {
    async fn is_valid_root_for_height(&self, _: &str, _: u32) -> Result<bool, ChainTrackerError> {
        Err(ChainTrackerError::Other("no answer".into()))
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Err(ChainTrackerError::Other("no answer".into()))
    }
}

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

/// Two actions left over C, P failed and over.
async fn two_left() -> (File, Run) {
    let (file, run) =
        scene("UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2").await;
    for coin in [KEPT, OF_C] {
        let args = args(SMALL, false, true, true);
        assert!(run.offering(args, &[coin], &[]).await.txid.is_some());
    }
    let over = of("DELETE FROM proven_tx_reqs WHERE txid = {P}; \
                   UPDATE transactions SET status = 'failed' WHERE transaction_id = 2;");
    write_in(&file, &over).await;
    (file, run)
}

const BOTH_ENDED: &str = "T1 failed/invalid holds nothing; T2 failed/invalid holds nothing";

/// The end of the first cannot be written: it is left whole, the other one is
/// ended, and the pass answers the fault. The next pass ends the first once
/// its end can be written.
#[tokio::test]
async fn one_whose_end_cannot_be_written_stops_no_other() {
    let (file, run) = two_left().await;
    let planted = "CREATE TRIGGER planted BEFORE UPDATE OF status ON transactions \
                   WHEN NEW.transaction_id = 5 AND NEW.status = 'failed' \
                   BEGIN SELECT RAISE(ABORT, 'planted'); END;";
    write_in(&file, planted).await;
    for _ in 0..2 {
        let said = run.review().await;
        assert!(said.contains("planted"), "{said}");
        let stands = "T1 sending/unsent holds C.1; T2 failed/invalid holds nothing";
        assert_eq!(run.stands().await, stands);
    }
    write_in(&file, "DROP TRIGGER planted").await;
    assert_eq!(run.review().await, "reviewed");
    assert_eq!(run.stands().await, BOTH_ENDED);
    close(run.store).await;
}

/// Another process holds the write lock: the pass ends at the first action
/// with nothing written, and the next one begins again.
#[tokio::test]
async fn a_busy_store_ends_the_pass_and_the_next_one_begins_again() {
    let (file, run) = two_left().await;
    let quick = sqlx::query("PRAGMA busy_timeout = 300").execute(run.store.writer());
    quick.await.unwrap();
    let mut other = file.raw().await;
    let begin = sqlx::query("BEGIN IMMEDIATE").execute(&mut other).await;
    begin.unwrap();
    let begun = std::time::Instant::now();
    let said = run.review().await;
    assert!(said.contains("Store busy"), "{said}");
    // One wait of 300 ms, not one an action.
    assert!(begun.elapsed().as_millis() < 580, "{:?}", begun.elapsed());
    sqlx::query("ROLLBACK").execute(&mut other).await.unwrap();
    let left = "T1 sending/unsent holds C.1; T2 sending/unsent holds C.2";
    assert_eq!(run.stands().await, left);
    assert_eq!(run.review().await, "reviewed");
    assert_eq!(run.stands().await, BOTH_ENDED);
    close(run.store).await;
}

/// An action not signed yet that names an output of C the store holds no row
/// of: it stands on P as one that holds C's change does, and is ended, its own
/// coin free with nobody asked.
#[tokio::test]
async fn one_over_an_output_that_was_never_the_wallets_is_ended() {
    let (file, run) = scene(
        "UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2; \
         DELETE FROM outputs WHERE transaction_id = 3 AND vout = 0;",
    )
    .await;
    let (mut input, _) = run.kept(false).await;
    input.outpoint.vout = 0;
    let mut args = args(500, false, false, false);
    args.inputs = Some(vec![input]);
    args.input_beef = Some(run.unproven_bundle().await);
    let made = run.create(args).await;
    assert_eq!(made.answer, "an unsigned template");
    assert!(run.stands().await.starts_with("T1 unsigned/none"));
    let over = of("DELETE FROM proven_tx_reqs WHERE txid = {P}; \
                   UPDATE transactions SET status = 'failed' WHERE transaction_id = 2;");
    write_in(&file, &over).await;
    assert_eq!(run.review().await, "reviewed");
    assert_eq!(run.stands().await, "T1 failed/none holds nothing");
    assert_eq!(run.calls(), "no call");
    close(run.store).await;
}

/// An action whose post began and that no broadcaster answered for may be held
/// by one: P is over, and the review leaves the action, its coins held.
#[tokio::test]
async fn what_was_posted_is_not_ended() {
    let (file, run) =
        scene("UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2").await;
    let silent = MockWalletServices::builder().post_beef_network_error("no answer");
    let run = Run::over_with(run.store, silent.build()).await;
    let made = run.create(args(SMALL, false, true, false)).await;
    assert_eq!(run.calls(), "post_beef 1", "{}", made.answer);
    let posted = format!("T1 sending/unsent {HELD}");
    assert_eq!(run.stands().await, posted);
    // With no request of P the review comes to it by its bundle alone.
    let failed = of("DELETE FROM proven_tx_reqs WHERE txid = {P}; \
                     UPDATE transactions SET status = 'failed' WHERE transaction_id = 2;");
    write_in(&file, &failed).await;
    assert_eq!(run.review().await, "reviewed");
    assert_eq!(run.stands().await, posted);
    close(run.store).await;
}

/// A `sendWith` at once of what stands on P is refused by P ahead of every
/// question: with no header service to answer, it says the same.
#[tokio::test]
async fn a_send_over_the_failed_payment_asks_nobody() {
    let (_file, run, made) = left_holding(&[KEPT, OF_C], "", true, true, false).await;
    run.store.set_chain_tracker(Arc::new(NoAnswer)).await;
    let before = rows(&run.store).await;
    assert_eq!(run.send_with(&made, false).await, ENDED);
    assert_eq!(rows(&run.store).await, before);
    assert_eq!(run.calls(), "no call");
    close(run.store).await;
}

/// One a caller holds with `noSend`, named beside a new action that the good
/// coin pays, queued or sent at once: the call is refused, and nothing of it is
/// written.
#[tokio::test]
async fn one_named_beside_a_new_action_refuses_the_call() {
    for delayed in [true, false] {
        let (_file, run, made) = left_holding(&[KEPT, OF_C], "", true, true, false).await;
        let before = rows(&run.store).await;
        assert_eq!(run.beside(&made, delayed).await, ENDED, "{delayed}");
        assert_eq!(rows(&run.store).await, before, "{delayed}");
        assert_eq!(run.calls(), "no call");
        close(run.store).await;
    }
}

/// Two links below P: what was made on D's change before P failed is neither
/// signed nor queued, and the review ends it. P's request has ended, so the
/// review comes by it to all that stands on P, one held with `noSend` too.
#[tokio::test]
async fn what_waits_two_links_below_the_failed_payment_is_ended() {
    for (no_send, sign, delayed, was, is) in [
        (
            false,
            true,
            true,
            "sending/unsent",
            "failed/invalid holds nothing",
        ),
        (
            false,
            false,
            false,
            "unsigned/none",
            "failed/none holds nothing",
        ),
        (
            true,
            true,
            false,
            "nosend/nosend",
            "failed/invalid holds nothing",
        ),
    ] {
        let (file, run) = three_standing().await;
        let args = args(SMALL, no_send, sign, delayed);
        let made = run.offering(args, &run.last, &run.last).await;
        assert_eq!(run.stands().await, format!("T1 {was} holds D.1 D.2"));
        let failed = "UPDATE transactions SET status = 'failed' WHERE transaction_id = 2";
        write_in(&file, failed).await;
        if !sign {
            assert_eq!(run.sign(&made, Some(true), None, None).await, ENDED);
        }
        if no_send {
            assert_eq!(run.send_with(&made, true).await, ENDED);
        }
        assert_eq!(
            run.send_pass().await,
            if delayed { "sent []" } else { "nothing due" }
        );
        assert_eq!(run.w.services().call_count("post_beef"), 0);
        assert_eq!(run.review().await, "reviewed");
        assert_eq!(run.stands().await, format!("T1 {is}"));
        close(run.store).await;
    }
}

/// Queued beside a new action, a payment is as it stands: its bundle is read
/// where the send posts it, or where the store holds a failed payment, and by
/// no other send. (A bundle that does not read is what tells.)
#[tokio::test]
async fn a_queued_send_reads_no_bundle_where_no_payment_failed() {
    for (failed, delayed, reads) in [
        (false, true, false),
        (false, false, true),
        (true, true, true),
        (true, false, true),
    ] {
        let (file, run) =
            scene("UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2").await;
        let coins = [KEPT, OF_C];
        let made = run
            .offering(args(SMALL, true, true, false), &coins, &[])
            .await;
        let mut damage = "UPDATE proven_tx_reqs SET input_beef = 7 WHERE txid = \
                          (SELECT txid FROM transactions WHERE transaction_id = 5);"
            .to_string();
        if failed {
            damage += "UPDATE transactions SET status = 'failed' WHERE transaction_id = 2;";
        }
        write_in(&file, &damage).await;
        run.calls();
        let answer = run.beside(&made, delayed).await;
        let said = (
            answer.contains("while decoding"),
            answer.contains("sendWith"),
        );
        assert_eq!(said, (reads, !reads), "{failed} {delayed}: {answer}");
        close(run.store).await;
    }
}

/// C is nobody's row here: the action's caller alone brought it, in the bundle
/// of the call. The review comes to an action by the rows of what it is built
/// on, so it leaves this one and names it in no warning, and the action holds
/// its other coin, G. Nothing signs or posts it. Its host's abort frees G, and
/// so does the age-out where it is not signed.
#[tokio::test]
async fn one_over_a_payment_the_calls_bundle_alone_brought_is_left_to_its_host() {
    let (heard, _guard) = warnings::Warnings::heard();
    for (sign, by_age) in [(true, false), (false, false), (false, true)] {
        let (file, run) =
            scene("UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2").await;
        let (input, script) = run.kept(sign).await;
        let mut args = args(9_000, false, sign, true);
        args.inputs = Some(vec![input]);
        args.input_beef = Some(run.unproven_bundle().await);
        // No row of C, of its request or of its coins; P's are spent as they were.
        let forgotten = "DELETE FROM proven_tx_reqs WHERE txid = {C}; \
                         DELETE FROM broadcast_seen WHERE txid = {C}; \
                         DELETE FROM tx_inputs WHERE txid = {C}; \
                         DELETE FROM action_records WHERE transaction_id = 3; \
                         DELETE FROM outputs WHERE transaction_id = 3; \
                         UPDATE outputs SET spendable = 0, spent_by = NULL WHERE spent_by = 3; \
                         DELETE FROM transactions WHERE transaction_id = 3;";
        write_in(&file, &of(forgotten)).await;
        let made = run.create(args).await;
        let was = if sign {
            "sending/unsent"
        } else {
            "unsigned/none"
        };
        let left = format!("T1 {was} holds G.0");
        assert_eq!(run.stands().await, left, "{}", made.answer);
        let over = of("DELETE FROM proven_tx_reqs WHERE txid = {P}; \
                       UPDATE transactions SET status = 'failed' WHERE transaction_id = 2;");
        write_in(&file, &over).await;
        run.calls();
        for _ in 0..2 {
            assert_eq!(run.review().await, "reviewed");
            let pass = if sign { "sent []" } else { "nothing due" };
            assert_eq!(run.send_pass().await, pass);
            assert_eq!(run.stands().await, left);
        }
        if !sign {
            assert_eq!(run.sign(&made, None, None, Some(script)).await, ENDED);
            assert_eq!(run.stands().await, left);
        }
        assert_eq!(run.w.services().call_count("post_beef"), 0);
        if by_age {
            assert_eq!(run.age_out().await, "aged out");
        } else {
            assert_eq!(run.abort_last().await, "granted");
        }
        let is = if sign {
            "failed/invalid"
        } else {
            "failed/none"
        };
        assert_eq!(run.stands().await, format!("T1 {is} holds nothing"));
        close(run.store).await;
    }
    for marker in ["unsent_over_failed_left_unread", "unsent_over_failed_ended"] {
        assert_eq!(heard.with(marker), Vec::<String>::new());
    }
}

/// The end of an action cannot be written: what is built on it is left with it,
/// though its own end could be, and one beside them is ended. Once it can be
/// written the two end together.
#[tokio::test]
async fn what_is_built_on_one_whose_end_cannot_be_written_is_left_with_it() {
    let (file, run) =
        scene("UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2").await;
    let queued = || args(SMALL, false, true, true);
    let parent = run.offering(queued(), &[KEPT], &[]).await;
    assert!(parent.txid.is_some(), "{}", parent.answer);
    let of_parent = "SELECT output_id FROM outputs WHERE transaction_id = 5 AND change = 1 \
                     ORDER BY satoshis DESC LIMIT 1";
    let of_parent = sqlx::query_scalar(of_parent).fetch_one(run.store.pool());
    let of_parent: i64 = of_parent.await.unwrap();
    // An action is built on it while it reads `unproven`.
    let reads =
        |word| format!("UPDATE transactions SET status = '{word}' WHERE transaction_id = 5");
    write_in(&file, &reads("unproven")).await;
    for coin in [of_parent, OF_C] {
        let made = run.offering(queued(), &[coin], &[coin]).await;
        assert!(made.txid.is_some(), "{}", made.answer);
    }
    write_in(&file, &reads("sending")).await;
    let over = "DELETE FROM proven_tx_reqs WHERE txid = {P}; \
                UPDATE transactions SET status = 'failed' WHERE transaction_id = 2; \
                CREATE TRIGGER planted BEFORE UPDATE OF status ON transactions \
                WHEN NEW.transaction_id = 5 AND NEW.status = 'failed' \
                BEGIN SELECT RAISE(ABORT, 'planted'); END;";
    write_in(&file, &of(over)).await;
    let before = run.stands().await;
    let family = before.split_once("; T3").unwrap().0;
    assert!(family.contains("T2 sending/unsent holds T1."), "{before}");
    let said = run.review().await;
    assert!(said.contains("planted"), "{said}");
    let left = format!("{family}; T3 failed/invalid holds nothing");
    assert_eq!(run.stands().await, left);
    write_in(&file, "DROP TRIGGER planted").await;
    assert_eq!(run.review().await, "reviewed");
    // The coin of the parent's is closed with it.
    let ended = "T1 failed/invalid holds nothing; T2 failed/invalid holds T1.1; \
                 T3 failed/invalid holds nothing";
    assert_eq!(run.stands().await, ended);
    close(run.store).await;
}

/// The end of all that stands on P cannot be written, and then that of one
/// waiting action: the review answers the first of the two faults.
#[tokio::test]
async fn of_two_faults_of_a_review_the_first_is_answered() {
    let (file, run) =
        scene("UPDATE transactions SET status = 'unproven' WHERE transaction_id = 2").await;
    for (coin, no_send) in [(KEPT, true), (OF_C, false)] {
        let args = args(SMALL, no_send, true, true);
        assert!(run.offering(args, &[coin], &[]).await.txid.is_some());
    }
    let faults = "UPDATE transactions SET status = 'failed' WHERE transaction_id = 2; \
                  CREATE TRIGGER first BEFORE UPDATE OF status ON transactions \
                  WHEN NEW.transaction_id = 5 AND NEW.status = 'failed' \
                  BEGIN SELECT RAISE(ABORT, 'the one held with noSend'); END; \
                  CREATE TRIGGER second BEFORE UPDATE OF status ON transactions \
                  WHEN NEW.transaction_id = 6 AND NEW.status = 'failed' \
                  BEGIN SELECT RAISE(ABORT, 'the one queued'); END;";
    write_in(&file, &of(faults)).await;
    let before = run.stands().await;
    let said = run.review().await;
    assert!(said.contains("the one held with noSend"), "{said}");
    assert_eq!(run.stands().await, before);
    // The first mended, the second is answered.
    write_in(&file, "DROP TRIGGER first").await;
    let said = run.review().await;
    assert!(said.contains("the one queued"), "{said}");
    close(run.store).await;
}

/// What an action waits over is read from its own bytes: another transaction's
/// in its row, which spend nothing of P, hide nothing, whether its request holds
/// the right copy or no row does (then by the coins it holds).
#[tokio::test]
async fn what_waits_is_judged_by_its_own_bytes() {
    let other = common::competitor_of(&"22".repeat(32), 0).to_binary();
    let action = "UPDATE transactions SET raw_tx = X'{raw}' WHERE transaction_id = 5;";
    let request = "UPDATE proven_tx_reqs SET raw_tx = X'{raw}' WHERE txid = \
                   (SELECT txid FROM transactions WHERE transaction_id = 5);";
    for rows in [action.to_string(), format!("{action} {request}")] {
        let (file, run, _) = left("", false, true, true).await;
        write_in(&file, &rows.replace("{raw}", &hex::encode(&other))).await;
        // With no request of P the review comes to it by its bundle alone.
        write_in(&file, &of("DELETE FROM proven_tx_reqs WHERE txid = {P}")).await;
        assert_eq!(run.review().await, "reviewed");
        let stands = run.stands().await;
        assert_eq!(stands, "T1 failed/invalid holds nothing", "{rows}");
        close(run.store).await;
    }
}
