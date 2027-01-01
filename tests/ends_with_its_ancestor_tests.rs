//! A PAYMENT THAT ENDS TAKES WHAT WAS BUILT ON IT WITH IT, IN THE SAME WRITE
//! (#944). P spends a coin; C spends P's change and a second coin; U, an
//! action not signed yet, spends C's change. Each road that writes a
//! transaction `failed` is taken over that line, whole, and with a fault
//! between P's end and C's.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/end_roads.rs"]
mod end_roads;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;
use std::time::Duration;

use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, WalletServices, WalletStorageProvider};
use end_roads::*;
use standing::*;

/// Each road over a line nobody took: P, C and U have ended after its one
/// write, their change is closed and nothing is left on record.
#[tokio::test]
async fn every_road_ends_what_is_built_on_the_payment_it_ends() {
    let mut wrong = Vec::new();
    for road in ROADS {
        let mut line = line("sending", "unsent").await;
        line.ready(road).await;
        let answered = line.take(road).await;
        let words = line.words().await;
        let ended = words[..3].iter().all(|word| word == "failed") && words[4] == "invalid";
        let left = line.open_and_recorded().await;
        let held = line.outside_coin_is_held().await;
        // The review asks an explorer after the commit, and it lists the coin.
        // A competitor's checked proof frees it in the write, nobody asked.
        let freed = matches!(
            road,
            Road::InvalidWord | Road::LeftByAnOlderStore | Road::Beaten
        );
        if answered.is_err() || !ended || left != (0, 0) || held == freed {
            wrong.push(format!(
                "{road:?}: {answered:?} {words:?} (open, recorded) {left:?} held {held}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// U, never signed, holds a coin of its own beside C's change. Each road that
/// ends it with what it is built on gives that coin back in its write, on no
/// explorer's word; C, which was signed, keeps its own. A sync gives back none:
/// the other store may have signed U.
#[tokio::test]
async fn every_road_gives_back_the_other_coin_of_an_action_never_signed() {
    let mut wrong = Vec::new();
    for road in ROADS {
        let mut line = line("sending", "unsent").await;
        let own = fund(&line.root, &line.w, "b3du").await;
        let taken = "UPDATE outputs SET spendable = 0, spent_by = ? WHERE txid = ?";
        let taken = sqlx::query(taken).bind(line.u).bind(&own);
        taken.execute(line.store.writer()).await.unwrap();
        line.ready(road).await;
        // An explorer that is asked lists no coin.
        serve(&line.store, nobody_knows().build());
        let answered = line.take(road).await;
        let ended = line.words().await[2] == "failed";
        let free = coin(&line.store, &own).await == (true, None);
        let listed = listed(&line.w).await.contains(&own);
        let waits = road == Road::Sync;
        if answered.is_err() || !ended || free == waits || listed == waits {
            wrong.push(format!(
                "{road:?}: {answered:?} ended {ended} free {free} listed {listed}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A fault between P's end and C's: neither has ended, and the road taken
/// again ends the line.
#[tokio::test]
async fn a_fault_between_the_two_ends_leaves_neither() {
    let mut wrong = Vec::new();
    for road in ROADS {
        let mut line = line("sending", "unsent").await;
        line.ready(road).await;
        let before = line.words().await;
        line.cut().await;
        let answered = line.take(road).await;
        let after = line.words().await;
        // A request may go on waiting under either of its two words.
        if after[..3] != before[..3] || after[3] != before[3] || after[4] != before[4] {
            wrong.push(format!("{road:?}: {answered:?} {before:?} -> {after:?}"));
        }
        line.uncut().await;
        if road == Road::Unreadable {
            // The pass went on to post C, which holds the line until every
            // broadcaster refuses it; and it looks at P again after its wait.
            for txid in [&line.p, &line.c] {
                let waited = "UPDATE proven_tx_reqs SET history = '{}' WHERE txid = ?";
                sql(&line.store, waited, txid).await;
                let posted = "DELETE FROM action_records WHERE txid = ?";
                sql(&line.store, posted, txid).await;
            }
            sqlx::query("DELETE FROM monitor_state WHERE key = 'broadcasters_silent'")
                .execute(line.store.writer())
                .await
                .unwrap();
        }
        let again = line.take(road).await;
        let words = line.words().await;
        if again.is_err() || words[..3].iter().any(|word| word != "failed") {
            wrong.push(format!("{road:?} again: {again:?} {words:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A child a broadcaster took, and U on it. Its post carried P whole, so no
/// road ends P but a competitor's checked proof, and that one ends all three.
/// Where P reads `failed` without one (an older store, a sync), the child
/// stands, its change withheld, and U, which nobody took, ends.
#[tokio::test]
async fn a_child_a_broadcaster_took_ends_on_a_competitors_proof_alone() {
    let mut wrong = Vec::new();
    for road in ROADS {
        let mut line = line("unproven", "unmined").await;
        line.ready(road).await;
        let stood = line.words().await[0].clone();
        let answered = line.take(road).await;
        let words = line.words().await;
        println!("{road:?}: {answered:?} {words:?}");
        let expected = match road {
            Road::Beaten => ["failed", "failed", "failed"],
            Road::LeftByAnOlderStore | Road::Sync => ["failed", "unproven", "failed"],
            _ => [stood.as_str(), "unproven", "unsigned"],
        };
        if words[..3] != expected {
            wrong.push(format!("{road:?}: {words:?}"));
        }
        let refuses = matches!(road, Road::Retire | Road::AbortSending | Road::AbortNoSend);
        if answered.is_err() != refuses {
            wrong.push(format!("{road:?}: {answered:?}"));
        }
        if words[0] == "failed" && listed(&line.w).await.contains(&line.c) {
            wrong.push(format!("{road:?}: the change of C is offered"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A payment built on P is proven: nothing built on it is ended by any road.
#[tokio::test]
async fn a_completed_descendant_leaves_the_line_as_it_is() {
    for road in [Road::Internalized, Road::LeftByAnOlderStore] {
        let mut line = line("completed", "completed").await;
        line.ready(road).await;
        line.take(road).await.unwrap();
        let words = line.words().await;
        assert_eq!(words[1], "completed", "{road:?}");
        assert_eq!(words[2], "unsigned", "{road:?}");
    }
}

// ---- a request that reads `doubleSpend`

/// The word stays on every retire of the payment and of its parent.
#[tokio::test]
async fn a_double_spend_word_is_kept_by_every_retire() {
    let mut wrong = Vec::new();
    for road in ROADS {
        for of_the_child in [false, true] {
            if !of_the_child
                && matches!(
                    road,
                    Road::Beaten
                        | Road::HoldEnds
                        | Road::InvalidWord
                        | Road::Unreadable
                        | Road::Sync
                        | Road::AbortNoSend
                )
            {
                // These read the request's own word to choose the payment.
                continue;
            }
            let mut line = line("sending", "unsent").await;
            line.ready(road).await;
            let of = if of_the_child { &line.c } else { &line.p };
            let word = "UPDATE proven_tx_reqs SET status = 'doubleSpend' WHERE txid = ?";
            sql(&line.store, word, of).await;
            line.take(road).await.unwrap();
            let words = line.words().await;
            let kept = &words[if of_the_child { 4 } else { 3 }];
            if kept != "doubleSpend" || words[1] != "failed" {
                wrong.push(format!("{road:?} child {of_the_child}: {words:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

// ---- beaten at depth

/// O, built on a payment that stands, is beaten by a competitor's checked
/// proof; M, built on O, was posted before, and a source answered that it
/// has seen it, so no abort ends M. A fault cuts the pass after O's end.
/// M ends with O, in O's write; nothing of it is left to settle.
#[tokio::test]
async fn what_is_built_on_a_beaten_payment_ends_whatever_a_broadcaster_said() {
    let mut line = line("unproven", "unmined").await;
    let seen = "INSERT INTO broadcast_seen (txid, provider, status) VALUES (?, 'chain', 'seen')";
    sql(&line.store, seen, &line.c).await;
    line.ready(Road::Beaten).await;
    line.cut().await;
    let _ = line.take(Road::Beaten).await;
    line.uncut().await;
    let after_the_fault = line.words().await;
    // The monitor goes on.
    for _ in 0..3 {
        line.take(Road::Beaten).await.unwrap();
        MonitorStorage::review_status(&line.store).await.unwrap();
        let sent = MonitorStorage::send_waiting_transactions(&line.store, Duration::ZERO);
        sent.await.unwrap();
    }
    let words = line.words().await;
    assert_eq!(
        words.each_ref().map(String::as_str),
        ["failed", "failed", "failed", "doubleSpend", "invalid"],
        "after the fault {after_the_fault:?}; abort of M: {:?}",
        try_abort(&line.w, &line.c).await
    );
    assert_eq!(line.open_and_recorded().await, (0, 0));
}

// ---- a request that waits beside an ended transaction

async fn history(store: &StorageSqlx, txid: &str) -> serde_json::Value {
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    serde_json::from_str(&history).unwrap()
}

fn notes_of(history: &serde_json::Value, what: &str) -> usize {
    let notes = history["notes"].as_array().cloned().unwrap_or_default();
    notes.iter().filter(|note| note["what"] == what).count()
}

/// A `failed` row beside a request that waits to be sent, as a sync or an
/// older store leaves it: one pass ends the request, says why, and tells its
/// caller; the next pass has nothing to do.
#[tokio::test]
async fn a_request_that_waits_beside_an_ended_transaction_is_ended_by_the_pass() {
    for waits in ["unsent", "sending"] {
        let (store, w, _) = funded(1).await;
        let p = pay(&w, 1000).await;
        set_words(&store, &p, "failed", waits).await;
        let services = Arc::new(absent(&p));
        store.set_services(services.clone() as Arc<dyn WalletServices>);
        pass(&store, 60).await;
        let first = MonitorStorage::send_waiting_transactions(&store, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            request(&store, &p).await.as_deref(),
            Some("invalid"),
            "{waits}"
        );
        assert_eq!(word(&store, &p).await, "failed");
        let told = first.unwrap().send_with_results.unwrap();
        assert_eq!((told.len(), told[0].status.as_str()), (1, "failed"));
        assert_eq!(
            notes_of(&history(&store, &p).await, "endedWithItsTransaction"),
            1
        );
        let again = MonitorStorage::send_waiting_transactions(&store, Duration::ZERO)
            .await
            .unwrap();
        assert!(again.is_none(), "the next pass does not meet it");
        assert_eq!(services.call_count("post_beef"), 0);
    }
}

/// A child the rule leaves, met by the send-waiting pass: its ended parent
/// has another child that is `completed`. The request says once why it is
/// not offered, and keeps its word.
#[tokio::test]
async fn a_request_not_offered_over_an_ended_parent_says_why_once() {
    let line = line("sending", "unsent").await;
    set_words(&line.store, &line.p, "failed", "invalid").await;
    let services = Arc::new(absent(&line.c));
    line.store
        .set_services(services.clone() as Arc<dyn WalletServices>);
    pass(&line.store, 60).await;
    for _ in 0..3 {
        MonitorStorage::send_waiting_transactions(&line.store, Duration::ZERO)
            .await
            .unwrap();
    }
    assert_eq!(services.call_count("post_beef"), 0);
    assert_eq!(
        request(&line.store, &line.c).await.as_deref(),
        Some("unsent")
    );
    let history = history(&line.store, &line.c).await;
    assert_eq!(notes_of(&history, "notOfferedOverEnded"), 1, "{history}");
    let notes = history["notes"].as_array().unwrap();
    assert!(notes.iter().any(|note| note["ancestor"] == line.p.as_str()));
}
