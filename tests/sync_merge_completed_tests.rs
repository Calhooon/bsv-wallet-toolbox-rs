//! The sync's merge of a transaction row this store holds, beside a proof
//! row whose root this store has not checked: the merge takes the link and
//! leaves the status this store holds; `completed` is written by the status
//! review's pass once this store's tracker confirms the root (a refutation
//! takes the proof row and the link away, no tracker writes nothing). Beside a
//! proof this store had checked the merge of a newer row completes as it did,
//! and an older row, which changes no status, leaves that to the review.
//!
//! The road: a manager's drain from a local reader (`sync_from_reader`),
//! the reader holding proof rows, requests reading `completed` and its own
//! rows of the txids reading `completed` and linked. Three shapes: older rows
//! under other references (merged onto the held rows by txid), the same
//! references with an older row (the merge of proof evidence), the same
//! references with a newer row (the merge of ordinary properties).
#![cfg(feature = "sqlite")]

use std::sync::Arc;

use bsv_wallet_toolbox_rs::storage::MonitorStorage;
use bsv_wallet_toolbox_rs::StorageSqlx;

mod proof_fixture;
mod sync_drain;
use proof_fixture::*;
use sync_drain::*;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Shape {
    /// The reader's rows older, under other references.
    OtherRefs,
    /// The same references, the reader's rows older (the merge of proof
    /// evidence).
    SameRefsOlder,
    /// The same references, the reader's rows newer (the merge of ordinary
    /// properties).
    SameRefsNewer,
}

/// W's row of transaction `n` (`status`, `reference`), its change output of
/// 1000 spendable as `spendable`.
async fn held(s: &StorageSqlx, n: u8, status: &str, reference: &str, spendable: i64) {
    let t = held_at(s, n, status, reference, NOW).await;
    exec(
        s,
        &format!("UPDATE outputs SET spendable = {spendable} WHERE transaction_id = {t}"),
    )
    .await;
}

/// The fixture's view of `n`, and its output's spendable flag.
async fn seen(s: &StorageSqlx, n: u8) -> String {
    let spendable = count(
        s,
        &format!(
            "SELECT COALESCE(SUM(spendable), 0) FROM outputs WHERE txid = '{}'",
            mined(n).0
        ),
    )
    .await;
    format!("{} | spendable {spendable}", view(s, n).await)
}

/// The drain of the reader's rows of X (held `failed`) and Y (held
/// `unproven`) into W in `shape`, then W's status review under `tracker`.
/// Returns the views after the drain and after the review, and the header
/// reads of each.
async fn cell(shape: Shape, tracker: Tracker, checked_here: bool) -> [String; 4] {
    let (x, y) = (11u8, 12u8);
    let headers = Arc::new(Headers::default());
    if tracker == Tracker::Confirms {
        for n in [x, y] {
            headers.carry(n);
        }
    }
    let w = w_store(tracker, &headers).await;
    held(&w, x, "failed", "wx", 0).await;
    held(&w, y, "unproven", "wy", 1).await;
    if checked_here {
        for n in [x, y] {
            checked_proof_row(&w, n).await;
        }
    }
    let r = r_store().await;
    let stamp = match shape {
        Shape::SameRefsNewer => LATER,
        _ => OLD,
    };
    for (n, own) in [(x, "wx"), (y, "wy")] {
        let reference = if shape == Shape::OtherRefs {
            own.replace('w', "r")
        } else {
            own.to_string()
        };
        reader_rows(&r, n, &reference, stamp, "completed", true, true).await;
    }
    drain(&w, r).await;
    let drain_reads = headers.reads();
    let after_drain = format!("X {} || Y {}", seen(&w, x).await, seen(&w, y).await);
    MonitorStorage::review_status(&*w).await.unwrap();
    let after_review = format!("X {} || Y {}", seen(&w, x).await, seen(&w, y).await);
    let review_reads = headers.reads() - drain_reads;
    println!(
        "WITNESS {shape:?} tracker {tracker:?} checked_here {checked_here}\n  after the drain ({drain_reads} header reads): {after_drain}\n  after the review ({review_reads} header reads): {after_review}"
    );
    [
        after_drain,
        drain_reads.to_string(),
        after_review,
        review_reads.to_string(),
    ]
}

/// The drain leaves W's own rows where they were (`failed`, `unproven`),
/// each now carrying the link, under W's reference.
fn assert_drain_leaves_status(shape: Shape, v: &[String; 4]) {
    assert_eq!(v[1], "0", "the drain read no header: {}", v[0]);
    // The held row is found by its txid, so no second row is made.
    assert!(v[0].contains("X wx:failed:linked |"), "{shape:?} {}", v[0]);
    assert!(
        v[0].contains("Y wy:unproven:linked |"),
        "{shape:?} {}",
        v[0]
    );
    assert!(v[0].contains("checked 0"), "{}", v[0]);
}

const SHAPES: [Shape; 3] = [Shape::OtherRefs, Shape::SameRefsOlder, Shape::SameRefsNewer];

#[tokio::test]
async fn a_drain_leaves_the_held_status_and_a_confirming_tracker_completes_both() {
    for shape in SHAPES {
        let v = cell(shape, Tracker::Confirms, false).await;
        assert_drain_leaves_status(shape, &v);
        assert!(v[2].contains("wx:completed:linked"), "{}", v[2]);
        assert!(v[2].contains("wy:completed:linked"), "{}", v[2]);
        assert!(
            !v[2].contains(":failed") && !v[2].contains(":unproven"),
            "{}",
            v[2]
        );
        // The failed row completed as every checked proof completes one: its
        // output, which nothing spent, counts again.
        assert!(
            v[2].starts_with("X ") && v[2].contains("checked 1 | spendable 1 ||"),
            "{}",
            v[2]
        );
        assert_eq!(v[3], "2", "one header read per proof");
    }
}

#[tokio::test]
async fn a_refuting_tracker_clears_both_links_and_leaves_the_failed_row_failed() {
    for shape in SHAPES {
        let v = cell(shape, Tracker::Refutes, false).await;
        assert_drain_leaves_status(shape, &v);
        // A refuted proof brings no failed row back: its request is asked of
        // a provider by the unfail task. The live row's goes on asking.
        assert!(
            v[2].contains("X wx:failed:- | req unfail | checked 0 | spendable 0 ||"),
            "{}",
            v[2]
        );
        assert!(v[2].contains("Y wy:unproven:- | req unmined |"), "{}", v[2]);
        assert!(
            !v[2].contains("wx:completed") && !v[2].contains("wy:completed"),
            "{}",
            v[2]
        );
    }
}

#[tokio::test]
async fn with_no_tracker_the_review_writes_nothing() {
    for shape in SHAPES {
        let v = cell(shape, Tracker::None, false).await;
        assert_drain_leaves_status(shape, &v);
        assert_eq!(v[0], v[2], "the review wrote nothing");
    }
}

#[tokio::test]
async fn beside_a_proof_this_store_had_checked_a_newer_row_completes_in_the_merge() {
    let v = cell(Shape::SameRefsNewer, Tracker::Refutes, true).await;
    assert_eq!(v[1], "0", "{}", v[0]);
    assert!(v[0].contains("X wx:completed:linked"), "{}", v[0]);
    assert!(v[0].contains("Y wy:completed:linked"), "{}", v[0]);
    assert_eq!(v[3], "0", "a checked proof costs no header read");
}

/// An older row brings its link and no status; the review completes the row
/// on the proof this store had checked, asking no header.
#[tokio::test]
async fn beside_a_proof_this_store_had_checked_an_older_row_leaves_it_to_the_review() {
    let v = cell(Shape::SameRefsOlder, Tracker::Refutes, true).await;
    assert_eq!(v[1], "0", "{}", v[0]);
    assert!(v[0].contains("X wx:failed:linked"), "{}", v[0]);
    assert!(v[0].contains("Y wy:unproven:linked"), "{}", v[0]);
    assert!(v[2].contains("X wx:completed:linked"), "{}", v[2]);
    assert!(v[2].contains("Y wy:completed:linked"), "{}", v[2]);
    assert_eq!(v[3], "0", "a checked proof costs no header read");
}

/// W holds X `failed` beside its own request `invalid` and Y `nosend` beside
/// a `nosend` request. The drain keeps both words of both and links both rows
/// to an unchecked proof, reading no header. The review then asks about each
/// linked proof: confirmed, the row completes; refuted, its link goes and it
/// keeps its status; with no tracker nothing moves.
#[tokio::test]
async fn a_held_request_keeps_its_word_beside_the_link_the_drain_brings() {
    let (x, y) = (21u8, 22u8);
    for tracker in [Tracker::Confirms, Tracker::Refutes, Tracker::None] {
        let headers = Arc::new(Headers::default());
        let w = w_store(tracker, &headers).await;
        let r = r_store().await;
        for (n, status, req) in [(x, "failed", "invalid"), (y, "nosend", "nosend")] {
            if tracker == Tracker::Confirms {
                headers.carry(n);
            }
            let reference = format!("w{n}");
            held(&w, n, status, &reference, 0).await;
            proof_request(&w, n, req, None).await;
            reader_rows(&r, n, &reference, OLD, "completed", true, true).await;
        }
        drain(&w, r).await;
        let drained = format!("X {} || Y {}", seen(&w, x).await, seen(&w, y).await);
        assert_eq!(headers.reads(), 0, "the drain read no header");
        MonitorStorage::review_status(&*w).await.unwrap();
        let reviewed = format!("X {} || Y {}", seen(&w, x).await, seen(&w, y).await);
        println!("WITNESS linked {tracker:?}\n  after the drain: {drained}\n  after the review: {reviewed}");
        assert!(
            drained.contains("w21:failed:linked | req invalid |"),
            "{drained}"
        );
        assert!(
            drained.contains("w22:nosend:linked | req nosend |"),
            "{drained}"
        );
        let (reads, words) = match tracker {
            Tracker::Confirms => (
                2,
                [
                    "w21:completed:linked | req completed+link |",
                    "w22:completed:linked | req completed+link |",
                ],
            ),
            Tracker::Refutes => (
                2,
                ["w21:failed:- | req unfail |", "w22:nosend:- | req nosend |"],
            ),
            Tracker::None => (
                0,
                [
                    "w21:failed:linked | req invalid |",
                    "w22:nosend:linked | req nosend |",
                ],
            ),
        };
        assert!(
            words.iter().all(|word| reviewed.contains(word)),
            "{reviewed}"
        );
        assert_eq!(headers.reads(), reads);
    }
}
