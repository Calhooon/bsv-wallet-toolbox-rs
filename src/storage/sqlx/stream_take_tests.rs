//! A stream frame that says the network has seen a transaction is a take,
//! through the one write that applies a take (`competitor_proof::apply_take_on`),
//! driven through the event task's own handler
//! (`ArcadeEventsTask::apply_status_event`).
//!
//! The store of `held_receipt_scope_tests`: X's action P `sending` spending
//! X's coin C, Y's received row of P held `sending`; R, Z's other spend of
//! C, where a cell stores it.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use super::checked_evidence_tests::{checked, take, z_r_proven_unrecorded, ErringTracker};
use super::competitor_proof::TakeApplied;
use super::held_receipt_scope_tests::{
    r_raw, read, seed, write_word, z_spends_c, Cell, Writer, HEIGHT,
};
use super::reorg_tests::{single_leaf_bump, txid_of};
use super::StorageSqlx;
use crate::monitor::ArcadeEventsTask;

/// The frame, through the task's handler; its answer (anything updated).
async fn seen_frame(c: &Cell) -> bool {
    let trigger = AtomicBool::new(false);
    ArcadeEventsTask::<StorageSqlx>::apply_status_event(&c.s, &c.p, "SEEN_ON_NETWORK", &trigger)
        .await
        .unwrap()
}

/// P's request: its word and its notes whose `what` is `what`.
async fn request(c: &Cell, what: &str) -> (String, Vec<serde_json::Value>) {
    let (status, history): (String, String) =
        sqlx::query_as("SELECT status, history FROM proven_tx_reqs WHERE txid = ?")
            .bind(&c.p)
            .fetch_one(c.s.pool())
            .await
            .unwrap();
    let history: serde_json::Value = serde_json::from_str(&history).unwrap();
    let notes = history["notes"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|n| n["what"] == what)
        .collect();
    (status, notes)
}

/// The providers whose `seen` the store records for P.
async fn seen_by(c: &Cell) -> Vec<String> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT provider, status FROM broadcast_seen WHERE txid = ? ORDER BY provider",
    )
    .bind(&c.p)
    .fetch_all(c.s.pool())
    .await
    .unwrap();
    rows.into_iter()
        .filter(|(_, status)| status == "seen")
        .map(|(provider, _)| provider)
        .collect()
}

/// R stored with a proof this store checked (its root recorded).
async fn r_checked(c: &Cell) -> String {
    z_spends_c(&c.s, "unproven").await;
    let r = txid_of(&r_raw());
    c.s.ingest_merkle_proof(
        &r,
        &single_leaf_bump(HEIGHT, &r),
        HEIGHT,
        &"0".repeat(64),
        None,
    )
    .await
    .unwrap();
    assert!(checked(c, &r).await);
    r
}

/// Beside a competitor's checked proof the frame lifts no row and moves
/// no word: the take is refused, its note on the request.
#[tokio::test]
async fn a_seen_frame_beside_a_checked_competitor_proof_lifts_nothing() {
    let c = seed("sending").await;
    let r = r_checked(&c).await;
    assert!(!seen_frame(&c).await);
    let got = read(&c).await;
    assert_eq!(
        (got.x_row.as_str(), got.y_row.as_str()),
        ("sending", "sending"),
        "{got:?}"
    );
    let (status, notes) = request(&c, "takeNotCounted").await;
    assert_eq!(status, "unsent");
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert_eq!(notes[0]["competitor"], r.as_str());
    assert!(seen_by(&c).await.is_empty(), "no take recorded");
}

/// Beside a stored competitor proof with no root-check record the frame
/// asks the tracker: confirmed, refused and the root recorded; refuted,
/// applied; unanswered, it waits (`takeNotCounted`, `trackerNotAnswered`).
#[tokio::test]
async fn a_seen_frame_beside_an_unchecked_competitor_proof_asks_the_tracker() {
    // (tracker answer, R's proof height, rows lifted, why on the note)
    for (label, height, lifted, why) in [
        ("confirms", HEIGHT, false, None),
        ("refutes", 950, true, None),
        ("errs", HEIGHT, false, Some("trackerNotAnswered")),
    ] {
        let c = seed("sending").await;
        let r = z_r_proven_unrecorded(&c, height).await;
        if label == "errs" {
            c.s.set_chain_tracker(Arc::new(ErringTracker)).await;
        }
        assert_eq!(seen_frame(&c).await, lifted, "{label}");
        let got = read(&c).await;
        let want = if lifted { "unproven" } else { "sending" };
        assert_eq!(
            (got.x_row.as_str(), got.y_row.as_str()),
            (want, want),
            "{label}: {got:?}"
        );
        let (status, notes) = request(&c, "takeNotCounted").await;
        assert_eq!(status, if lifted { "unmined" } else { "unsent" }, "{label}");
        match (lifted, why) {
            (true, _) => assert!(notes.is_empty(), "{label}: {notes:?}"),
            (false, Some(why)) => {
                assert_eq!(notes.len(), 1, "{label}: {notes:?}");
                assert_eq!(notes[0]["why"], why, "{label}");
                assert!(!checked(&c, &r).await, "{label}: no record");
            }
            (false, None) => {
                assert_eq!(notes.len(), 1, "{label}: {notes:?}");
                assert!(checked(&c, &r).await, "{label}: the root recorded");
            }
        }
    }
}

/// Beside no competitor, with two users' rows of the txid (X's action
/// failed by the undelivered retire, its inputs locked; Y's receipt held):
/// the frame does what the door's take does, row by row and word by word.
#[tokio::test]
async fn a_seen_frame_with_no_competitor_is_the_doors_take_for_each_user() {
    let framed = seed("sending").await;
    assert!(write_word(&framed, Writer::Retire).await);
    assert!(seen_frame(&framed).await);

    let taken = seed("sending").await;
    assert!(write_word(&taken, Writer::Retire).await);
    assert_eq!(take(&taken).await, TakeApplied::Applied);

    let (f, t) = (read(&framed).await, read(&taken).await);
    assert_eq!(f, t);
    assert_eq!(
        (f.x_row.as_str(), f.y_row.as_str()),
        ("failed", "unproven"),
        "{f:?}"
    );
    assert_eq!(request(&framed, "").await.0, request(&taken, "").await.0);
    assert_eq!(request(&framed, "").await.0, "unmined");
    assert_eq!(seen_by(&framed).await, vec!["ArcadeV2".to_string()]);
}
