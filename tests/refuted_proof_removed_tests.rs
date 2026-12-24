//! A proof row this store has not checked, linked by a transaction that is
//! not `completed` beside no request or one no task asks, whose root this
//! store's tracker refutes: the status review's pass removes the proof row
//! and its record, clears the link and leaves the words, and where the txid
//! holds no request it makes one that asks for the proof. When the headers
//! arrive, the proof task brings the proof, the store funnel checks and
//! records it, and the row completes.
#![cfg(feature = "sqlite")]

use std::sync::Arc;

use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::StorageSqlx;

mod proof_fixture;
use proof_fixture::*;

/// `n` held `status` under `wy`, linked to an unchecked proof row, beside a
/// request reading `word` where one is given.
async fn linked(
    tracker: Tracker,
    n: u8,
    status: &str,
    word: Option<&str>,
) -> (Arc<StorageSqlx>, Arc<Headers>) {
    let headers = Arc::new(Headers::default());
    if tracker == Tracker::Confirms {
        headers.carry(n);
    }
    let w = w_store(tracker, &headers).await;
    let t = held_at(&w, n, status, "wy", NOW).await;
    let p = proof_row(&w, n, OLD).await;
    exec(
        &w,
        &format!("UPDATE transactions SET proven_tx_id = {p} WHERE transaction_id = {t}"),
    )
    .await;
    if let Some(word) = word {
        proof_request(&w, n, word, None).await;
    }
    (w, headers)
}

async fn all(w: &StorageSqlx, n: u8) -> String {
    format!("{} | {}", view(w, n).await, proof_state(w, n).await)
}

/// Two full cycles (review, proof task, review, proof task) read one header
/// in all; then the headers arrive.
#[tokio::test]
async fn a_refuted_proof_a_row_links_is_removed_and_asked_once() {
    let n = 72;
    let (w, headers) = linked(Tracker::Refutes, n, "unproven", None).await;
    for _ in 0..2 {
        MonitorStorage::review_status(&*w).await.unwrap();
        w.synchronize_transaction_statuses().await.unwrap();
    }
    assert_eq!(headers.reads(), 1, "one header read in all");
    assert_eq!(
        all(&w, n).await,
        "wy:unproven:- | req unmined | checked 0 | proof rows 0 record none"
    );

    headers.carry(n);
    w.set_services(Arc::new(chain_holds(n)));
    // The proof is asked for at the next new block.
    let next = w.max_acceptable_proof_height().await.unwrap() + 1;
    w.set_max_acceptable_proof_height(next).await.unwrap();
    w.synchronize_transaction_statuses().await.unwrap();
    MonitorStorage::review_status(&*w).await.unwrap();
    assert_eq!(
        all(&w, n).await,
        "wy:completed:linked | req completed+link | checked 1 | proof rows 1 record checked"
    );
}

/// Beside a request whose word no proof, send or unfail task asks, the
/// refuted proof row and its record are removed, the row keeps its status
/// with its link cleared, and the request keeps its word. A second review
/// reads no header.
#[tokio::test]
async fn beside_a_request_no_task_asks_the_row_and_the_request_keep_their_words() {
    let mut n = 73u8;
    for word in ["nosend", "doubleSpend", "notFound"] {
        for status in ["unproven", "nosend", "sending"] {
            n += 1;
            let (w, headers) = linked(Tracker::Refutes, n, status, Some(word)).await;
            MonitorStorage::review_status(&*w).await.unwrap();
            MonitorStorage::review_status(&*w).await.unwrap();
            let after = all(&w, n).await;
            assert_eq!(headers.reads(), 1);
            assert_eq!(
                after,
                format!("wy:{status}:- | req {word} | checked 0 | proof rows 0 record none")
            );
        }
    }
}

/// The linked kind under each tracker: confirmed, the row and the request
/// `completed` with the note of its former word; no tracker, nothing.
#[tokio::test]
async fn a_linked_row_beside_a_request_no_task_asks_is_a_candidate_of_the_pass() {
    for (n, status, word) in [(21u8, "failed", "invalid"), (22, "nosend", "nosend")] {
        let (w, headers) = linked(Tracker::Confirms, n, status, Some(word)).await;
        MonitorStorage::review_status(&*w).await.unwrap();
        assert_eq!(
            all(&w, n).await,
            "wy:completed:linked | req completed+link | checked 1 | proof rows 1 record checked"
        );
        assert_eq!(headers.reads(), 1);
        let history = history(&w, n).await;
        assert!(history.contains("linkedProofCompletesRequest"), "{history}");
        assert!(
            history.contains(&format!("\"was\":\"{word}\"")),
            "{history}"
        );

        let (w, _) = linked(Tracker::None, n, status, Some(word)).await;
        let start = all(&w, n).await;
        MonitorStorage::review_status(&*w).await.unwrap();
        assert_eq!(all(&w, n).await, start);
    }
}

/// Refuted beside the wallet's own `failed` row, released on no evidence:
/// the row stays `failed` and its request reads `unfail`, the unfail task's
/// to ask about, but not beside `doubleSpend`. A received `failed` row
/// stays, and beside it alone no request is made.
#[tokio::test]
async fn a_refuted_link_of_a_failed_row_is_read_by_the_rows_state() {
    let cells = [
        (31u8, Some("invalid"), true, "wy:failed:- | req unfail"),
        (32, None, true, "wy:failed:- | req unfail"),
        (
            33,
            Some("doubleSpend"),
            true,
            "wy:failed:- | req doubleSpend",
        ),
        (34, Some("invalid"), false, "wy:failed:- | req invalid"),
        (35, None, false, "wy:failed:- | req none"),
    ];
    for (n, word, outgoing, end) in cells {
        let (w, headers) = linked(Tracker::Refutes, n, "failed", word).await;
        if !outgoing {
            exec(&w, "UPDATE transactions SET is_outgoing = 0").await;
        }
        for _ in 0..2 {
            MonitorStorage::review_status(&*w).await.unwrap();
        }
        assert_eq!(
            all(&w, n).await,
            format!("{end} | checked 0 | proof rows 0 record none"),
            "request {word:?}, outgoing {outgoing}"
        );
        assert_eq!(headers.reads(), 1);
    }
}
