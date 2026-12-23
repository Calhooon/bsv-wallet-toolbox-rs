//! The proof task's adoption (`adopt_unproven_transactions`) beside a held
//! proof row: a row completes only beside a proof this store has checked.
//! Beside one it has not, the adoption writes no link and no status and
//! reads no header; the row's request asks for its proof.
#![cfg(feature = "sqlite")]

use std::sync::Arc;

mod proof_fixture;
use proof_fixture::*;

const Y: u8 = 41;

/// A proof this store checked: the adoption links and completes the row,
/// and a proof-eligible request beside it, as before; no header read.
#[tokio::test]
async fn a_proof_this_store_checked_is_adopted_and_completed() {
    let headers = Arc::new(Headers::default());
    let w = w_store(Tracker::Refutes, &headers).await;
    held_at(&w, Y, "unproven", "wy", NOW).await;
    held_at(&w, Y + 1, "unproven", "wz", NOW).await;
    checked_proof_row(&w, Y).await;
    checked_proof_row(&w, Y + 1).await;
    proof_request(&w, Y + 1, "unmined", None).await;
    let out = w.adopt_unproven_transactions().await.unwrap();
    assert_eq!(out.linked_from_proven_txs, 2);
    assert_eq!(
        view(&w, Y).await,
        "wy:completed:linked | req none | checked 1"
    );
    assert_eq!(
        view(&w, Y + 1).await,
        "wz:completed:linked | req completed+link | checked 1"
    );
    assert_eq!(headers.reads(), 0);
}

/// Beside an unchecked proof no row completes, whatever request stands. A
/// row with no request gets one that asks, and so does a `completed` request
/// that names no proof row; any other keeps its word.
#[tokio::test]
async fn an_unchecked_proof_completes_no_row_at_the_adoption() {
    let headers = Arc::new(Headers::default());
    let w = w_store(Tracker::Confirms, &headers).await;
    let cells = [
        (51u8, Some("unmined"), "unmined"),
        (52, Some("nosend"), "nosend"),
        (53, Some("completed"), "unmined"),
        (54, None, "unmined"),
    ];
    for (n, word, _) in cells {
        held_at(&w, n, "unproven", &format!("w{n}"), NOW).await;
        proof_row(&w, n, OLD).await;
        if let Some(word) = word {
            proof_request(&w, n, word, None).await;
        }
    }
    w.adopt_unproven_transactions().await.unwrap();
    for (n, _, after) in cells {
        assert_eq!(
            view(&w, n).await,
            format!("w{n}:unproven:- | req {after} | checked 0")
        );
    }
    assert_eq!(headers.reads(), 0);
}
