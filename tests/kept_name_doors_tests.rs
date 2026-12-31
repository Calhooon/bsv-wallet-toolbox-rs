//! A service whose name reads as a kept word (`kept:<service>`): by no door that
//! hears a service is a row of `broadcast_seen` written under it. The refusal is
//! in the one write of a service's row; what a door makes of it is the door's
//! (here: an error, or a warning in the log). The doors of the memory itself, and
//! of a memory in a process: `broadcast_seen.rs`, `broadcast_memory.rs`.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/end_roads.rs"]
mod end_roads;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use bsv_wallet_toolbox_rs::services::mock::MockResponse;
use bsv_wallet_toolbox_rs::services::{
    ByIdAnswer, GetStatusForTxidsResult, Heard, Said, StatusWord, TxStatusDetail,
};
use bsv_wallet_toolbox_rs::{
    BroadcastOutcome, MonitorStorage, StorageSqlx, WalletStorageProvider, WalletStorageWriter,
};
use end_roads::*;
use standing::*;

const NAME: &str = "kept:ArcadeV2";

/// A payment that waits to be sent.
async fn waiting() -> (StorageSqlx, String) {
    let (store, w, _) = funded(1).await;
    let p = pay(&w, 1000).await;
    set_words(&store, &p, "sending", "unsent").await;
    (store, p)
}

/// Whether a row stands under a name that begins `kept:`.
async fn no_row(store: &StorageSqlx) {
    let rows: Vec<String> =
        sqlx::query_scalar("SELECT provider FROM broadcast_seen WHERE provider GLOB 'kept:*'")
            .fetch_all(store.pool())
            .await
            .unwrap();
    assert!(rows.is_empty(), "{rows:?}");
}

fn said(word: StatusWord) -> Said {
    Said {
        word: Some(word),
        ..Said::default()
    }
}

/// `mark_transaction_seen_on_network_by`, and a pushed `SEEN_ON_NETWORK`: over a
/// payment that waits and over one that is taken already. An error, and nothing
/// of the push is written.
#[tokio::test]
async fn a_pushed_take_leaves_no_row() {
    let (store, p) = waiting().await;
    for (row, request) in [("sending", "unsent"), ("unproven", "unmined")] {
        set_words(&store, &p, row, request).await;
        let told = store.mark_transaction_seen_on_network_by(&p, NAME).await;
        assert!(told.is_err(), "{told:?}");
        let word = said(StatusWord::SeenOnNetwork);
        let told = store.hear_pushed_word(&p, NAME, &word).await;
        assert!(told.is_err(), "{told:?}");
        no_row(&store).await;
    }
}

/// `mark_transaction_rejected_by`, and a pushed `REJECTED` and
/// `DOUBLE_SPEND_ATTEMPTED`.
#[tokio::test]
async fn a_pushed_refusal_leaves_no_row() {
    let (store, p) = waiting().await;
    for double_spend in [false, true] {
        let told = store.mark_transaction_rejected_by(&p, NAME, double_spend);
        told.await.unwrap();
    }
    for word in [StatusWord::Rejected, StatusWord::DoubleSpend] {
        let word = said(word);
        store.hear_pushed_word(&p, NAME, &word).await.unwrap();
    }
    no_row(&store).await;
}

/// A pushed word that applies nothing.
#[tokio::test]
async fn a_pushed_word_that_applies_nothing_leaves_no_row() {
    let (store, p) = waiting().await;
    let word = said(StatusWord::Received);
    store.hear_pushed_word(&p, NAME, &word).await.unwrap();
    no_row(&store).await;
}

/// `update_transaction_status_after_post`: a service of that name took the post.
#[tokio::test]
async fn the_words_of_a_post_leave_no_row() {
    let (store, p) = waiting().await;
    let mut took = common::base::accepted(&p);
    took.name = NAME.into();
    let told = store
        .update_transaction_status_after_post(&p, &BroadcastOutcome::Success, &[took], None)
        .await;
    assert!(told.is_err(), "{told:?}");
    no_row(&store).await;
}

/// The proof pass, a service of that name answering by the id.
#[tokio::test]
async fn an_answer_by_the_id_leaves_no_row() {
    let (store, p) = waiting().await;
    seen(&store, &p).await;
    let words = [StatusWord::SeenOnNetwork, StatusWord::Rejected];
    for (block, word) in (900_001..).zip(words) {
        let gate = store.set_max_acceptable_proof_height(block);
        gate.await.unwrap();
        pass(&store, 60 * 24).await;
        let answer = GetStatusForTxidsResult {
            heard: vec![Heard {
                txid: p.clone(),
                instance: NAME.into(),
                answer: ByIdAnswer::Says(said(word)),
            }],
            name: NAME.into(),
            status: "success".into(),
            error: None,
            results: vec![TxStatusDetail::new(&p, "known", None)],
        };
        let services = nobody_knows()
            .get_status_for_txids_response(MockResponse::Success(answer))
            .build();
        let services = Arc::new(services);
        store.set_services(services.clone());
        store.synchronize_transaction_statuses().await.unwrap();
        assert!(services.call_count("get_status_for_txids") > 0);
    }
    no_row(&store).await;
}
