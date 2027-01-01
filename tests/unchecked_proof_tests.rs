//! A PROOF THIS STORE HAS NOT CHECKED COMPLETES NOTHING AND OPENS NOTHING, by
//! every road that brings one (#942): one whose root the headers refute, and one
//! of a block that has not aged. T, L, A and B are those of
//! `common/mined_scene.rs`. Each cell is read beside the same cell with a proof
//! that is checked, which completes T and ends L.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/mined_net.rs"]
mod mined_net;
#[path = "common/mined_scene.rs"]
mod mined_scene;
#[path = "common/offer_clock.rs"]
mod offer_clock;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use async_trait::async_trait;
use bsv_rs::transaction::{ChainTracker, ChainTrackerError};
use bsv_rs::wallet::{ListOutputsArgs, OutputInclude, WalletInterface};
use bsv_wallet_toolbox_rs::{MonitorStorage, WalletStorageProvider};
use mined_scene::{scene, Scene};
use standing::*;

/// What is said of T's block.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Block {
    /// It is in the chain and has aged.
    Aged,
    /// The headers hold another root at its height.
    Refuted,
    /// No proof of its height is taken yet.
    Young,
}

/// Headers that hold every root but one at T's height.
struct Refuting;

#[async_trait]
impl ChainTracker for Refuting {
    async fn is_valid_root_for_height(&self, _: &str, at: u32) -> Result<bool, ChainTrackerError> {
        Ok(at != HEIGHT)
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(HEIGHT + 100)
    }
}

impl Block {
    async fn is_said_to(self, s: &Scene) {
        match self {
            Block::Aged => {}
            Block::Refuted => s.store.set_chain_tracker(Arc::new(Refuting)).await,
            Block::Young => MonitorStorage::set_max_acceptable_proof_height(&s.store, HEIGHT - 1)
                .await
                .unwrap(),
        }
    }
}

/// How many proofs of T the store holds.
async fn proofs(s: &Scene) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM proven_txs WHERE txid = ?")
        .bind(&s.t)
        .fetch_one(s.store.pool())
        .await
        .unwrap()
}

/// T gave its coins back and is mined; L, in `later`, spends one of them. T's
/// proof comes by `road`. What is read before it and after, and the proofs of T
/// that are held.
async fn beside_a_later_one(
    road: &str,
    (status, request): (&str, &str),
    later: Option<&str>,
    block: Block,
) -> (String, String, i64) {
    let mut s = scene().await;
    s.reads(status, request).await;
    if let Some(word) = later {
        s.pay_later(word).await;
    }
    block.is_said_to(&s).await;
    let before = s.read().await;
    if road == "a word" {
        seen(&s.store, &s.t).await;
    } else if road == "two days" {
        s.store.set_services(s.net.clone());
        let told = s.two_days_of(block != Block::Young).await;
        // The daily task says so of a proof the headers refute.
        let refuted = block == Block::Refuted && request == "nosend";
        assert_eq!(told.is_empty(), !refuted, "{told:?}");
        assert!(
            told.iter().all(|e| e.contains("InvalidMerkleRoot")),
            "{told:?}"
        );
    } else {
        s.proof_by(road).await;
    }
    (before, s.read().await, proofs(&s).await)
}

/// An output that nobody counts, whether its row is open or the status review
/// has closed it.
fn uncounted(read: &str) -> String {
    read.replace("open and not counted", "closed")
}

const LATER: [Option<&str>; 4] = [None, Some("unsigned"), Some("sending"), Some("unproven")];

/// By `road`, to a T that failed and one that reads `unfail`, its request
/// `request`, beside each L of `later`.
async fn completes_on_a_checked_proof_alone(road: &str, request: &str, later: &[Option<&str>]) {
    let mut wrong = Vec::new();
    for status in ["failed", "unfail"] {
        for later in later {
            for block in [Block::Aged, Block::Refuted, Block::Young] {
                let cell = beside_a_later_one(road, (status, request), *later, block);
                let (before, after, proofs) = cell.await;
                let right = match block {
                    Block::Aged => {
                        after.starts_with("T completed/")
                            && (later.is_none() || after.contains("| L failed/"))
                    }
                    _ => uncounted(&after) == uncounted(&before) && proofs == 0,
                };
                if !right {
                    wrong.push(format!(
                        "T {status}, L {later:?}, {block:?}: {before} -> {after}, {proofs} proofs"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{road}\n{}", wrong.join("\n"));
}

#[tokio::test]
async fn a_proof_handed_to_the_store() {
    completes_on_a_checked_proof_alone("push", "nosend", &LATER).await;
}

#[tokio::test]
async fn a_proof_the_proof_task_finds() {
    completes_on_a_checked_proof_alone("proof task", "unmined", &LATER).await;
}

/// A `MINED` frame is a node's word too, which brings T back as one with no proof
/// does (`SEEN_ON_NETWORK`): it waits for its proof, and L stands.
#[tokio::test]
async fn a_proof_the_stream_pushes() {
    for later in LATER {
        for block in [Block::Aged, Block::Refuted, Block::Young] {
            let failed = ("failed", "nosend");
            let (_, after, proofs) = beside_a_later_one("stream", failed, later, block).await;
            let (_, seen, _) = beside_a_later_one("a word", failed, later, block).await;
            assert!(seen.starts_with("T unproven/unmined"), "{seen}");
            match block {
                Block::Aged => assert!(after.starts_with("T completed/"), "{after}"),
                _ => assert_eq!((after, proofs), (seen, 0), "L {later:?}, {block:?}"),
            }
        }
    }
}

#[tokio::test]
async fn a_proof_internalize_action_brings() {
    completes_on_a_checked_proof_alone("internalize", "nosend", &LATER).await;
}

/// An L that is not signed is given up within the two days, whatever the proof.
const POSTED: [Option<&str>; 2] = [Some("sending"), Some("unproven")];

#[tokio::test]
async fn a_proof_the_daily_task_finds() {
    let later = [None, POSTED[0], POSTED[1]];
    completes_on_a_checked_proof_alone("two days", "nosend", &later).await;
}

/// With no request of T, its proof is asked for as that of what L lost to.
#[tokio::test]
async fn a_proof_asked_for_as_a_competitors() {
    completes_on_a_checked_proof_alone("two days", "none", &POSTED).await;
}

/// `internalizeAction` brings T where the store holds no row of it, its request
/// left or gone: refuted, nothing is written; not aged, T is a payment that waits
/// for its proof. L stands and holds its coins. Checked, L ends and its other coin
/// is free.
#[tokio::test]
async fn a_proof_internalize_action_brings_of_a_payment_the_store_has_no_row_of() {
    for request_word in ["nosend", "none"] {
        for block in [Block::Aged, Block::Refuted, Block::Young] {
            let mut s = scene().await;
            s.reads("failed", request_word).await;
            s.pay_later("unproven").await;
            for gone in [
                "DELETE FROM tx_labels_map WHERE transaction_id = \
                 (SELECT transaction_id FROM transactions WHERE txid = ?)",
                "DELETE FROM outputs WHERE transaction_id = \
                 (SELECT transaction_id FROM transactions WHERE txid = ?)",
                "DELETE FROM transactions WHERE txid = ?",
            ] {
                sql(&s.store, gone, &s.t).await;
            }
            block.is_said_to(&s).await;
            let told = s.internalized().await;
            let words: Option<String> =
                sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
                    .bind(&s.t)
                    .fetch_optional(s.store.pool())
                    .await
                    .unwrap();
            let read = (
                &*told,
                words.as_deref(),
                proofs(&s).await,
                &*s.row_of_later().await.0,
                s.holder(&s.b).await,
            );
            let want = match block {
                Block::Aged => ("accepted", Some("completed"), 1, "failed", "free"),
                Block::Refuted => ("refused by its root", None, 0, "unproven", "L"),
                Block::Young => ("accepted", Some("unproven"), 0, "unproven", "L"),
            };
            assert_eq!(read, want, "[{request_word}] {block:?}");
        }
    }
}

/// `listOutputs` with whole transactions builds the bundle of T's change and asks
/// for T's proof, for which T waits: only a checked one is kept and completes T.
#[tokio::test]
async fn a_proof_a_bundle_is_built_with() {
    for block in [Block::Aged, Block::Refuted, Block::Young] {
        let s = scene().await;
        s.reads("unproven", "unmined").await;
        s.store.set_services(s.net.clone());
        s.later_by(60).await;
        block.is_said_to(&s).await;
        let mut args: ListOutputsArgs = serde_json::from_str(r#"{"basket":"default"}"#).unwrap();
        args.include = Some(OutputInclude::EntireTransactions);
        s.w.list_outputs(args, APP).await.unwrap();
        assert!(s.net.asked(&s.t) > 0, "{block:?}: asked for");
        let want = match block {
            Block::Aged => ("completed", 1),
            _ => ("unproven", 0),
        };
        assert_eq!(
            (&*word(&s.store, &s.t).await, proofs(&s).await),
            want,
            "{block:?}"
        );
    }
}

/// A proof row whose root was never checked, beside a T that ended: the status
/// review asks the headers. Refuted, the proof goes and T stays as it is; not
/// aged, both stay.
#[tokio::test]
async fn a_held_proof_the_status_review_asks_about() {
    for status in ["failed", "unfail"] {
        for block in [Block::Aged, Block::Refuted, Block::Young] {
            let s = scene().await;
            s.reads(status, "none").await;
            let held = "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, \
                       merkle_path, raw_tx, created_at, updated_at) \
                       VALUES (?1, ?2, 0, ?3, ?1, ?4, ?5, datetime('now'), datetime('now'))";
            sqlx::query(held)
                .bind(&s.t)
                .bind(i64::from(HEIGHT))
                .bind("cc".repeat(32))
                .bind(mined_net::path(&s.t, HEIGHT).to_binary().unwrap())
                .bind(&s.raw)
                .execute(s.store.writer())
                .await
                .unwrap();
            block.is_said_to(&s).await;
            let before = s.read().await;
            MonitorStorage::review_status(&s.store).await.unwrap();
            let after = s.read().await;
            let (right, held) = match block {
                Block::Aged => (after.starts_with("T completed/"), 1),
                // One that failed gets a request the unfail task asks about.
                Block::Refuted => {
                    let after = after.replace("failed/unfail", "failed/none");
                    (uncounted(&after) == uncounted(&before), 0)
                }
                Block::Young => (uncounted(&after) == uncounted(&before), 1),
            };
            assert!(right, "T {status}, {block:?}: {before} -> {after}");
            assert_eq!(proofs(&s).await, held, "T {status}, {block:?}");
        }
    }
}
