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
use std::time::Duration;

use bsv_rs::transaction::{ChainTracker, ChainTrackerError, MockChainTracker};

use super::checked_evidence_tests::{checked, r_recorded, take, z_r_proven_unrecorded};
use super::competitor_proof::TakeApplied;
use super::held_receipt_scope_tests::{
    p_raw, r_raw, read, seed, write_word, Cell, Writer, HEIGHT, P_HEIGHT,
};
use super::reorg_tests::txid_of;
use super::void_lineage_tests::serving;
use super::StorageSqlx;
use crate::monitor::ArcadeEventsTask;
use crate::services::{
    BlockHeader, FiatCurrency, GetBeefResult, GetMerklePathResult, GetRawTxResult,
    GetStatusForTxidsResult, GetUtxoStatusOutputFormat, GetUtxoStatusResult, NLockTimeInput,
    PostBeefResult, UtxoVerdict, WalletServices,
};
use crate::storage::traits::{MonitorStorage, WalletStorageProvider};

/// A tracker no frame may ask.
pub(crate) struct PanickingTracker;

#[async_trait::async_trait]
impl ChainTracker for PanickingTracker {
    async fn is_valid_root_for_height(
        &self,
        _root: &str,
        _height: u32,
    ) -> std::result::Result<bool, ChainTrackerError> {
        panic!("the frame's path asked the tracker of a root")
    }

    async fn current_height(&self) -> std::result::Result<u32, ChainTrackerError> {
        panic!("the frame's path asked the tracker its height")
    }
}

/// Services that panic at every call: no frame may make one.
pub(crate) struct PanickingServices;

#[async_trait::async_trait]
impl WalletServices for PanickingServices {
    async fn get_chain_tracker(&self) -> crate::Result<&dyn ChainTracker> {
        panic!("the frame's path called get_chain_tracker")
    }
    async fn get_height(&self) -> crate::Result<u32> {
        panic!("the frame's path called get_height")
    }
    async fn get_header_for_height(&self, _height: u32) -> crate::Result<Vec<u8>> {
        panic!("the frame's path called get_header_for_height")
    }
    async fn hash_to_header(&self, _hash: &str) -> crate::Result<BlockHeader> {
        panic!("the frame's path called hash_to_header")
    }
    async fn get_raw_tx(&self, _txid: &str, _use_next: bool) -> crate::Result<GetRawTxResult> {
        panic!("the frame's path called get_raw_tx")
    }
    async fn get_merkle_path(
        &self,
        _txid: &str,
        _use_next: bool,
    ) -> crate::Result<GetMerklePathResult> {
        panic!("the frame's path called get_merkle_path")
    }
    async fn post_beef(
        &self,
        _beef: &[u8],
        _txids: &[String],
    ) -> crate::Result<Vec<PostBeefResult>> {
        panic!("the frame's path called post_beef")
    }
    async fn get_utxo_status(
        &self,
        _output: &str,
        _output_format: Option<GetUtxoStatusOutputFormat>,
        _outpoint: Option<&str>,
        _use_next: bool,
    ) -> crate::Result<GetUtxoStatusResult> {
        panic!("the frame's path called get_utxo_status")
    }
    async fn get_status_for_txids(
        &self,
        _txids: &[String],
        _use_next: bool,
    ) -> crate::Result<GetStatusForTxidsResult> {
        panic!("the frame's path called get_status_for_txids")
    }
    async fn get_bsv_exchange_rate(&self) -> crate::Result<f64> {
        panic!("the frame's path called get_bsv_exchange_rate")
    }
    async fn get_fiat_exchange_rate(
        &self,
        _currency: FiatCurrency,
        _base: Option<FiatCurrency>,
    ) -> crate::Result<f64> {
        panic!("the frame's path called get_fiat_exchange_rate")
    }
    fn hash_output_script(&self, _script: &[u8]) -> String {
        panic!("the frame's path called hash_output_script")
    }
    async fn is_utxo(&self, _txid: &str, _vout: u32, _locking_script: &[u8]) -> UtxoVerdict {
        panic!("the frame's path called is_utxo")
    }
    async fn n_lock_time_is_final(&self, _n_lock_time: u32) -> crate::Result<bool> {
        panic!("the frame's path called n_lock_time_is_final")
    }
    async fn n_lock_time_is_final_for_tx(&self, _input: NLockTimeInput) -> crate::Result<bool> {
        panic!("the frame's path called n_lock_time_is_final_for_tx")
    }
    async fn get_beef(&self, _txid: &str, _known_txids: &[String]) -> crate::Result<GetBeefResult> {
        panic!("the frame's path called get_beef")
    }
}

/// The frame, through the task's handler, under a tracker and services
/// that panic if the frame's path calls them; its answer (anything
/// updated).
async fn seen_frame(c: &Cell) -> bool {
    c.s.set_chain_tracker(Arc::new(PanickingTracker)).await;
    WalletStorageProvider::set_services(&c.s, Arc::new(PanickingServices));
    let trigger = AtomicBool::new(false);
    ArcadeEventsTask::<StorageSqlx>::apply_status_event(&c.s, &c.p, "SEEN_ON_NETWORK", &trigger)
        .await
        .unwrap()
}

/// The send-waiting pass, with the seed's tracker back (R's root at
/// `HEIGHT`, P's at `P_HEIGHT`, no other) and services whose post accepts
/// P by name.
async fn send_waiting_pass(c: &Cell) {
    let mut tracker = MockChainTracker::new(1000);
    tracker.add_root(HEIGHT, txid_of(&r_raw()));
    tracker.add_root(P_HEIGHT, c.p.clone());
    c.s.set_chain_tracker(Arc::new(tracker)).await;
    WalletStorageProvider::set_services(
        &c.s,
        Arc::new(serving(&p_raw(), None).post_beef_success().build()),
    );
    sqlx::query("UPDATE proven_tx_reqs SET created_at = datetime('now', '-1 hours'), updated_at = datetime('now', '-1 hours')")
        .execute(c.s.writer())
        .await
        .unwrap();
    c.s.send_waiting_transactions(Duration::ZERO).await.unwrap();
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

/// Beside a competitor's checked proof the frame lifts no row and moves
/// no word: the take is refused, its note on the request.
#[tokio::test]
async fn a_seen_frame_beside_a_checked_competitor_proof_lifts_nothing() {
    let c = seed("sending").await;
    let r = r_recorded(&c).await;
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
/// asks nobody and waits: no row raised, no record written, the waiting
/// note (`takeNotCounted`, why `storedProofNotChecked`). The send-waiting
/// pass then asks the tracker before its own take: the root confirmed, the
/// take is refused and the root recorded; refuted, the take is applied.
#[tokio::test]
async fn a_seen_frame_beside_an_unchecked_competitor_proof_waits_for_the_pass() {
    // (the tracker's answer in the pass, R's proof height, lifted by the pass)
    for (label, height, healed) in [("confirms", HEIGHT, false), ("refutes", 950, true)] {
        let c = seed("sending").await;
        let r = z_r_proven_unrecorded(&c, height).await;
        assert!(!seen_frame(&c).await, "{label}: the frame waits");
        let got = read(&c).await;
        assert_eq!(
            (got.x_row.as_str(), got.y_row.as_str()),
            ("sending", "sending"),
            "{label}: {got:?}"
        );
        let (status, notes) = request(&c, "takeNotCounted").await;
        assert_eq!(status, "unsent", "{label}");
        assert_eq!(notes.len(), 1, "{label}: {notes:?}");
        assert_eq!(notes[0]["why"], "storedProofNotChecked", "{label}");
        assert_eq!(notes[0]["competitor"], r.as_str(), "{label}");
        assert!(!checked(&c, &r).await, "{label}: no record");
        assert!(seen_by(&c).await.is_empty(), "{label}: no take recorded");

        send_waiting_pass(&c).await;
        let got = read(&c).await;
        let want = if healed { "unproven" } else { "sending" };
        assert_eq!(
            (got.x_row.as_str(), got.y_row.as_str()),
            (want, want),
            "{label}: after the pass {got:?}"
        );
        let (status, notes) = request(&c, "takeNotCounted").await;
        if healed {
            assert_eq!(status, "unmined", "{label}");
            assert_eq!(notes.len(), 1, "{label}: {notes:?}");
        } else {
            assert_ne!(status, "unmined", "{label}");
            assert_eq!(notes.len(), 2, "{label}: {notes:?}");
            assert!(notes[1]["why"].is_null(), "{label}: refused, {notes:?}");
            assert!(checked(&c, &r).await, "{label}: the root recorded");
        }
    }
}

/// Beside no competitor, with two rows of the txid (the wallet's action
/// failed by the undelivered retire, its inputs locked; a receipt held):
/// the frame does what the door's take does, row by row and word by word.
#[tokio::test]
async fn a_seen_frame_with_no_competitor_is_the_doors_take_for_each_row() {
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

/// X's action released by its own abort, no live row beside it, its
/// request as `req` (`gone`: deleted, as the purge does).
async fn released(req: &str) -> Cell {
    let c = seed("sending").await;
    assert!(write_word(&c, Writer::Abort).await);
    sqlx::query("UPDATE transactions SET status = 'failed' WHERE transaction_id = ?")
        .bind(c.y_row)
        .execute(c.s.writer())
        .await
        .unwrap();
    let sql = if req == "gone" {
        "DELETE FROM proven_tx_reqs WHERE txid = ?1 AND ?2 = 'gone'"
    } else {
        "UPDATE proven_tx_reqs SET status = ?2 WHERE txid = ?1"
    };
    sqlx::query(sql)
        .bind(&c.p)
        .bind(req)
        .execute(c.s.writer())
        .await
        .unwrap();
    c
}

/// X's coin C: spendable, and whether X's action spends it.
async fn coin(c: &Cell) -> (bool, bool) {
    sqlx::query_as(
        "SELECT spendable, COALESCE(spent_by = ?, 0) FROM outputs \
         WHERE txid = ? AND vout = 0 AND user_id = ?",
    )
    .bind(c.x_row)
    .bind(super::reorg_tests::COINBASE_TXID)
    .bind(c.x.user_id.unwrap())
    .fetch_one(c.s.pool())
    .await
    .unwrap()
}

/// Beside a `failed` outgoing row released on no evidence, and no live row,
/// the frame recovers the row and spends its input again as the door's take
/// does, whatever became of the request; a replay then lifts nothing.
#[tokio::test]
async fn a_seen_frame_recovers_a_released_row_as_the_doors_take_does() {
    for req in ["invalid", "unmined", "completed", "gone"] {
        let framed = released(req).await;
        assert_eq!(coin(&framed).await, (true, false), "{req}: released");
        assert!(seen_frame(&framed).await, "{req}: the frame lifted the row");

        let taken = released(req).await;
        assert_eq!(take(&taken).await, TakeApplied::Applied, "{req}");

        let got = read(&framed).await;
        assert_eq!(got, read(&taken).await, "{req}");
        assert_eq!(got.x_row, "unproven", "{req}");
        assert_eq!(coin(&framed).await, (false, true), "{req}: spent again");
        assert_eq!(coin(&taken).await, (false, true), "{req}");
        assert_eq!(seen_by(&framed).await, vec!["ArcadeV2".to_string()]);
        assert!(!seen_frame(&framed).await, "{req}: a replay lifts nothing");
    }
}

/// Beside a `failed` outgoing row with a `spent-proven` verdict on record
/// the frame is refused, as the door's take is: the row stays, and no
/// `seen` is recorded over the evidence.
#[tokio::test]
async fn a_seen_frame_records_nothing_over_a_proven_spent_verdict() {
    for req in ["unmined", "gone"] {
        for by_frame in [true, false] {
            let c = released(req).await;
            sqlx::query(
                "INSERT INTO locked_input_checks (output_id, attempts, last_verdict) \
                 SELECT output_id, 1, 'spent-proven' FROM outputs \
                 WHERE txid = ? AND vout = 0 AND user_id = ?",
            )
            .bind(super::reorg_tests::COINBASE_TXID)
            .bind(c.x.user_id.unwrap())
            .execute(c.s.writer())
            .await
            .unwrap();
            if by_frame {
                assert!(!seen_frame(&c).await, "{req}");
            } else {
                let refused = TakeApplied::Refused { competitor: None };
                assert_eq!(take(&c).await, refused, "{req}");
            }
            assert_eq!(read(&c).await.x_row, "failed", "{req} {by_frame}");
            assert!(seen_by(&c).await.is_empty(), "{req} {by_frame}");
        }
    }
}
