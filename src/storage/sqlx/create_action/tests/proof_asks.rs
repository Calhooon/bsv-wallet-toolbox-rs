use super::super::broadcast::rebuild_beef_for_broadcast;
use super::super::test_support::{
    backdate_tx, beef_txids, seed_proven_chain_tx, seed_unproven_tx, synth_bump, synth_chain,
};
use super::*;
use crate::services::mock::{MockResponse, MockWalletServices};
use crate::services::traits::{BlockHeader, GetMerklePathResult};
use crate::storage::beef_verification::verify_beef_merkle_proofs;
use crate::storage::{
    BeefVerificationMode, MonitorStorage, WalletStorageProvider, WalletStorageWriter,
};
use crate::StorageSqlx;
use bsv_rs::transaction::{Beef, MockChainTracker};
use std::sync::Arc;

const INTERVAL: Duration = Duration::from_secs(MIN_AGE_FOR_PROOF_LOOKUP_SECS as u64);

/// A store holding a proven parent and its child, unproven and old enough to
/// ask about. Answers the store, the parent's txid and the child's.
async fn a_child_waiting_for_its_block() -> (StorageSqlx, String, String) {
    let s = StorageSqlx::in_memory().await.unwrap();
    s.migrate("test", "000000").await.unwrap();
    s.make_available().await.unwrap();
    s.set_max_acceptable_proof_height(u32::MAX).await.unwrap();
    s.set_chain_tracker(Arc::new(MockChainTracker::always_valid(965_400)))
        .await;
    let chain = synth_chain(2);
    seed_proven_chain_tx(&s, &chain[0].1, &chain[0].0, 965_000).await;
    seed_unproven_tx(&s, &chain[1].1, &chain[1].0, None).await;
    backdate_tx(&s, &chain[1].1, 30).await;
    (s, chain[0].1.clone(), chain[1].1.clone())
}

fn provider(s: &StorageSqlx, proof_of: Option<&str>) -> Arc<MockWalletServices> {
    let mock = MockWalletServices::builder();
    let mock = match proof_of {
        None => mock,
        Some(txid) => mock.get_merkle_path_response(MockResponse::Success(GetMerklePathResult {
            name: Some("MockProvider".to_string()),
            merkle_path: Some(hex::encode(synth_bump(965_300, txid).to_binary().unwrap())),
            header: Some(BlockHeader {
                version: 1,
                previous_hash: "00".repeat(32),
                merkle_root: txid.to_string(),
                time: 0,
                bits: 0,
                nonce: 0,
                hash: "ab".repeat(32),
                height: 965_300,
            }),
            error: None,
            notes: vec![],
        })),
    };
    let mock = Arc::new(mock.build());
    s.set_services(mock.clone());
    mock
}

/// The walk's BEEF for `txid`, passing the crate's own check.
async fn walked(s: &StorageSqlx, txid: &str) -> Beef {
    let mut conn = s.pool().acquire().await.unwrap();
    let roots = [txid.to_string()];
    let mut beef = rebuild_beef_for_broadcast(&mut conn, s.writer(), &roots, Some(s))
        .await
        .unwrap();
    assert!(beef.verify_valid(false).valid);
    let tracker = MockChainTracker::always_valid(965_400);
    let (mode, known) = (BeefVerificationMode::Strict, Default::default());
    assert!(verify_beef_merkle_proofs(&mut beef, &tracker, mode, &known)
        .await
        .unwrap());
    beef
}

#[tokio::test]
async fn a_walk_asks_again_only_after_the_interval() {
    let (s, parent, child) = a_child_waiting_for_its_block().await;
    let none = provider(&s, None);
    for _ in 0..3 {
        // Another handle of the store shares the memory.
        let beef = walked(&s.clone(), &child).await;
        assert_eq!(beef_txids(&beef), [parent.clone(), child.clone()].into());
    }
    assert_eq!(none.call_count("get_merkle_path"), 1);

    // Mined meanwhile: not asked a moment before the interval, asked after,
    // stored, and carried from the store from then on.
    let mined = provider(&s, Some(&child));
    s.proof_asks().backdate(INTERVAL - Duration::from_secs(5));
    assert_eq!(walked(&s, &child).await.txs().len(), 2);
    assert_eq!(mined.call_count("get_merkle_path"), 0);
    s.proof_asks().backdate(Duration::from_secs(5));
    for _ in 0..2 {
        let beef = walked(&s, &child).await;
        assert_eq!(beef_txids(&beef), [child.clone()].into());
        assert_eq!(beef.bumps().len(), 1);
    }
    assert_eq!(mined.call_count("get_merkle_path"), 1);
    assert!(s.proof_asks().due(&child), "a stored proof is not held");
}

#[tokio::test]
async fn a_proof_stored_within_the_interval_is_read_from_the_store() {
    let (s, _, child) = a_child_waiting_for_its_block().await;
    let none = provider(&s, None);
    assert_eq!(walked(&s, &child).await.txs().len(), 2);
    // What the proof task writes.
    let raw = synth_chain(2).pop().unwrap().0;
    seed_proven_chain_tx(&s, &child, &raw, 965_300).await;
    assert_eq!(beef_txids(&walked(&s, &child).await), [child].into());
    assert_eq!(none.call_count("get_merkle_path"), 1);
}

#[tokio::test]
async fn an_ask_with_no_tracker_to_check_it_is_not_held() {
    let (s, _, child) = a_child_waiting_for_its_block().await;
    let mined = provider(&s, Some(&child));
    s.clear_chain_tracker().await;
    walked(&s, &child).await;
    assert_eq!(mined.call_count("get_merkle_path"), 0);
    s.set_chain_tracker(Arc::new(MockChainTracker::always_valid(965_400)))
        .await;
    assert_eq!(beef_txids(&walked(&s, &child).await), [child].into());
}

#[test]
fn the_asks_held_are_bounded_and_the_oldest_goes_first() {
    let (asks, now) = (ProofAsks::default(), Instant::now());
    for i in 0..=MAX_HELD {
        assert!(asks.take(&i.to_string(), now));
        asks.asked(&i.to_string());
    }
    assert_eq!(asks.asks().held.len(), MAX_HELD);
    assert!(asks.due("0"));
    assert!(!asks.take("1", now));
    asks.backdate(INTERVAL);
    assert!(asks.due("1"));
    assert!(asks.waiting().is_empty());
    assert!(asks.asks().held.is_empty());
}

#[test]
fn a_waiting_one_keeps_its_place_until_it_is_asked() {
    let asks = ProofAsks::default();
    for txid in ["a", "b", "c"] {
        assert!(asks.take(txid, Instant::now()));
    }
    asks.asked("a");
    assert!(asks.waiting().is_empty(), "held within the interval");
    asks.backdate(INTERVAL);
    assert_eq!(asks.waiting(), ["b", "c"]);
    // The next walk asks for `b`, and its time reaches neither `c` nor `a`.
    for txid in ["b", "c", "a"] {
        assert!(asks.take(txid, Instant::now()));
    }
    asks.asked("b");
    asks.backdate(INTERVAL);
    assert_eq!(asks.waiting(), ["c", "a"]);
    asks.answered("c");
    assert_eq!(asks.waiting(), ["a"]);
}
