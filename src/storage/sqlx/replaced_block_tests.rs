//! The block at a height is replaced while the process runs: from the next
//! question on, a proof into the new block is taken and one into the
//! replaced block is not, at every door that asks the tracker `Services`
//! builds. One local server is the header service and the proof provider
//! (Arcade's status documents); nothing leaves the process.

use std::sync::Arc;

use bsv_rs::transaction::{Beef, ChainTracker, MerklePath, MerklePathLeaf};
use bsv_rs::wallet::{BasketInsertion, InternalizeActionArgs, InternalizeOutput};
use chrono::Utc;

use super::reorg_tests::{
    child_spending, insert_req, open_gate, proven_row, req_state, seed_completed_tx, seed_user,
    single_leaf_bump, storage, tx_state, txid_of, COINBASE_TXID,
};
use super::StorageSqlx;
use crate::monitor::reorg_ops::{reprove_block_hash, ReproveTally};
use crate::services::{
    arcade_test_options, mock_server, Chain, MockServer, Services, WalletServices,
};
use crate::storage::traits::{WalletStorageProvider, WalletStorageWriter};
use crate::storage::ProofIngestOutcome;

const H: u32 = 700;

fn old_hash() -> String {
    "0a".repeat(32)
}

fn new_hash() -> String {
    "0b".repeat(32)
}

/// A transaction mined alone in the replaced block and beside another in
/// the block that took its place.
struct Mined {
    txid: String,
    raw: Vec<u8>,
    old_path: Vec<u8>,
    new_path: Vec<u8>,
    new_root: String,
}

fn mined() -> Mined {
    let raw = child_spending(COINBASE_TXID);
    let txid = txid_of(&raw);
    let new = MerklePath {
        block_height: H,
        path: vec![vec![
            MerklePathLeaf::new_txid(0, crate::tid(COINBASE_TXID)),
            MerklePathLeaf::new_txid(1, crate::tid(&txid)),
        ]],
    };
    Mined {
        old_path: single_leaf_bump(H, &txid),
        new_path: new.to_binary().unwrap(),
        new_root: new
            .compute_root(Some(crate::tid(&txid)))
            .unwrap()
            .to_string(),
        txid,
        raw,
    }
}

/// The local server and the `Services` a host builds over it.
struct Chained {
    server: MockServer,
    services: Arc<Services>,
    header: mockito::Mock,
    m: Mined,
}

async fn header_at_h(server: &mut MockServer, root: &str, hash: &str) -> mockito::Mock {
    server
        .mock(
            "GET",
            format!("/findHeaderHexForHeight?height={H}").as_str(),
        )
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            serde_json::json!({"status": "success", "value": {
                "version": 1, "previousHash": "0".repeat(64), "merkleRoot": root,
                "time": 1_700_000_000u32, "bits": 0x207f_ffffu32, "nonce": 0,
                "height": H, "hash": hash,
            }})
            .to_string(),
        )
        .create_async()
        .await
}

impl Chained {
    /// The replaced block is at `H`, and the tracker was asked its root.
    async fn at_the_old_block() -> Self {
        let m = mined();
        let mut server = mock_server().await;
        let services = Services::with_options(
            Chain::Main,
            arcade_test_options()
                .with_arcade(server.url(), None)
                .with_chaintracks_url(server.url()),
        )
        .unwrap();
        let header = header_at_h(&mut server, &m.txid, &old_hash()).await;
        let tracker = services.chaintracks.clone().unwrap();
        assert!(tracker.is_valid_root_for_height(&m.txid, H).await.unwrap());
        Self {
            server,
            services: Arc::new(services),
            header,
            m,
        }
    }

    /// A store whose tracker and services are these, its proof gate open.
    async fn store(&self) -> StorageSqlx {
        let s = storage().await;
        open_gate(&s, H).await;
        s.set_chain_tracker(self.services.chaintracks.clone().unwrap())
            .await;
        WalletStorageProvider::set_services(&s, self.services.clone() as Arc<dyn WalletServices>);
        s
    }

    /// The new block takes the replaced one's place, and the provider
    /// serves the path into it.
    async fn replace_the_block(&mut self) {
        self.header.remove_async().await;
        self.header = header_at_h(&mut self.server, &self.m.new_root, &new_hash()).await;
        self.server
            .mock("GET", format!("/tx/{}", self.m.txid).as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                serde_json::json!({
                    "txid": self.m.txid, "txStatus": "MINED", "blockHeight": H,
                    "blockHash": new_hash(), "merklePath": hex::encode(&self.m.new_path),
                })
                .to_string(),
            )
            .create_async()
            .await;
    }
}

#[tokio::test]
async fn a_providers_path_into_the_new_block_is_handed_back() {
    let mut c = Chained::at_the_old_block().await;
    c.replace_the_block().await;

    let served = c.services.get_merkle_path(&c.m.txid, false).await.unwrap();

    assert_eq!(
        served.merkle_path,
        Some(hex::encode(&c.m.new_path)),
        "{:?}",
        served.error
    );
    assert_eq!(served.header.unwrap().hash, new_hash());
}

#[tokio::test]
async fn the_proof_door_stores_a_proof_into_the_new_block() {
    let mut c = Chained::at_the_old_block().await;
    let s = c.store().await;
    insert_req(&s, &c.m.txid, &c.m.raw, "unmined", 0, None, Utc::now()).await;
    c.replace_the_block().await;

    let out = s
        .ingest_merkle_proof(&c.m.txid, &c.m.new_path, H, &new_hash(), None)
        .await
        .unwrap();

    assert!(matches!(out, ProofIngestOutcome::Ingested(_)), "{out:?}");
    let row = proven_row(&s, &c.m.txid).await.unwrap();
    assert_eq!(row, (i64::from(H), new_hash(), c.m.new_root.clone()));
    assert_eq!(req_state(&s, &c.m.txid).await.unwrap().0, "completed");
}

/// The reorganisation task's road: the transaction was proven by the
/// replaced block through the proof door; its proof is replaced by the new
/// block's and the transaction never leaves `completed`.
#[tokio::test]
async fn the_reorganisation_road_ends_proven_by_the_new_block() {
    let mut c = Chained::at_the_old_block().await;
    let s = c.store().await;
    let (user_id, _) = seed_user(&s).await;
    seed_completed_tx(&s, user_id, &c.m.txid, None, Some(&c.m.raw)).await;
    insert_req(&s, &c.m.txid, &c.m.raw, "unmined", 0, None, Utc::now()).await;
    let out = s
        .ingest_merkle_proof(&c.m.txid, &c.m.old_path, H, &old_hash(), None)
        .await
        .unwrap();
    assert!(matches!(out, ProofIngestOutcome::Ingested(_)), "{out:?}");
    c.replace_the_block().await;

    let tally = reprove_block_hash(&s, c.services.as_ref(), &old_hash(), H).await;

    assert_eq!(
        tally,
        ReproveTally {
            replaced: 1,
            ..Default::default()
        }
    );
    let row = proven_row(&s, &c.m.txid).await.unwrap();
    assert_eq!(row, (i64::from(H), new_hash(), c.m.new_root.clone()));
    let (status, linked, _) = tx_state(&s, &c.m.txid).await;
    assert_eq!(status, "completed");
    assert!(linked.is_some());
}

/// A payment brought with a proof into the replaced block is refused:
/// neither the proof nor a completed transaction is stored.
#[tokio::test]
async fn a_received_proof_into_the_replaced_block_is_not_stored() {
    let mut c = Chained::at_the_old_block().await;
    let s = c.store().await;
    let (_, auth) = seed_user(&s).await;
    let mut beef = Beef::new();
    let bump = beef.merge_bump(MerklePath::from_binary(&c.m.old_path).unwrap());
    beef.merge_raw_tx(c.m.raw.clone(), Some(bump)).unwrap();
    let tx = beef.to_binary_atomic(crate::tid(&c.m.txid)).unwrap();
    c.replace_the_block().await;

    let answer = s
        .internalize_action(
            &auth,
            InternalizeActionArgs {
                tx,
                outputs: vec![InternalizeOutput {
                    output_index: 0,
                    protocol: "basket insertion".to_string(),
                    payment_remittance: None,
                    insertion_remittance: Some(BasketInsertion {
                        basket: "received".to_string(),
                        custom_instructions: None,
                        tags: None,
                    }),
                }],
                description: "a proof to check".to_string(),
                labels: None,
                seek_permission: None,
            },
        )
        .await;

    assert!(
        proven_row(&s, &c.m.txid).await.is_none(),
        "a proof into the replaced block was stored"
    );
    assert!(answer.is_err(), "{answer:?}");
    let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions")
        .fetch_one(s.pool())
        .await
        .unwrap();
    assert_eq!(rows, 0, "nothing is written");
}
