//! How a received payment comes to stand where a test needs it: on each word,
//! beside a rival whose proof beats it. Beside
//! `received_word.rs`, whose [`World`] it extends, and `received_roads.rs`.
//! Included next to them, as `common`, `roads` and `scenes`.

#![allow(dead_code)]

use std::sync::Arc;

use bsv_rs::script::ProtocolEra;
use bsv_rs::transaction::{Beef, MerklePath, MockChainTracker, Transaction};
use bsv_wallet_toolbox_rs::monitor::{reprove_anchor, ReproveOutcome};
use bsv_wallet_toolbox_rs::services::TakenBy;
use bsv_wallet_toolbox_rs::{MonitorStorage, ProofIngestOutcome, ReceivedTake};

use crate::common::{competitor_of, Post, World};
use crate::roads::insertion;

pub const NODE: Post = Post::Takes(TakenBy::Node);
pub const BYTES: Post = Post::Takes(TakenBy::Broadcaster);
/// The block of the payment's proof.
pub const HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 102;

/// The payment's word.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd)]
pub enum Word {
    Nobody,
    Broadcaster,
    Node,
    /// A block held it by a checked proof, and left the chain.
    BlockGone,
    Proof,
}

/// The block of the proof that beats the payment.
pub const RIVAL_HEIGHT: u32 = ProtocolEra::MAINNET_GENESIS_HEIGHT + 150;

/// A stranger's transaction on the payment's first coin, and its proof.
pub struct Rival {
    pub txid: String,
    pub path: Vec<u8>,
    pub root: String,
}

impl World {
    /// A wallet at `least` whose payment stands on `word`; `kept`, its coin
    /// is in the basket [`KEPT`].
    pub async fn standing_on(least: ReceivedTake, word: Word, kept: bool) -> Self {
        let post = match word {
            Word::Nobody => Post::Silent,
            Word::Broadcaster => BYTES,
            _ => NODE,
        };
        let mut w = Self::asking(&[post], &["unknown"], least).await;
        if kept {
            w.paid.unmined.outputs = vec![insertion()];
            w.paid.mined.outputs = vec![insertion()];
        }
        match word {
            Word::Nobody | Word::Broadcaster | Word::Node => {
                w.presented().await;
            }
            Word::BlockGone | Word::Proof => {
                assert_eq!(w.presented_mined().await, "accepted");
            }
        }
        if word == Word::BlockGone {
            let read = w.store().find_proven_txs_in_heights(HEIGHT, HEIGHT);
            let anchors = read.await.unwrap();
            let done = reprove_anchor(w.store(), w.wallet.services(), &anchors[0]).await;
            assert!(matches!(done, ReproveOutcome::Demoted { .. }), "{done:?}");
        }
        w
    }

    /// The store knows a rival of the payment, received with no node's word and
    /// no proof yet; the depth it asks of a proof is one short of the rival's
    /// block.
    pub async fn with_a_rival(&self) -> Rival {
        let of = Beef::from_binary(&self.paid.unmined.tx).unwrap();
        let paid = bsv_rs::Txid::from_hex(&self.paid.txid).unwrap();
        let paid = of.find_txid(paid).unwrap().raw_tx().unwrap();
        let paid = Transaction::from_binary(paid).unwrap();
        let coin = &paid.inputs()[0];
        let source = coin.get_source_txid().unwrap().to_string();
        let tx = competitor_of(&source, coin.source_output_index);
        let txid = bsv_rs::Txid::from_hex(&tx.id()).unwrap();
        let path = MerklePath::from_coinbase_txid(txid, RIVAL_HEIGHT);
        let root = path.compute_root(None).unwrap().to_string();

        let mut headers = MockChainTracker::new(RIVAL_HEIGHT + 10);
        headers.add_root(RIVAL_HEIGHT, root.clone());
        for proof in of.bumps() {
            let root = proof.compute_root(None).unwrap().to_string();
            headers.add_root(proof.block_height, root);
        }
        self.store().set_chain_tracker(Arc::new(headers)).await;
        let depth = self
            .store()
            .set_max_acceptable_proof_height(RIVAL_HEIGHT - 1);
        depth.await.unwrap();
        for sql in [
            "INSERT INTO transactions (user_id, txid, raw_tx, status, reference, description, \
             is_outgoing) SELECT user_id, ?, ?, 'unproven', 'rival', 'a rival', 0 FROM users",
            "INSERT INTO proven_tx_reqs (txid, raw_tx, status, history, notify) \
             VALUES (?, ?, 'unmined', '{}', '{}')",
        ] {
            sqlx::query(sql)
                .bind(tx.id())
                .bind(tx.to_binary())
                .execute(self.store().writer())
                .await
                .unwrap();
        }
        self.store().index_inputs_again().await.unwrap();
        Rival {
            txid: tx.id(),
            path: path.to_binary().unwrap(),
            root,
        }
    }

    /// [`Self::with_a_rival`], its proof checked and stored.
    pub async fn beside_a_proven_rival(&self) -> Rival {
        let rival = self.with_a_rival().await;
        let gate = self.store().set_max_acceptable_proof_height(RIVAL_HEIGHT);
        gate.await.unwrap();
        self.proves(&rival).await;
        rival
    }

    pub async fn proves(&self, rival: &Rival) -> ProofIngestOutcome {
        let (path, hash) = (&rival.path, "bb".repeat(32));
        self.store()
            .ingest_merkle_proof(&rival.txid, path, RIVAL_HEIGHT, &hash, Some(&rival.root))
            .await
            .unwrap()
    }
}
