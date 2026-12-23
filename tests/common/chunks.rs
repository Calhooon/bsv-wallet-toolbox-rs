//! Two users' sync chunks of one transaction, the network it is sent to and
//! the headers its proofs are read against.
#![allow(dead_code)]

use std::sync::Arc;

use bsv_rs::transaction::{ChainTracker, ChainTrackerError};
use bsv_wallet_toolbox_rs::monitor::Monitor;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{
    BlockHeader, GetMerklePathResult, GetStatusForTxidsResult, PostBeefResult, PostTxResultForTxid,
    TxStatusDetail,
};
use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use chrono::Utc;

use crate::roads::*;
use crate::two_users::*;

const FROM: &str = "2222222222222222222222222222222222222222222222222222222222222222";
/// The height of the proof the network answers.
pub const MINED: u32 = 900_002;
/// The height of the proof a chunk carries.
pub const CARRIED: u32 = 900_050;

/// Every word a request can read.
pub const WORDS: [ProvenTxReqStatus; 17] = {
    use ProvenTxReqStatus as W;
    [
        W::Pending,
        W::InProgress,
        W::Completed,
        W::Failed,
        W::NotFound,
        W::Unsent,
        W::Sending,
        W::Unmined,
        W::Unknown,
        W::Callback,
        W::Unconfirmed,
        W::Unfail,
        W::NoSend,
        W::Invalid,
        W::DoubleSpend,
        W::NonFinal,
        W::Unprocessed,
    ]
};

/// The words a chunk carries for its user's transaction and the request.
#[derive(Debug, Clone, Copy)]
pub struct Carried {
    pub row: TransactionStatus,
    /// `None`: the chunk carries no request.
    pub request: Option<ProvenTxReqStatus>,
    /// It carries a proof, linked to both, that no store has checked.
    pub proof: bool,
}

pub fn carried(row: TransactionStatus, request: ProvenTxReqStatus) -> Carried {
    Carried {
        row,
        request: Some(request),
        proof: false,
    }
}

/// The payment both users hold, and the BEEF of the coin it spends.
pub fn payment() -> (Tx, Vec<u8>) {
    let parent = open(&"77".repeat(32), &[50_000]);
    let t = open(&parent.0, &[40_000]);
    let inputs = beef(&[(&parent, Some(900_001))], None).to_binary();
    (t, inputs.unwrap())
}

/// The chunk of the user `who` (a byte of its key).
pub fn chunk(who: &str, t: &Tx, inputs: Option<&[u8]>, words: Carried) -> SyncChunk {
    let now = Utc::now();
    let transaction = TableTransaction {
        transaction_id: 77,
        user_id: 1,
        txid: Some(t.0.clone()),
        status: words.row,
        reference: format!("synced-{who}"),
        description: "synced".into(),
        satoshis: 0,
        version: 1,
        lock_time: 0,
        raw_tx: Some(t.1.clone()),
        input_beef: inputs.map(<[u8]>::to_vec),
        is_outgoing: true,
        proof_txid: words.proof.then(|| t.0.clone()),
        created_at: now,
        updated_at: now,
    };
    let request = words.request.map(|status| TableProvenTxReq {
        proven_tx_req_id: 5,
        txid: t.0.clone(),
        status,
        attempts: 9,
        history: "{}".into(),
        notified: false,
        notify: "{\"transactionIds\":[77]}".into(),
        raw_tx: Some(t.1.clone()),
        input_beef: inputs.map(<[u8]>::to_vec),
        proven_tx_id: words.proof.then_some(6),
        batch: None,
        created_at: now,
        updated_at: now,
    });
    let proof = words.proof.then(|| TableProvenTx {
        proven_tx_id: 6,
        txid: t.0.clone(),
        height: CARRIED.into(),
        index: 0,
        block_hash: "cd".repeat(32),
        merkle_root: t.0.clone(),
        merkle_path: bump(&t.0, CARRIED).to_binary().unwrap(),
        raw_tx: t.1.clone(),
        created_at: now,
        updated_at: now,
    });
    SyncChunk {
        from_storage_identity_key: FROM.into(),
        to_storage_identity_key: STORE_KEY.into(),
        user_identity_key: key(who),
        proven_txs: proof.map(|p| vec![p]),
        transactions: Some(vec![transaction]),
        proven_tx_reqs: request.map(|r| vec![r]),
        ..Default::default()
    }
}

pub async fn sync(road: &Road, chunk: SyncChunk) {
    let args = RequestSyncChunkArgs {
        from_storage_identity_key: FROM.into(),
        to_storage_identity_key: STORE_KEY.into(),
        identity_key: chunk.user_identity_key.clone(),
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1_000,
        offsets: vec![],
    };
    road.storage.process_sync_chunk(args, chunk).await.unwrap();
}

/// Headers that bear out every root but one at `CARRIED`, and that one where
/// `carried` stands.
pub struct Headers {
    pub carried: bool,
}

#[async_trait::async_trait]
impl ChainTracker for Headers {
    async fn is_valid_root_for_height(
        &self,
        _: &str,
        height: u32,
    ) -> Result<bool, ChainTrackerError> {
        Ok(self.carried || height != CARRIED)
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(TIP)
    }
}

/// What the network makes of the payment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Network {
    /// It takes a post; no block holds it yet.
    Takes,
    /// A block holds it, and a post of it is taken.
    Mined,
    /// A block holds it, and every post of it fails.
    MinedAndDown,
}

pub fn network(t: &Tx, how: Network) -> Arc<MockWalletServices> {
    let took = PostBeefResult {
        name: "an-instance".into(),
        status: "success".into(),
        error: None,
        notes: vec![],
        txid_results: vec![PostTxResultForTxid {
            txid: t.0.clone(),
            status: "success".into(),
            double_spend: false,
            competing_txs: None,
            data: None,
            service_error: false,
            orphan_mempool: false,
            block_hash: None,
            block_height: None,
            notes: vec![],
        }],
    };
    let mined = how != Network::Takes;
    let path = GetMerklePathResult {
        name: Some("a-source".into()),
        merkle_path: mined.then(|| bump(&t.0, MINED).to_hex().unwrap()),
        header: mined.then(|| BlockHeader {
            height: MINED,
            hash: "ab".repeat(32),
            merkle_root: t.0.clone(),
            ..Default::default()
        }),
        error: None,
        notes: vec![],
    };
    let status = GetStatusForTxidsResult {
        name: "a-source".into(),
        status: "success".into(),
        error: None,
        results: vec![TxStatusDetail {
            txid: t.0.clone(),
            status: if mined { "mined" } else { "unknown" }.into(),
            depth: mined.then_some(3),
            merkle_path: None,
            block_height: None,
            block_hash: None,
        }],
    };
    let services = MockWalletServices::builder()
        .get_merkle_path_response(MockResponse::Success(path))
        .get_status_for_txids_response(MockResponse::Success(status));
    let services = match how {
        Network::MinedAndDown => services.post_beef_service_unavailable(),
        _ => services.post_beef_response(MockResponse::Success(vec![took])),
    };
    Arc::new(services.build())
}

impl Fixture {
    /// Two users and headers that bear out, or refuse, a chunk's proof.
    pub async fn with_headers(carried: bool) -> Self {
        let f = Self::new().await;
        f.store
            .set_chain_tracker(Arc::new(Headers { carried }))
            .await;
        let gate = f.store.set_max_acceptable_proof_height(900_090);
        gate.await.unwrap();
        f
    }

    /// `user`'s transaction of `t`: its word.
    pub async fn word_of(&self, user: i64, t: &Tx) -> String {
        ::sqlx::query_scalar("SELECT status FROM transactions WHERE user_id = ? AND txid = ?")
            .bind(user)
            .bind(&t.0)
            .fetch_one(self.store.writer())
            .await
            .unwrap()
    }

    /// `n` cycles of the monitor, a day apart; no step of one may fail.
    pub async fn monitor_cycles(&self, services: Arc<MockWalletServices>, n: usize) {
        let monitor = Monitor::new(Arc::new(self.store.clone()), services);
        for _ in 0..n {
            for table in ["proven_tx_reqs", "transactions"] {
                let sql = format!("UPDATE {table} SET updated_at = datetime('now', '-1 day')");
                let query = ::sqlx::query(::sqlx::AssertSqlSafe(sql));
                query.execute(self.store.writer()).await.unwrap();
            }
            monitor.run_once().await.unwrap();
        }
    }
}
