//! The network of a history: which transactions it holds, which are mined,
//! and the services that answer from that alone.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bsv_rs::transaction::{Beef, ChainTracker, ChainTrackerError, MerklePath, Transaction};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{Error, PostBeefResult, PostTxResultForTxid, Result};

const HEIGHT: u32 = bsv_rs::script::ProtocolEra::MAINNET_GENESIS_HEIGHT + 150;

/// An outpoint, `<txid>.<vout>`.
pub fn spends(tx: &Transaction) -> Vec<String> {
    let of = |i: &bsv_rs::transaction::TransactionInput| {
        format!("{}.{}", i.get_source_txid().unwrap(), i.source_output_index)
    };
    tx.inputs().iter().map(of).collect()
}

#[derive(Default)]
pub struct Net {
    /// Each outpoint spent on the network, with its spender.
    spent: HashMap<String, String>,
    pub holds: HashSet<String>,
    pub mined: HashSet<String>,
    /// Whether a broadcaster answers a post.
    pub answers: bool,
    /// Each mined transaction, alone in a block of its own.
    blocks: HashMap<String, MerklePath>,
}

impl Net {
    /// Whether the network could hold `tx` beside what it holds.
    pub fn admits(&self, txid: &str, inputs: &[String]) -> bool {
        (inputs.iter()).all(|o| self.spent.get(o).is_none_or(|by| by == txid))
    }

    pub fn take(&mut self, txid: &str, inputs: &[String]) {
        self.holds.insert(txid.to_string());
        for outpoint in inputs {
            self.spent.insert(outpoint.clone(), txid.to_string());
        }
    }

    /// The path of a mined transaction.
    pub fn path(&mut self, txid: &str) -> MerklePath {
        let height = HEIGHT + self.blocks.len() as u32;
        let mine = || MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(txid).unwrap(), height);
        self.blocks.entry(txid.into()).or_insert_with(mine).clone()
    }

    pub fn spender(&self, outpoint: &str) -> Option<&String> {
        self.spent.get(outpoint)
    }
}

/// Every root is the chain's.
pub struct Headers;

#[async_trait]
impl ChainTracker for Headers {
    async fn is_valid_root_for_height(
        &self,
        _root: &str,
        _height: u32,
    ) -> std::result::Result<bool, ChainTrackerError> {
        Ok(true)
    }
    async fn current_height(&self) -> std::result::Result<u32, ChainTrackerError> {
        Ok(HEIGHT + 100)
    }
}

/// Services over [`Net`]: a post is taken by it, a coin is spent where it
/// holds a spender (by proof where that is mined), a mined transaction has a
/// path.
#[derive(Clone)]
pub struct Chain {
    pub net: Arc<Mutex<Net>>,
    mock: Arc<MockWalletServices>,
}

impl Chain {
    pub fn new() -> Self {
        Self {
            net: Arc::default(),
            mock: Arc::new(MockWalletServices::new()),
        }
    }
}

#[async_trait]
impl WalletServices for Chain {
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker> {
        self.mock.get_chain_tracker().await
    }
    async fn get_height(&self) -> Result<u32> {
        self.mock.get_height().await
    }
    async fn get_header_for_height(&self, height: u32) -> Result<Vec<u8>> {
        self.mock.get_header_for_height(height).await
    }
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader> {
        self.mock.hash_to_header(hash).await
    }
    async fn get_raw_tx(&self, _txid: &str, _use_next: bool) -> Result<GetRawTxResult> {
        Err(Error::ServiceError("no provider".into()))
    }
    async fn get_merkle_path(&self, txid: &str, _use_next: bool) -> Result<GetMerklePathResult> {
        let mut net = self.net.lock().unwrap();
        let mined = net.mined.contains(txid);
        let path = mined.then(|| net.path(txid).to_hex().unwrap());
        Ok(GetMerklePathResult {
            name: Some("history".into()),
            merkle_path: path,
            header: None,
            error: None,
            notes: vec![],
        })
    }
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        let mut net = self.net.lock().unwrap();
        let sent = Beef::from_binary(beef).unwrap();
        let sent: Vec<(String, Vec<String>)> = (sent.txs().iter())
            .filter_map(|t| Transaction::from_binary(&t.raw_tx_or_compute()?).ok())
            .map(|t| (t.id(), spends(&t)))
            .collect();
        if !net.answers || !sent.iter().all(|(id, inputs)| net.admits(id, inputs)) {
            return Err(Error::ServiceError("no broadcaster answered".into()));
        }
        for (txid, inputs) in &sent {
            net.take(txid, inputs);
        }
        Ok(txids.iter().map(|txid| accepted(txid)).collect())
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        use_next: bool,
    ) -> Result<GetUtxoStatusResult> {
        let ask = self
            .mock
            .get_utxo_status(output, format, outpoint, use_next);
        ask.await
    }
    async fn get_status_for_txids(
        &self,
        _txids: &[String],
        _use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        Err(Error::ServiceError("no provider".into()))
    }
    async fn get_bsv_exchange_rate(&self) -> Result<f64> {
        self.mock.get_bsv_exchange_rate().await
    }
    async fn get_fiat_exchange_rate(
        &self,
        currency: FiatCurrency,
        base: Option<FiatCurrency>,
    ) -> Result<f64> {
        self.mock.get_fiat_exchange_rate(currency, base).await
    }
    fn hash_output_script(&self, script: &[u8]) -> String {
        self.mock.hash_output_script(script)
    }
    async fn is_utxo(&self, txid: &str, vout: u32, _script: &[u8]) -> UtxoVerdict {
        let net = self.net.lock().unwrap();
        match net.spender(&format!("{txid}.{vout}")) {
            None => UtxoVerdict::UnspentHint,
            Some(by) if net.mined.contains(by) => UtxoVerdict::Spent,
            Some(_) => UtxoVerdict::SpentHint,
        }
    }
    async fn n_lock_time_is_final(&self, n_lock_time: u32) -> Result<bool> {
        self.mock.n_lock_time_is_final(n_lock_time).await
    }
    async fn n_lock_time_is_final_for_tx(&self, input: NLockTimeInput) -> Result<bool> {
        self.mock.n_lock_time_is_final_for_tx(input).await
    }
    async fn get_beef(&self, txid: &str, known_txids: &[String]) -> Result<GetBeefResult> {
        self.mock.get_beef(txid, known_txids).await
    }
}

/// A broadcaster's acceptance of `txid`.
fn accepted(txid: &str) -> PostBeefResult {
    PostBeefResult {
        name: "history".into(),
        status: "success".into(),
        txid_results: vec![PostTxResultForTxid {
            txid: txid.into(),
            status: "success".into(),
            double_spend: false,
            orphan_mempool: false,
            competing_txs: None,
            data: None,
            service_error: false,
            block_hash: None,
            block_height: None,
            notes: vec![],
        }],
        error: None,
        notes: vec![],
    }
}
