//! Services that keep what they are asked and what they are given to post.
#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use bsv_rs::transaction::{ChainTracker, MerklePath};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{PostBeefResult, Result};

/// Services that answer `bytes` of a txid for it, whatever they are, and have
/// no other, and so with `paths`; the rest is the mock's.
#[derive(Default)]
pub struct Net {
    inner: MockWalletServices,
    bytes: HashMap<String, Vec<u8>>,
    asked: Mutex<Vec<String>>,
    paths: HashMap<String, (MerklePath, BlockHeader)>,
    asked_paths: Mutex<Vec<String>>,
    asked_of: Mutex<Vec<String>>,
    posted: Mutex<Vec<(Vec<u8>, Vec<String>)>>,
}

impl Net {
    pub fn with(bytes: impl IntoIterator<Item = (String, Vec<u8>)>) -> Self {
        Self {
            bytes: bytes.into_iter().collect(),
            ..Self::default()
        }
    }

    /// The same, that answer the path of `txid` in the block of `header`.
    pub fn and_path(mut self, txid: &str, path: MerklePath, header: BlockHeader) -> Self {
        self.paths.insert(txid.to_string(), (path, header));
        self
    }

    /// How often the path of `txid` was asked for.
    pub fn asked_path(&self, txid: &str) -> usize {
        let asked = self.asked_paths.lock().unwrap();
        asked.iter().filter(|held| *held == txid).count()
    }

    /// How often the status of `txid` was asked for.
    pub fn asked_status(&self, txid: &str) -> usize {
        let asked = self.asked_of.lock().unwrap();
        asked.iter().filter(|held| *held == txid).count()
    }

    /// How often the bytes of `txid` were asked for.
    pub fn asked(&self, txid: &str) -> usize {
        let asked = self.asked.lock().unwrap();
        asked.iter().filter(|held| *held == txid).count()
    }

    /// The bundles posted, in order.
    pub fn posted(&self) -> Vec<Vec<u8>> {
        let posted = self.posted.lock().unwrap();
        posted.iter().map(|(bundle, _)| bundle.clone()).collect()
    }

    /// Each bundle posted since the last call with the txids it was posted for.
    pub fn take_posted(&self) -> Vec<(Vec<u8>, Vec<String>)> {
        std::mem::take(&mut *self.posted.lock().unwrap())
    }
}

#[async_trait]
impl WalletServices for Net {
    async fn get_raw_tx(&self, txid: &str, _use_next: bool) -> Result<GetRawTxResult> {
        self.asked.lock().unwrap().push(txid.to_string());
        Ok(GetRawTxResult {
            name: "kept".into(),
            txid: txid.to_string(),
            raw_tx: self.bytes.get(txid).cloned(),
            error: None,
            could_not_look: false,
        })
    }
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        self.posted
            .lock()
            .unwrap()
            .push((beef.to_vec(), txids.to_vec()));
        self.inner.post_beef(beef, txids).await
    }
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker> {
        self.inner.get_chain_tracker().await
    }
    async fn get_height(&self) -> Result<u32> {
        self.inner.get_height().await
    }
    async fn get_header_for_height(&self, height: u32) -> Result<Vec<u8>> {
        self.inner.get_header_for_height(height).await
    }
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader> {
        self.inner.hash_to_header(hash).await
    }
    async fn get_merkle_path(&self, txid: &str, use_next: bool) -> Result<GetMerklePathResult> {
        self.asked_paths.lock().unwrap().push(txid.to_string());
        let mut answer = self.inner.get_merkle_path(txid, use_next).await?;
        let path = self.paths.get(txid);
        answer.merkle_path = path.map(|(path, _)| hex::encode(path.to_binary().unwrap()));
        answer.header = path.map(|(_, header)| header.clone());
        Ok(answer)
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        use_next: bool,
    ) -> Result<GetUtxoStatusResult> {
        let asked = self
            .inner
            .get_utxo_status(output, format, outpoint, use_next);
        asked.await
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        self.asked_of.lock().unwrap().extend_from_slice(txids);
        self.inner.get_status_for_txids(txids, use_next).await
    }
    async fn get_bsv_exchange_rate(&self) -> Result<f64> {
        self.inner.get_bsv_exchange_rate().await
    }
    async fn get_fiat_exchange_rate(
        &self,
        currency: FiatCurrency,
        base: Option<FiatCurrency>,
    ) -> Result<f64> {
        self.inner.get_fiat_exchange_rate(currency, base).await
    }
    fn hash_output_script(&self, script: &[u8]) -> String {
        self.inner.hash_output_script(script)
    }
    async fn is_utxo(&self, txid: &str, vout: u32, lock: &[u8]) -> UtxoVerdict {
        self.inner.is_utxo(txid, vout, lock).await
    }
    async fn n_lock_time_is_final(&self, n_lock_time: u32) -> Result<bool> {
        self.inner.n_lock_time_is_final(n_lock_time).await
    }
    async fn n_lock_time_is_final_for_tx(&self, input: NLockTimeInput) -> Result<bool> {
        self.inner.n_lock_time_is_final_for_tx(input).await
    }
    async fn get_beef(&self, txid: &str, known_txids: &[String]) -> Result<GetBeefResult> {
        self.inner.get_beef(txid, known_txids).await
    }
}
