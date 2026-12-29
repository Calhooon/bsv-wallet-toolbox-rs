//! A services object that keeps every BEEF it is given to post, its other
//! answers the mock's.
#![allow(dead_code)]

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bsv_rs::transaction::{Beef, ChainTracker};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::Result;

pub struct Records {
    pub inner: MockWalletServices,
    posts: Mutex<Vec<(Vec<String>, Vec<u8>)>>,
}

impl Records {
    /// Every post is taken; no source knows a transaction or its proof.
    pub fn new() -> Arc<Self> {
        let nothing_known = MockResponse::Success(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "chain".into(),
            status: "success".into(),
            error: None,
            results: Vec::new(),
        });
        let no_path = MockResponse::Success(GetMerklePathResult {
            name: Some("chain".into()),
            merkle_path: None,
            header: None,
            error: None,
            notes: Vec::new(),
        });
        Arc::new(Self {
            inner: MockWalletServices::builder()
                .post_beef_success()
                .get_status_for_txids_response(nothing_known)
                .get_merkle_path_response(no_path)
                .build(),
            posts: Mutex::new(Vec::new()),
        })
    }

    /// The posts since the last call: the txids asked, and the BEEF.
    pub fn take(&self) -> Vec<(Vec<String>, Beef)> {
        let posts = std::mem::take(&mut *self.posts.lock().unwrap());
        let read = |bytes: &[u8]| Beef::from_binary(bytes).unwrap();
        posts.into_iter().map(|(t, b)| (t, read(&b))).collect()
    }
}

#[async_trait]
impl WalletServices for Records {
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        self.posts
            .lock()
            .unwrap()
            .push((txids.to_vec(), beef.to_vec()));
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
    async fn get_raw_tx(&self, txid: &str, use_next: bool) -> Result<GetRawTxResult> {
        self.inner.get_raw_tx(txid, use_next).await
    }
    async fn get_merkle_path(&self, txid: &str, use_next: bool) -> Result<GetMerklePathResult> {
        self.inner.get_merkle_path(txid, use_next).await
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        output_format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        use_next: bool,
    ) -> Result<GetUtxoStatusResult> {
        self.inner
            .get_utxo_status(output, output_format, outpoint, use_next)
            .await
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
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
    async fn is_utxo(&self, txid: &str, vout: u32, locking_script: &[u8]) -> UtxoVerdict {
        self.inner.is_utxo(txid, vout, locking_script).await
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
