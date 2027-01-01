//! A network in which some transactions are mined and nothing else is known: it
//! serves the bytes, the state and the merkle path of each of them, a coin one
//! of them spends reads spent, and a post that spends such a coin is refused as
//! a double spend that names the one that has it.
#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use async_trait::async_trait;
use bsv_rs::transaction::{Beef, ChainTracker, MerklePath, Transaction};
use bsv_wallet_toolbox_rs::services::mock::{double_spend_post_beef_result, MockWalletServices};
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{PostBeefResult, Result};

#[derive(Default)]
pub struct Mined {
    inner: MockWalletServices,
    /// The bytes and the height of each.
    mined: HashMap<String, (Vec<u8>, u32)>,
    /// The txids whose merkle path was asked for, in order.
    asked: Mutex<Vec<String>>,
    /// The txids of each bundle posted.
    posted: Mutex<Vec<String>>,
    /// No provider answers for a merkle path: each ask is a fault, as the
    /// ladder of `Services` says one, and reaches nobody.
    down: AtomicBool,
    /// An ask for a merkle path is never answered; how many wait.
    silent: AtomicBool,
    waiting: AtomicUsize,
}

/// The one-leaf path of `txid` at `height`, whose root is the txid.
pub fn path(txid: &str, height: u32) -> MerklePath {
    MerklePath::from_coinbase_txid(bsv_rs::Txid::from_hex(txid).unwrap(), height)
}

/// The coins `raw` spends.
pub fn spent_by(raw: &[u8]) -> Vec<(String, u32)> {
    let tx = Transaction::from_binary(raw).unwrap();
    let inputs = tx.inputs().iter();
    inputs
        .map(|i| {
            (
                i.get_source_txid().unwrap().to_string(),
                i.source_output_index,
            )
        })
        .collect()
}

impl Mined {
    pub fn with(mined: impl IntoIterator<Item = (String, Vec<u8>, u32)>) -> Self {
        Self {
            mined: mined
                .into_iter()
                .map(|(txid, raw, height)| (txid, (raw, height)))
                .collect(),
            ..Self::default()
        }
    }

    /// How often the merkle path of `txid` was asked for.
    pub fn asked(&self, txid: &str) -> usize {
        let asked = self.asked.lock().unwrap();
        asked.iter().filter(|held| *held == txid).count()
    }

    /// Whether the providers of merkle paths answer nobody from here on.
    pub fn goes_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    /// Whether an ask for a merkle path waits for ever from here on.
    pub fn answers_nothing(&self, silent: bool) {
        self.silent.store(silent, Ordering::SeqCst);
    }

    /// How many asks were left waiting.
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::SeqCst)
    }

    /// How often `txid` was in a bundle that was posted.
    pub fn posted(&self, txid: &str) -> usize {
        let posted = self.posted.lock().unwrap();
        posted.iter().filter(|held| *held == txid).count()
    }

    /// The mined transaction that spends `coin`.
    fn holder(&self, coin: &(String, u32)) -> Option<&String> {
        let mut mined = self.mined.iter();
        mined.find_map(|(txid, (raw, _))| spent_by(raw).contains(coin).then_some(txid))
    }
}

#[async_trait]
impl WalletServices for Mined {
    async fn get_raw_tx(&self, txid: &str, _use_next: bool) -> Result<GetRawTxResult> {
        Ok(GetRawTxResult {
            name: "mined".into(),
            txid: txid.to_string(),
            raw_tx: self.mined.get(txid).map(|(raw, _)| raw.clone()),
            error: None,
            could_not_look: false,
        })
    }
    async fn get_merkle_path(&self, txid: &str, _use_next: bool) -> Result<GetMerklePathResult> {
        if self.silent.load(Ordering::SeqCst) {
            self.waiting.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<()>().await;
        }
        if self.down.load(Ordering::SeqCst) {
            let error = "connection refused";
            return Ok(GetMerklePathResult {
                name: Some("mined".into()),
                merkle_path: None,
                header: None,
                error: Some(error.into()),
                notes: vec![HashMap::from([
                    ("what".into(), "getMerklePathError".into()),
                    ("name".into(), "mined".into()),
                ])],
            });
        }
        self.asked.lock().unwrap().push(txid.to_string());
        let found = self.mined.get(txid);
        Ok(GetMerklePathResult {
            name: Some("mined".into()),
            merkle_path: found.map(|(_, height)| path(txid, *height).to_hex().unwrap()),
            header: found.map(|(_, height)| BlockHeader {
                version: 1,
                previous_hash: "00".repeat(32),
                merkle_root: txid.to_string(),
                time: 1_700_000_000,
                bits: 0,
                nonce: 0,
                hash: "cc".repeat(32),
                height: *height,
            }),
            error: None,
            notes: Vec::new(),
        })
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        _use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        let read = |txid: &String| match self.mined.contains_key(txid) {
            true => TxStatusDetail::new(txid, "mined", Some(100)),
            false => TxStatusDetail::new(txid, "unknown", None),
        };
        Ok(GetStatusForTxidsResult {
            heard: Vec::new(),
            name: "mined".into(),
            status: "success".into(),
            error: None,
            results: txids.iter().map(read).collect(),
        })
    }
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        let bundle = Beef::from_binary(beef).unwrap();
        for entry in bundle.txs() {
            self.posted.lock().unwrap().push(entry.txid().to_string());
            let Some(raw) = entry.raw_tx() else { continue };
            for coin in spent_by(raw) {
                let holder = self.holder(&coin);
                let txid = entry.txid().to_string();
                if let Some(holder) = holder.filter(|holder| **holder != txid) {
                    return Ok(vec![double_spend_post_beef_result("mined", &txid, holder)]);
                }
            }
        }
        self.inner.post_beef(beef, txids).await
    }
    async fn is_utxo(&self, txid: &str, vout: u32, _lock: &[u8]) -> UtxoVerdict {
        match self.holder(&(txid.to_string(), vout)) {
            Some(_) => UtxoVerdict::Spent,
            None => UtxoVerdict::UnspentHint,
        }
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
    async fn get_chain_tip_header(&self) -> Result<BlockHeader> {
        self.inner.get_chain_tip_header().await
    }
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader> {
        self.inner.hash_to_header(hash).await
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
