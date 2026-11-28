//! The receive door with the real provider client in place of the mock
//! services: a bundle of an unproven ancestor A and its child T, posted
//! through `Services` in Arcade mode against a local mock server. Arcade's
//! `/txs` answer accepts the batch and speaks of no transaction, so T is
//! not lifted on it: T's own status is read once, and T is lifted only
//! where that read holds T.
//!
//! Real SQLite storage; the post and the status read go to the real
//! `Services` (its Arcade client at the mock server, every explorer
//! refused by the loopback rule), every other call to the mock services.

#![cfg(all(feature = "sqlite", feature = "bench-support"))]

#[path = "common/internalize_payment.rs"]
mod common;

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::{LockingScript, ProtocolEra, UnlockingScript};
use bsv_rs::transaction::{
    Beef, ChainTracker, MerklePath, Transaction, TransactionInput, TransactionOutput,
};
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::*;
use bsv_wallet_toolbox_rs::{PostBeefResult, Result, StorageSqlx, Wallet, WalletStorageWriter};

const PREFIX: &str = "YnVuZGxl";
const ORIGIN: &str = "test.local";

/// The real `Services` for the post and the status read, the mock for
/// every other call.
struct RealPost {
    mock: MockWalletServices,
    real: Services,
}

#[async_trait]
impl WalletServices for RealPost {
    async fn get_chain_tracker(&self) -> Result<&dyn ChainTracker> {
        self.mock.get_chain_tracker().await
    }
    async fn get_height(&self) -> Result<u32> {
        self.mock.get_height().await
    }
    async fn get_header_for_height(&self, height: u32) -> Result<Vec<u8>> {
        self.mock.get_header_for_height(height).await
    }
    async fn get_chain_tip_header(&self) -> Result<BlockHeader> {
        self.mock.get_chain_tip_header().await
    }
    async fn hash_to_header(&self, hash: &str) -> Result<BlockHeader> {
        self.mock.hash_to_header(hash).await
    }
    async fn get_raw_tx(&self, txid: &str, use_next: bool) -> Result<GetRawTxResult> {
        self.mock.get_raw_tx(txid, use_next).await
    }
    async fn get_merkle_path(&self, txid: &str, use_next: bool) -> Result<GetMerklePathResult> {
        self.mock.get_merkle_path(txid, use_next).await
    }
    async fn post_beef(&self, beef: &[u8], txids: &[String]) -> Result<Vec<PostBeefResult>> {
        self.real.post_beef(beef, txids).await
    }
    async fn get_utxo_status(
        &self,
        output: &str,
        format: Option<GetUtxoStatusOutputFormat>,
        outpoint: Option<&str>,
        use_next: bool,
    ) -> Result<GetUtxoStatusResult> {
        self.mock
            .get_utxo_status(output, format, outpoint, use_next)
            .await
    }
    async fn get_status_for_txids(
        &self,
        txids: &[String],
        use_next: bool,
    ) -> Result<GetStatusForTxidsResult> {
        self.real.get_status_for_txids(txids, use_next).await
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
    async fn is_utxo(&self, txid: &str, vout: u32, script: &[u8]) -> UtxoVerdict {
        self.mock.is_utxo(txid, vout, script).await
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

fn input(txid: &str, vout: u32) -> TransactionInput {
    let mut input = TransactionInput::new(txid.to_string(), vout);
    input.unlocking_script = Some(UnlockingScript::from_hex("00").unwrap());
    input
}

/// A lock the input `00` spends under the node's word.
fn anyone_lock() -> LockingScript {
    LockingScript::from_hex(&format!("14{}757551", "00".repeat(20))).unwrap()
}

/// A bundle: a proven parent P, an unproven A spending P, an unproven T
/// spending A paying `lock`; the atomic BEEF of T, A's txid and T's.
fn bundle_paying(lock: LockingScript) -> (Vec<u8>, String, String) {
    let mut parent = Transaction::new();
    parent.inputs_mut().push(input(&"11".repeat(32), 0));
    parent.outputs_mut().push(TransactionOutput {
        satoshis: Some(5_000),
        locking_script: anyone_lock(),
        change: false,
    });
    let bump =
        MerklePath::from_coinbase_txid(&parent.id(), ProtocolEra::MAINNET_GENESIS_HEIGHT + 101);
    let mut a = Transaction::new();
    a.inputs_mut().push(input(&parent.id(), 0));
    a.outputs_mut().push(TransactionOutput {
        satoshis: Some(4_500),
        locking_script: anyone_lock(),
        change: false,
    });
    let mut t = Transaction::new();
    t.inputs_mut().push(input(&a.id(), 0));
    t.outputs_mut().push(TransactionOutput {
        satoshis: Some(4_000),
        locking_script: lock,
        change: false,
    });
    let mut beef = Beef::new();
    let bump = beef.merge_bump(bump);
    beef.merge_raw_tx(parent.to_binary(), Some(bump)).unwrap();
    beef.merge_raw_tx(a.to_binary(), None).unwrap();
    beef.merge_raw_tx(t.to_binary(), None).unwrap();
    (beef.to_binary_atomic(&t.id()).unwrap(), a.id(), t.id())
}

async fn store(name: &str) -> StorageSqlx {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.migrate(name, &"1".repeat(64)).await.unwrap();
    store.make_available().await.unwrap();
    store
}

/// T's rows' words and its request's word.
async fn words(store: &StorageSqlx, txid: &str) -> (Vec<String>, String) {
    let rows = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(txid)
        .fetch_all(store.pool())
        .await
        .unwrap();
    let request = sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
        .bind(txid)
        .fetch_one(store.pool())
        .await
        .unwrap();
    (rows, request)
}

/// The bundle received through the door, Arcade's `/txs` accepting the
/// batch and its status document of T answering `status` with `body`.
/// T's words, and how many times T's status was read.
async fn received(status: usize, body: fn(&str) -> String) -> ((Vec<String>, String), bool) {
    let root = PrivateKey::random();
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(&root, &sender, PREFIX, "ZnVuZA==");
    let (beef, _a, t) =
        bundle_paying(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    let mut server = mockito::Server::new_async().await;
    let posted = server
        .mock("POST", "/txs")
        .with_status(202)
        .with_header("content-type", "application/json")
        .with_body(r#"{"duplicates":0,"submitted":2,"total":2}"#)
        .expect(1)
        .create_async()
        .await;
    let read = server
        .mock("GET", format!("/tx/{t}").as_str())
        .with_status(status)
        .with_header("content-type", "application/json")
        .with_body(body(&t))
        .expect_at_least(1)
        .create_async()
        .await;
    let services = RealPost {
        mock: MockWalletServices::new(),
        real: Services::with_options(
            Chain::Main,
            ServicesOptions::mainnet()
                .with_arcade(server.url(), None)
                .without_bananablocks(),
        )
        .unwrap(),
    };
    let wallet = Wallet::new(Some(root), store("bundle-provider").await, services)
        .await
        .unwrap();
    let _ = wallet
        .internalize_action(
            common::args(beef, common::payment(&sender, PREFIX, "ZnVuZA==")),
            Some(ORIGIN),
        )
        .await;
    posted.assert_async().await;
    (
        words(wallet.storage(), &t).await,
        read.matched_async().await,
    )
}

/// The batch accepted and no status source holding T: T is not lifted on
/// the batch's word; its status was read.
#[tokio::test]
async fn the_door_does_not_lift_the_child_on_the_batchs_acceptance() {
    let ((rows, request), read) = received(404, |_| "{}".to_string()).await;
    assert_eq!(rows, vec!["sending".to_string()]);
    assert_eq!(request, "unsent");
    assert!(read, "T's own status was read");
}

/// The batch accepted and Arcade's own status document holding T: T is
/// lifted on its own word.
#[tokio::test]
async fn the_door_lifts_the_child_on_its_own_status() {
    let ((rows, request), read) = received(200, |t| {
        format!(r#"{{"txid":"{t}","txStatus":"SEEN_ON_NETWORK"}}"#)
    })
    .await;
    assert_eq!(rows, vec!["unproven".to_string()]);
    assert_eq!(request, "unmined");
    assert!(read, "T's own status was read");
}
