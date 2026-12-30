//! Wallet Implementation
//!
//! This module provides the main `Wallet` struct that implements the full
//! `WalletInterface` trait from `bsv_rs::wallet`.

use indexmap::IndexMap;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::primitives::PublicKey;
use bsv_rs::primitives::{sha256d, to_var_int};
use bsv_rs::wallet::KeyDeriverApi;
use bsv_rs::wallet::{
    interface::{
        RevealCounterpartyKeyLinkageArgs as InterfaceRevealCounterpartyArgs,
        RevealSpecificKeyLinkageArgs as InterfaceRevealSpecificArgs,
    },
    AbortActionArgs, AbortActionResult, AcquireCertificateArgs, AuthenticatedResult, Counterparty,
    CreateActionArgs, CreateActionResult, CreateHmacArgs, CreateHmacResult, CreateSignatureArgs,
    CreateSignatureResult, DecryptArgs, DecryptResult, DiscoverByAttributesArgs,
    DiscoverByIdentityKeyArgs, DiscoverCertificatesResult, EncryptArgs, EncryptResult,
    GetHeaderArgs, GetHeaderResult, GetHeightResult, GetNetworkResult, GetPublicKeyArgs,
    GetPublicKeyResult, GetVersionResult, InternalizeActionArgs, InternalizeActionResult,
    ListActionsArgs, ListActionsResult, ListCertificatesArgs, ListCertificatesResult,
    ListOutputsArgs, ListOutputsResult, Network, Outpoint, ProtoWallet, Protocol,
    ProveCertificateArgs, ProveCertificateResult, RelinquishCertificateArgs,
    RelinquishCertificateResult, RelinquishOutputArgs, RelinquishOutputResult,
    RevealCounterpartyKeyLinkageResult, RevealSpecificKeyLinkageResult, SecurityLevel,
    SignActionArgs, SignActionResult, SignableTransaction, VerifyHmacArgs, VerifyHmacResult,
    VerifySignatureArgs, VerifySignatureResult, WalletCertificate, WalletInterface,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock};

use crate::error::{Error, Result};
use crate::rng::RandomSource;
use crate::services::{Chain, WalletServices};
use crate::storage::broadcast::BroadcastOutcome;
use crate::storage::entities::{TableCertificate, TableCertificateField, TransactionStatus};
use crate::storage::{
    AuthId, FindOutputsArgs, ReceivedAnswer, ReceivedTake, ReceivedWait, Sends,
    StorageProcessActionArgs, WalletStorageProvider,
};

use super::draft;
use super::signer::{SignerInput, WalletSigner};

#[path = "direct_acquire.rs"]
mod direct_acquire;

#[path = "key_route.rs"]
mod key_route;

#[cfg(test)]
#[path = "rng_tests.rs"]
mod rng_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "named_input_tests.rs"]
mod named_input_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "long_script_tests.rs"]
mod long_script_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "long_script_spend_tests.rs"]
mod long_script_spend_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "own_word_tests.rs"]
mod own_word_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "create_header_fault_tests.rs"]
mod create_header_fault_tests;

#[cfg(all(test, feature = "sqlite", feature = "remote"))]
#[path = "remote_refusal_tests.rs"]
mod remote_refusal_tests;

#[cfg(all(test, feature = "sqlite", feature = "remote"))]
#[path = "remote_send_results_tests.rs"]
mod remote_send_results_tests;

#[cfg(all(test, feature = "sqlite", feature = "remote"))]
#[path = "internalize_reader_tests.rs"]
mod internalize_reader_tests;

#[cfg(all(test, feature = "sqlite", feature = "remote"))]
#[path = "remote_draft_tests.rs"]
mod remote_draft_tests;

#[cfg(test)]
#[path = "draft_tests.rs"]
mod draft_tests;

#[cfg(all(test, feature = "sqlite", feature = "remote"))]
#[path = "honest_draft_tests.rs"]
mod honest_draft_tests;

#[cfg(all(test, feature = "sqlite", feature = "remote"))]
#[path = "reference_server_tests.rs"]
mod reference_server_tests;

#[cfg(all(test, feature = "sqlite", feature = "remote"))]
#[path = "whole_bundle_tests.rs"]
mod whole_bundle_tests;

#[cfg(all(test, feature = "sqlite", feature = "remote"))]
#[path = "own_server_tests.rs"]
mod own_server_tests;

#[cfg(all(test, feature = "sqlite", feature = "remote"))]
#[path = "server_fee_tests.rs"]
mod server_fee_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "txid_only_tests.rs"]
mod txid_only_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "nosend_label_tests.rs"]
mod nosend_label_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "direct_refusal_tests.rs"]
mod direct_refusal_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "send_with_bound_tests.rs"]
mod send_with_bound_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "direct_acquire_tests.rs"]
mod direct_acquire_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "discovery_rows_tests.rs"]
mod discovery_rows_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "privileged_keys_tests.rs"]
mod privileged_keys_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "privileged_keys_permission_tests.rs"]
mod privileged_keys_permission_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "permission_modules_tests.rs"]
mod permission_modules_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "permission_modules_basket_tests.rs"]
mod permission_modules_basket_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "privileged_certificate_tests.rs"]
mod privileged_certificate_tests;

#[cfg(all(test, feature = "sqlite"))]
#[path = "privileged_linkage_tests.rs"]
mod privileged_linkage_tests;

// =============================================================================
// Constants
// =============================================================================

/// Wallet version string
const WALLET_VERSION: &str = "bsv-wallet-toolbox-0.1.0";

/// Default TTL for pending transactions (24 hours)
const PENDING_TRANSACTION_TTL_SECS: i64 = 24 * 60 * 60;

// =============================================================================
// PrivilegedKeyManager
// =============================================================================

/// Trait for privileged key management operations: the privileged keyring of
/// BRC-100's `privileged` flag. A key call with `privileged: true` goes here
/// with the caller's arguments intact (ts-stack@edf6e03 `Wallet.ts:455-570`;
/// `key_route.rs`, #186, #569), as do the certificate keyring and subject the
/// caller names (#142). Its nine methods are the reference's nine
/// (`PrivilegedKeyManager.ts:343-385`): `getPublicKey`,
/// `revealCounterpartyKeyLinkage`, `revealSpecificKeyLinkage`, `encrypt`,
/// `decrypt`, `createHmac`, `verifyHmac`, `createSignature`,
/// `verifySignature`.
#[async_trait]
pub trait PrivilegedKeyManager: Send + Sync {
    async fn get_public_key(
        &self,
        args: GetPublicKeyArgs,
        originator: &str,
    ) -> std::result::Result<GetPublicKeyResult, bsv_rs::Error>;
    /// The linkage with a counterparty under the privileged key
    /// (`revealCounterpartyKeyLinkage`, #569).
    async fn reveal_counterparty_key_linkage(
        &self,
        args: InterfaceRevealCounterpartyArgs,
        originator: &str,
    ) -> std::result::Result<RevealCounterpartyKeyLinkageResult, bsv_rs::Error>;
    /// One derived key's linkage under the privileged key
    /// (`revealSpecificKeyLinkage`, #569).
    async fn reveal_specific_key_linkage(
        &self,
        args: InterfaceRevealSpecificArgs,
        originator: &str,
    ) -> std::result::Result<RevealSpecificKeyLinkageResult, bsv_rs::Error>;
    async fn encrypt(
        &self,
        args: EncryptArgs,
        originator: &str,
    ) -> std::result::Result<EncryptResult, bsv_rs::Error>;
    async fn decrypt(
        &self,
        args: DecryptArgs,
        originator: &str,
    ) -> std::result::Result<DecryptResult, bsv_rs::Error>;
    async fn create_hmac(
        &self,
        args: CreateHmacArgs,
        originator: &str,
    ) -> std::result::Result<CreateHmacResult, bsv_rs::Error>;
    async fn verify_hmac(
        &self,
        args: VerifyHmacArgs,
        originator: &str,
    ) -> std::result::Result<VerifyHmacResult, bsv_rs::Error>;
    async fn create_signature(
        &self,
        args: CreateSignatureArgs,
        originator: &str,
    ) -> std::result::Result<CreateSignatureResult, bsv_rs::Error>;
    async fn verify_signature(
        &self,
        args: VerifySignatureArgs,
        originator: &str,
    ) -> std::result::Result<VerifySignatureResult, bsv_rs::Error>;
}

// =============================================================================
// WalletLogger
// =============================================================================

/// Wallet operation logger for debugging and diagnostics.
#[derive(Debug, Clone, Default)]
#[allow(dead_code)]
pub struct WalletLogger {
    pub indent: u32,
    pub logs: Vec<WalletLoggerLog>,
    pub is_origin: bool,
    pub is_error: bool,
}

/// A single log entry.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct WalletLoggerLog {
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub level: String,
    pub message: String,
    pub indent: u32,
}

#[allow(dead_code)]
impl WalletLogger {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn group(&mut self, name: &str) {
        self.log("info", name);
        self.indent += 1;
    }

    pub fn group_end(&mut self) {
        if self.indent > 0 {
            self.indent -= 1;
        }
    }

    pub fn log(&mut self, level: &str, message: &str) {
        self.logs.push(WalletLoggerLog {
            timestamp: chrono::Utc::now(),
            level: level.to_string(),
            message: message.to_string(),
            indent: self.indent,
        });
    }

    pub fn error(&mut self, message: &str) {
        self.is_error = true;
        self.log("error", message);
    }

    pub fn to_log_string(&self) -> String {
        self.logs
            .iter()
            .map(|l| {
                let indent_str = "  ".repeat(l.indent as usize);
                format!(
                    "[{}] {}{}: {}",
                    l.timestamp.format("%H:%M:%S"),
                    indent_str,
                    l.level,
                    l.message
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

// =============================================================================
// PendingTransaction
// =============================================================================

/// A transaction awaiting signature.
///
/// When `create_action` is called with `sign_and_process = false`, the unsigned
/// transaction is cached here for later signing via `sign_action`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingTransaction {
    /// Unique reference for this pending transaction
    pub reference: String,
    /// The unsigned transaction bytes
    pub raw_tx: Vec<u8>,
    /// Input metadata for signing
    pub inputs: Vec<SignerInput>,
    /// BEEF data for the inputs (needed for broadcasting)
    pub input_beef: Option<Vec<u8>>,
    /// The original create_action args (for options like no_send, delayed)
    pub is_no_send: bool,
    /// Whether delayed broadcast was requested
    pub is_delayed: bool,
    /// Send with txids
    pub send_with: Vec<String>,
    /// When this pending transaction was created
    pub created_at: DateTime<Utc>,
}

/// Signing authority kept locally alongside the public transaction data.
#[derive(Debug, Clone)]
struct PendingSignAction {
    transaction: PendingTransaction,
    storage_inputs: HashSet<u32>,
    /// Caller-declared byte lengths in `create_action` input (vin) order.
    unlocking_script_lengths: Vec<Option<u32>>,
    /// What the caller asked to be left out of the BEEFs it is answered. The
    /// post carries them whole.
    left_out: LeftOut,
}

/// What a caller asks to be left out of the BEEF it is answered. A store may
/// answer the wallet more than that: the wallet checks and posts with it, and
/// trims what it hands on.
#[derive(Debug, Clone, Default)]
struct LeftOut {
    /// `returnTXIDOnly`: no BEEF at all.
    all: bool,
    /// `knownTxids`: each by its txid alone.
    known: Vec<bsv_rs::Txid>,
}

impl LeftOut {
    fn of(args: &CreateActionArgs) -> Self {
        let options = args.options.as_ref();
        Self {
            all: options.and_then(|o| o.return_txid_only).unwrap_or(false),
            known: options
                .and_then(|o| o.known_txids.clone())
                .unwrap_or_default(),
        }
    }

    /// Makes each known transaction the BEEF holds whole an entry by txid
    /// alone. Whether there was one.
    fn trim_known(&self, beef: &mut bsv_rs::transaction::Beef) -> bool {
        let mut trimmed = false;
        for txid in &self.known {
            if beef.find_txid(*txid).is_some_and(|t| !t.is_txid_only()) {
                beef.make_txid_only(*txid);
                trimmed = true;
            }
        }
        trimmed
    }

    /// The store's BEEF of a deferred action's inputs as its caller asked
    /// it; an empty one where there is none.
    fn of_inputs(&self, input_beef: Option<&[u8]>) -> Result<bsv_rs::transaction::Beef> {
        self.of_read(match input_beef {
            Some(bytes) if !bytes.is_empty() => bsv_rs::transaction::Beef::from_binary(bytes)?,
            _ => bsv_rs::transaction::Beef::new(),
        })
    }

    /// [`Self::of_inputs`], of the BEEF as it was parsed.
    fn of_read(&self, mut beef: bsv_rs::transaction::Beef) -> Result<bsv_rs::transaction::Beef> {
        if self.all {
            return Ok(bsv_rs::transaction::Beef::new());
        }
        if self.trim_known(&mut beef) {
            // Written and read back, an entry by txid alone names no merkle
            // path, so the answer carries none for it.
            beef = bsv_rs::transaction::Beef::from_binary(&beef.to_binary()?)?;
        }
        Ok(beef)
    }

    /// The posted BEEF of `txid` trimmed for its caller; `None` where the
    /// caller gets it as it was posted, or gets none.
    fn of_posted(&self, txid: &str, mut beef: bsv_rs::transaction::Beef) -> Option<Vec<u8>> {
        if self.all || !self.trim_known(&mut beef) {
            return None;
        }
        // What only a known transaction needed goes with its bytes, and an
        // entry by txid alone is BEEF V2's.
        super::send_set::keep_ancestor_closure(&mut beef, &[txid.to_string()]);
        beef.version = bsv_rs::transaction::BEEF_V2;
        beef.to_binary()
            .inspect_err(|e| {
                tracing::error!(txid = %txid, error = %e, "The answer's BEEF was not trimmed of the known transactions");
            })
            .ok()
    }
}

// =============================================================================
// Balance and UTXO Types
// =============================================================================

/// Summary of wallet balance and associated UTXOs.
///
/// Returned by [`Wallet::balance`] and [`Wallet::balance_and_utxos`].
/// Mirrors the TypeScript `WalletBalance` type from `@bsv/wallet-toolbox`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletBalance {
    /// Total satoshis across all spendable outputs in the default basket.
    pub total: u64,
    /// Individual UTXOs (only populated by `balance_and_utxos`, empty for `balance`).
    pub utxos: Vec<UtxoInfo>,
}

/// Information about a single spendable UTXO.
///
/// Mirrors the TypeScript `{ satoshis, outpoint }` shape from `WalletBalance.utxos`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UtxoInfo {
    /// Satoshi value of this output.
    pub satoshis: u64,
    /// Outpoint in `"txid.vout"` format.
    pub outpoint: String,
}

/// What [`Wallet::reverify_stored_certificates`] read (#188): how many stored
/// certificates were checked and how many did not verify.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoredCertificateReverification {
    /// Certificates read from storage.
    pub checked: u32,
    /// Certificates whose signature did not verify.
    pub failed: u32,
}

// =============================================================================
// WalletOptions
// =============================================================================

/// Configuration options for the Wallet.
///
/// # The limits on what the wallet signs
///
/// A store answers `createAction` with a draft, and the wallet signs it only
/// where it is the caller's request and what the store adds is inside
/// limits that are the host's to set. The fee may be at most
/// `ceil(size * max_fee_rate / 1000) + max_fee_extra` satoshis, `size` in
/// bytes, and the draft may hold at most `max_change_outputs` change outputs.
/// There is no limit on the count of inputs. A transaction wholly the
/// caller's own, every input unlocked by the caller and nothing added, keeps
/// the fee the caller gave it. A draft past a limit is `Error::DraftRefused`
/// with the figure and the limit ([`DraftRefusal`](super::DraftRefusal)):
/// nothing is signed and the action is released. Raise `max_fee_rate` for a
/// store that charges more, and `max_change_outputs` where the default
/// basket asks for more than 500 outputs, to twice its count.
///
/// A storage server may take a fee: one output of its own, marked as such,
/// in each action. It is refused unless `max_server_fee` is set, and then
/// taken up to that amount. It is no part of the miner's fee; `listActions`
/// counts it in the action's amount.
#[derive(Debug, Clone)]
pub struct WalletOptions {
    /// Optional host script verifier (ts-stack `Wallet.ts:308`). This wallet
    /// delegates script judgement to a local store and runs the interpreter
    /// itself on a payment received over a remote one; it does not read
    /// this field. Configure `StorageSqlxOptions::script_verifier` on the store.
    pub script_verifier: Option<Arc<dyn crate::SpendVerifier>>,

    /// Optional seed for the wallet's reserved test-harness stream.
    /// `None` uses OS entropy.
    ///
    /// Today, storage draws are seeded separately through
    /// `StorageSqlxOptions::rng_seed`. The wallet's own stream has no production
    /// consumers yet; it is held for the wallet-layer draws tracked by #191.
    pub rng_seed: Option<[u8; 32]>,

    /// If true, signable transactions will include source transaction for each input,
    /// including those that do not require signature and those that were also contained
    /// in the inputBEEF. Default: true
    pub include_all_source_transactions: bool,

    /// If true, txids that are known to the wallet's party beef do not need to be
    /// returned from storage. Default: false
    pub auto_known_txids: bool,

    /// Controls behavior of input BEEF validation. If "known", input transactions may
    /// omit supporting validity proof data for all TXIDs known to this wallet.
    /// Default: Some("known")
    pub trust_self: Option<String>,

    /// Shared host trust settings, read afresh by each discovery call.
    /// `None` uses the chain's default settings.
    pub settings_manager: Option<Arc<crate::managers::WalletSettingsManager>>,

    /// The highest fee rate the wallet signs, in satoshis per 1,000 bytes.
    /// Default: 500
    pub max_fee_rate: u64,

    /// The satoshis a fee may be above that rate: what is left over where it
    /// is too little for a change output. Default: 100
    pub max_fee_extra: u64,

    /// The most change outputs the wallet signs. Default: 1,000, twice the
    /// count of a default basket that asks for 500 outputs.
    pub max_change_outputs: u32,

    /// The most satoshis a storage server may take from one action as its
    /// fee, an output of its own it adds to the draft. Default: `None`, no
    /// server fee is taken and a draft that holds one is refused.
    pub max_server_fee: Option<u64>,

    /// The least word a received payment is taken on: a node holds it, or it
    /// is mined with a proof this wallet checked; and from which word any
    /// action spends its coin ([`ReceivedTake`] says each). Below the first the payment is
    /// held, `sending`, in no balance and no list, and a later word takes it
    /// with nothing asked of the payer. No value takes one on a
    /// broadcaster's receipt of its bytes.
    ///
    /// The store keeps the value, for every wallet, monitor and process on
    /// it. `None`, the default, leaves the store's as it is; a store never
    /// given one reads [`ReceivedTake::Node`]. `Some` writes it for all of
    /// them, so one host names it: `Some(ReceivedTake::Node)` takes a
    /// stricter one back. What is in force is read by
    /// [`WalletStorageProvider::received_take`]. A remote store keeps
    /// [`ReceivedTake::Node`] alone: building a wallet over one with another
    /// is refused, and with `None` nothing is asked of it.
    pub received_take: Option<ReceivedTake>,
}

impl Default for WalletOptions {
    fn default() -> Self {
        Self {
            script_verifier: None,
            rng_seed: None,
            include_all_source_transactions: true,
            auto_known_txids: false,
            trust_self: Some("known".to_string()),
            settings_manager: None,
            max_fee_rate: 500,
            max_fee_extra: 100,
            max_change_outputs: 1_000,
            max_server_fee: None,
            received_take: None,
        }
    }
}

// =============================================================================
// Wallet
// =============================================================================

/// A full wallet implementation combining storage, services, and cryptographic operations.
///
/// The `Wallet` struct implements the complete `WalletInterface` trait, providing:
/// - Transaction creation, signing, and broadcasting
/// - UTXO management and tracking
/// - Certificate storage and verification
/// - Cryptographic operations (signing, encryption, HMAC)
///
/// # Type Parameters
///
/// - `S`: Storage backend implementing `WalletStorageProvider`
/// - `V`: Services backend implementing `WalletServices`
///
/// # Example
///
/// ```rust,ignore
/// use bsv_wallet_toolbox_rs::{Chain, Wallet, StorageSqlx, Services, ServicesOptions};
/// use bsv_rs::primitives::PrivateKey;
///
/// let storage = StorageSqlx::open("wallet.db").await?;
/// // Arcade is the default mode; name its endpoint (#317)
/// let options = ServicesOptions::mainnet().with_arcade(arcade_url, None);
/// let services = Services::with_options(Chain::Main, options)?;
/// let wallet = Wallet::new(Some(PrivateKey::random()), storage, services).await?;
/// ```
pub struct Wallet<S, V>
where
    S: WalletStorageProvider + Send + Sync,
    V: WalletServices + Send + Sync,
{
    /// ProtoWallet for cryptographic operations
    proto_wallet: ProtoWallet,

    /// Storage backend for persistent state
    storage: Arc<S>,

    /// Services backend for blockchain interaction
    services: Arc<V>,

    /// The wallet's identity public key (hex string)
    identity_key: String,

    /// Network (mainnet or testnet)
    chain: Chain,

    /// Configuration options
    options: WalletOptions,

    /// Reserved for wallet-owned consumers; storage owns a separate stream.
    _rng: Arc<RandomSource>,

    /// Wallet signer for transaction signing
    signer: WalletSigner,

    /// Cache for pending unsigned transactions awaiting signature
    pending_transactions: Arc<RwLock<HashMap<String, PendingSignAction>>>,

    /// The user's ID in the storage system (for AuthId)
    user_id: i64,

    /// Optional privileged key manager for SecurityLevel >= 2 operations.
    /// Used for two-factor authentication where crypto operations are routed
    /// through a separate key manager.
    privileged_key_manager: Option<Arc<dyn PrivilegedKeyManager>>,

    /// Optional permissions manager for BRC-98/99 permission enforcement.
    /// When set, wallet operations will check permissions before proceeding.
    permissions_manager: Option<Arc<crate::managers::WalletPermissionsManager>>,

    /// FIFO serialization lock for spending operations.
    ///
    /// Ensures UTXO selection → sign → broadcast → state update is atomic
    /// across concurrent callers. Without this, rapid sequential `create_action`
    /// calls can select change outputs whose parent transaction hasn't propagated
    /// to the mempool yet, causing `SEEN_IN_ORPHAN_MEMPOOL` broadcast failures.
    ///
    /// `tokio::sync::Mutex` is fair (FIFO) — waiters acquire in order.
    spend_lock: Arc<Mutex<()>>,
}

/// The basket names of a request's basket insertions, in order.
fn insertion_baskets(args: &InternalizeActionArgs) -> impl Iterator<Item = &str> {
    args.outputs
        .iter()
        .filter(|o| o.protocol == "basket insertion")
        .filter_map(|o| o.insertion_remittance.as_ref())
        .map(|r| r.basket.as_str())
}

impl<S, V> Wallet<S, V>
where
    S: WalletStorageProvider + Send + Sync + 'static,
    V: WalletServices + Send + Sync + 'static,
{
    /// Creates a new Wallet instance.
    ///
    /// # Arguments
    ///
    /// * `root_key` - The root private key for key derivation. If None, uses the "anyone" key.
    /// * `storage` - Storage backend implementing `WalletStorageProvider`.
    /// * `services` - Services backend implementing `WalletServices`.
    ///
    /// # Returns
    ///
    /// A new `Wallet` instance wrapped in `Result`.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let wallet = Wallet::new(Some(root_key), storage, services).await?;
    /// ```
    pub async fn new(root_key: Option<PrivateKey>, storage: S, services: V) -> Result<Self> {
        Self::with_options(root_key, storage, services, WalletOptions::default()).await
    }

    /// Creates a new Wallet instance with custom options.
    ///
    /// # Arguments
    ///
    /// * `root_key` - The root private key for key derivation. If None, uses the "anyone" key.
    /// * `storage` - Storage backend implementing `WalletStorageProvider`.
    /// * `services` - Services backend implementing `WalletServices`.
    /// * `options` - Configuration options.
    ///
    /// # Returns
    ///
    /// A new `Wallet` instance wrapped in `Result`.
    pub async fn with_options(
        root_key: Option<PrivateKey>,
        storage: S,
        services: V,
        options: WalletOptions,
    ) -> Result<Self> {
        Self::with_chain(root_key, storage, services, options, Chain::Main).await
    }

    /// Creates a new Wallet instance with specified chain.
    ///
    /// # Arguments
    ///
    /// * `root_key` - The root private key for key derivation. If None, uses the "anyone" key.
    /// * `storage` - Storage backend implementing `WalletStorageProvider`.
    /// * `services` - Services backend implementing `WalletServices`.
    /// * `options` - Configuration options.
    /// * `chain` - The blockchain network (mainnet or testnet).
    ///
    /// # Returns
    ///
    /// A new `Wallet` instance wrapped in `Result`.
    pub async fn with_chain(
        root_key: Option<PrivateKey>,
        storage: S,
        services: V,
        options: WalletOptions,
        chain: Chain,
    ) -> Result<Self> {
        // Create the ProtoWallet for cryptographic operations
        let proto_wallet = ProtoWallet::new(root_key.clone());

        // Get the identity key
        let identity_key = proto_wallet.identity_key_hex();

        // Create the wallet signer
        let signer = WalletSigner::new(root_key);

        // Ensure storage is available
        if !storage.is_available() {
            return Err(Error::StorageNotAvailable);
        }

        // Ensure the user exists in storage and get user_id
        let (user, _is_new) = storage.find_or_insert_user(&identity_key).await?;

        // The store's value stands unless the host names one (#1101).
        if let Some(least) = options.received_take {
            storage.set_received_take(least).await?;
        }

        // Hand the storage's persisted broadcast memory to the services so
        // broadcasts send each provider only what it has not already seen
        // and keep trying the last accepting provider first (0.3.56).
        if let Some(memory) = storage.broadcast_memory() {
            services.set_broadcast_memory(memory);
        }

        let services = Arc::new(services);

        // And hand the services to the storage. The storage layer reaches the
        // chain on its own for the transactions and merkle proofs a BEEF needs
        // and cannot find locally; without this handle those paths are silently
        // dead and every BEEF is built from local knowledge alone.
        storage.set_services(services.clone());
        let rng = Arc::new(RandomSource::new(options.rng_seed));

        Ok(Self {
            proto_wallet,
            storage: Arc::new(storage),
            services,
            identity_key,
            chain,
            options,
            _rng: rng,
            signer,
            pending_transactions: Arc::new(RwLock::new(HashMap::new())),
            user_id: user.user_id,
            privileged_key_manager: None,
            permissions_manager: None,
            spend_lock: Arc::new(Mutex::new(())),
        })
    }

    /// Returns the wallet's identity public key as a hex string.
    pub fn identity_key(&self) -> &str {
        &self.identity_key
    }

    /// Returns the network this wallet is configured for.
    pub fn chain(&self) -> Chain {
        self.chain
    }

    /// Returns a reference to the storage backend.
    pub fn storage(&self) -> &S {
        &self.storage
    }

    /// Returns a reference to the services backend.
    pub fn services(&self) -> &V {
        &self.services
    }

    /// Returns the wallet options.
    pub fn options(&self) -> &WalletOptions {
        &self.options
    }

    /// Creates an AuthId for the current user.
    fn auth(&self) -> AuthId {
        AuthId::with_user_id(&self.identity_key, self.user_id)
    }

    /// The wallet's answer to what its storage's `internalize_action`
    /// answered of a received payment: `Ok` where that is a take, else the
    /// review-actions refusal.
    async fn refuse_unless_taken(
        &self,
        result: &crate::storage::StorageInternalizeActionResult,
    ) -> bsv_rs::Result<()> {
        let auth = self.auth();
        // The storage door posts a held presentation once to each named
        // instance (DECISIONS 29.1). Taken by nobody, the transaction stays
        // held (`sending`) and the result does not read as a take
        // (`StorageInternalizeActionResult::answer`): the call answers the
        // review-actions refusal with the results and the txid, as the
        // reference's
        // `throwIfUnsuccessfulInternalizeAction` (ts-stack@11faa7d1
        // `Wallet.ts:1604-1612`), its message the reference's sentence and
        // each instance's words from this user's door notes on the
        // request's history (`door_words_for`).
        let answer = result.answer();
        if answer != ReceivedAnswer::Taken {
            // The notes name the user by the number the store that wrote
            // them gives it, asked of the storage now: a storage manager may
            // have changed its active store since this wallet was built.
            let user = self.storage.find_or_insert_user(&self.identity_key).await;
            let reqs = self
                .storage
                .find_proven_tx_reqs(crate::storage::FindProvenTxReqsArgs {
                    txids: Some(vec![result.txid.clone()]),
                    ..Default::default()
                })
                .await;
            let words = match (user, reqs) {
                (Ok((user, _)), Ok(reqs)) => reqs
                    .first()
                    .map(|req| {
                        super::internalize_answer::door_words_for(&req.history, user.user_id)
                    })
                    .unwrap_or_default(),
                _ => Vec::new(),
            };
            // Said where the store said it of this payment, not of an answer
            // that is held because it cannot be read.
            let told = if result.own_send() == Some(Sends::Sending) {
                // Both words are the store's, which every handle on it shares.
                // A store that has no such read (a remote one) leaves the
                // word out of the sentence, and takes a payment on the
                // default alone.
                let standing = self.storage.received_standing(&auth, &result.txid).await;
                let standing = standing.ok().flatten();
                let word = standing.map(|standing| standing.word);
                let least = standing.map_or_else(Default::default, |s| s.taken_on);
                let waits = standing.and_then(|standing| standing.plain.waits);
                Some(match waits {
                    Some(ReceivedWait::Withheld) => {
                        super::internalize_answer::withheld_sentence(&answer)
                    }
                    _ => super::internalize_answer::held_sentence(word, least),
                })
            } else {
                None
            };
            let refusal = super::internalize_answer::refusal_of(result, &answer, told, &words);
            if let Some(refusal) = refusal {
                return Err(Error::ReviewActions(Box::new(refusal)).into());
            }
        }
        Ok(())
    }

    // =========================================================================
    // WS4.2 - Privileged Key Manager
    // =========================================================================

    /// Sets the privileged key manager for SecurityLevel >= 2 operations.
    ///
    /// When set, cryptographic operations at elevated security levels will be
    /// routed through this separate key manager for two-factor authentication.
    pub fn set_privileged_key_manager(&mut self, manager: Arc<dyn PrivilegedKeyManager>) {
        self.privileged_key_manager = Some(manager);
    }

    /// Returns a reference to the privileged key manager, if set.
    pub fn privileged_key_manager(&self) -> Option<&Arc<dyn PrivilegedKeyManager>> {
        self.privileged_key_manager.as_ref()
    }

    // =========================================================================
    // WS4.3 - Permissions Manager (BRC-98/99)
    // =========================================================================

    /// Sets the permissions manager for BRC-98/99 permission enforcement.
    ///
    /// When set, wallet operations will check permissions before proceeding.
    /// This enables protocol access control (DPACP), basket access control (DBAP),
    /// certificate access control (DCAP), and spending authorization (DSAP).
    pub fn set_permissions_manager(
        &mut self,
        manager: Arc<crate::managers::WalletPermissionsManager>,
    ) {
        self.permissions_manager = Some(manager);
    }

    /// Returns a reference to the permissions manager, if set.
    pub fn permissions_manager(&self) -> Option<&Arc<crate::managers::WalletPermissionsManager>> {
        self.permissions_manager.as_ref()
    }

    /// Checks protocol permission if a permissions manager is set.
    /// Returns Ok(()) if no manager is set or if permission is granted.
    /// `privileged`, the counterparty and the reason are the request's, as
    /// the reference passes `requestArgs.privileged`,
    /// `requestArgs.counterparty || 'self'` and `requestArgs.privilegedReason`
    /// (ts-stack@edf6e03 `WalletPermissionsManager.ts:5165-5384`), so a
    /// privileged key call needs a privileged grant when the manager
    /// differentiates them; the counterparty is `self`, `anyone` or the key's
    /// hex (#581). `seek_permission` is the request's where the reference
    /// passes it (`get_public_key` alone, #720), else `true`.
    #[allow(clippy::too_many_arguments)]
    async fn check_protocol_permission(
        &self,
        originator: Option<&str>,
        privileged: bool,
        protocol: &Protocol,
        counterparty: Option<&Counterparty>,
        reason: Option<&str>,
        usage_type: crate::managers::PermissionUsageType,
        seek_permission: bool,
    ) -> Result<()> {
        let originator = originator.unwrap_or_default();
        let counterparty = match counterparty {
            None | Some(Counterparty::Self_) => "self".to_string(),
            Some(Counterparty::Anyone) => "anyone".to_string(),
            Some(Counterparty::Other(key)) => key.to_hex(),
        };
        if let Some(ref pm) = self.permissions_manager {
            pm.ensure_protocol_permission_seeking(
                originator,
                privileged,
                seek_permission,
                protocol,
                Some(&counterparty),
                reason,
                usage_type,
            )
            .await?;
        }
        Ok(())
    }

    /// A key call under a `p <scheme>` protocol, delegated to the
    /// permissions manager's module (#726): `None` with no manager or any
    /// other name, so the call runs its ordinary check. The match runs ahead
    /// of the admin bypass and every check, as the reference's
    /// `delegateToPModuleIfNeeded` does (ts-stack@edf6e03
    /// `WalletPermissionsManager.ts:843-885`, `:5142-5385`).
    async fn module_answer<'a, A: crate::managers::ModuleCall>(
        &'a self,
        originator: Option<&'a str>,
        protocol: &Protocol,
        args: &A,
        underlying: impl FnOnce(A) -> crate::managers::ModuleFuture<'a, A::Output> + Send,
    ) -> Option<bsv_rs::Result<A::Output>> {
        self.module_name_answer(originator, &protocol.protocol_name, args, underlying)
            .await
    }

    /// `module_answer` on a basket or protocol `name` as passed: the key
    /// calls' protocol, `list_outputs`' and `relinquish_output`'s basket
    /// (#757, `WalletPermissionsManager.ts:5080-5140`).
    async fn module_name_answer<'a, A: crate::managers::ModuleCall>(
        &'a self,
        originator: Option<&'a str>,
        name: &str,
        args: &A,
        underlying: impl FnOnce(A) -> crate::managers::ModuleFuture<'a, A::Output> + Send,
    ) -> Option<bsv_rs::Result<A::Output>> {
        let manager = self.permissions_manager.as_ref()?;
        let originator = originator.unwrap_or_default();
        manager
            .delegate_key_call(name, args, originator, underlying)
            .await
    }

    /// The modules a basket and label call chains (#757): empty with no
    /// manager, else the manager's `module_chain` over the request's `p `
    /// baskets and labels.
    fn module_chain<'n>(
        &self,
        baskets: impl IntoIterator<Item = &'n str>,
        labels: impl IntoIterator<Item = &'n str>,
    ) -> bsv_rs::Result<crate::managers::ModuleChain> {
        match self.permissions_manager {
            Some(ref manager) => manager.module_chain(baskets, labels),
            None => Ok(Vec::new()),
        }
    }

    /// Checks basket access permission if a permissions manager is set.
    async fn check_basket_permission(
        &self,
        originator: Option<&str>,
        basket: &str,
        usage_type: crate::managers::BasketUsageType,
    ) -> Result<()> {
        if let Some(ref pm) = self.permissions_manager {
            pm.ensure_basket_access(originator.unwrap_or_default(), basket, None, usage_type)
                .await?;
        }
        Ok(())
    }

    /// Checks spending permission if a permissions manager is set.
    async fn check_spending_permission(
        &self,
        originator: Option<&str>,
        satoshis: u64,
    ) -> Result<()> {
        if let Some(ref pm) = self.permissions_manager {
            pm.ensure_spending_permission(originator.unwrap_or_default(), satoshis, None)
                .await?;
        }
        Ok(())
    }

    /// Checks certificate access permission if a permissions manager is set.
    async fn check_certificate_permission(
        &self,
        originator: Option<&str>,
        privileged: bool,
        verifier: &str,
        cert_type: &str,
        fields: &[String],
        usage_type: crate::managers::CertificateUsageType,
    ) -> Result<()> {
        let originator = originator.unwrap_or_default();
        if let Some(ref pm) = self.permissions_manager {
            pm.ensure_certificate_access(
                originator, privileged, verifier, cert_type, fields, None, usage_type,
            )
            .await?;
        }
        Ok(())
    }

    // =========================================================================
    // Balance and Sweep helpers (P3-07)
    // =========================================================================

    /// Returns the total spendable balance in satoshis from the default basket.
    pub async fn balance(&self) -> Result<WalletBalance> {
        let auth = self.auth();
        let mut total: u64 = 0;
        let mut offset = 0u32;
        let limit = 1000u32;

        loop {
            let args = ListOutputsArgs {
                basket: "default".to_string(),
                tags: None,
                tag_query_mode: None,
                include: None,
                include_custom_instructions: None,
                include_tags: None,
                include_labels: None,
                limit: Some(limit),
                offset: Some(offset as i32),
                seek_permission: None,
            };

            let result = self.storage.list_outputs(&auth, args).await?;

            for output in &result.outputs {
                if output.spendable {
                    total = total.saturating_add(output.satoshis);
                }
            }

            if result.outputs.len() < limit as usize {
                break;
            }
            offset += limit;
        }

        Ok(WalletBalance {
            total,
            utxos: Vec::new(),
        })
    }

    /// Returns the total spendable balance and individual UTXOs from the default basket.
    pub async fn balance_and_utxos(&self) -> Result<WalletBalance> {
        let auth = self.auth();
        let mut total: u64 = 0;
        let mut utxos = Vec::new();
        let mut offset = 0u32;
        let limit = 1000u32;

        loop {
            let args = ListOutputsArgs {
                basket: "default".to_string(),
                tags: None,
                tag_query_mode: None,
                include: None,
                include_custom_instructions: None,
                include_tags: None,
                include_labels: None,
                limit: Some(limit),
                offset: Some(offset as i32),
                seek_permission: None,
            };

            let result = self.storage.list_outputs(&auth, args).await?;

            for output in &result.outputs {
                if output.spendable {
                    total = total.saturating_add(output.satoshis);
                    utxos.push(UtxoInfo {
                        satoshis: output.satoshis,
                        outpoint: output.outpoint.to_string(),
                    });
                }
            }

            if result.outputs.len() < limit as usize {
                break;
            }
            offset += limit;
        }

        Ok(WalletBalance { total, utxos })
    }

    /// Sweeps all funds from this wallet to a target BSV address.
    pub async fn sweep_to_address(&self, address: &str) -> Result<CreateActionResult> {
        use bsv_rs::wallet::{CreateActionInput, CreateActionOutput};

        let balance_result = self.balance_and_utxos().await?;

        if balance_result.total == 0 {
            return Err(Error::InsufficientFunds {
                needed: 1,
                available: 0,
            });
        }

        // Build inputs from all UTXOs
        let mut inputs: Vec<CreateActionInput> = Vec::new();
        for utxo in &balance_result.utxos {
            let outpoint = Outpoint::from_string(&utxo.outpoint)
                .map_err(|e| Error::ValidationError(format!("Invalid outpoint: {}", e)))?;
            inputs.push(CreateActionInput {
                outpoint,
                input_description: "sweep".to_string(),
                unlocking_script: None,
                unlocking_script_length: Some(108), // P2PKH estimate
                sequence_number: None,
            });
        }

        let locking_script = address_to_p2pkh_script(address)?;

        let outputs = vec![CreateActionOutput {
            locking_script,
            satoshis: balance_result.total,
            output_description: format!("sweep to {}", address),
            basket: None,
            custom_instructions: None,
            tags: None,
        }];

        let args = CreateActionArgs {
            description: format!("Sweep {} satoshis to {}", balance_result.total, address),
            input_beef: None,
            inputs: Some(inputs),
            outputs: Some(outputs),
            lock_time: None,
            version: None,
            labels: None,
            options: None,
        };

        let result = WalletInterface::create_action(self, args, Some("sweep"))
            .await
            .map_err(|e| Error::TransactionError(e.to_string()))?;

        Ok(result)
    }

    // =========================================================================
    // WS4.1 - list_failed_actions
    // =========================================================================

    /// Lists actions (transactions) with Failed status.
    ///
    /// Queries the storage for outputs associated with transactions that have
    /// a Failed status, then returns the unique txids of those transactions.
    ///
    /// # Returns
    ///
    /// A vector of txid strings for transactions with Failed status.
    pub async fn list_failed_actions(&self) -> Result<Vec<String>> {
        let auth = self.auth();
        let args = FindOutputsArgs {
            user_id: Some(self.user_id),
            tx_status: Some(vec![TransactionStatus::Failed]),
            ..Default::default()
        };
        let outputs = self.storage.find_outputs(&auth, args).await?;
        let txids: Vec<String> = outputs
            .into_iter()
            .map(|o| o.txid)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        Ok(txids)
    }

    // =========================================================================
    // WS4.3 - Helper Methods
    // =========================================================================

    /// Destroys the wallet's storage, deleting all persisted data.
    ///
    /// Refused (`Error::SharedStore`), nothing deleted, where the storage
    /// holds another identity's wallet; done where it holds this one's, or
    /// nobody's yet (`WalletStorageWriter::destroy_for`).
    /// After calling this, the wallet should not be used further.
    pub async fn destroy(&self) -> Result<()> {
        self.storage.destroy_for(&self.identity_key).await
    }

    /// Returns the wallet's identity key as an owned String.
    ///
    /// This is a convenience method that clones the identity key.
    /// For a borrowed reference, use `identity_key()`.
    pub fn get_identity_key(&self) -> String {
        self.identity_key.clone()
    }

    /// Returns a list of known transaction IDs from storage.
    ///
    /// Queries storage for outputs associated with transactions that have
    /// been broadcast or confirmed (Completed, Unproven, Sending statuses),
    /// and returns their unique txids.
    pub async fn get_known_txids(&self) -> Result<Vec<String>> {
        let auth = self.auth();
        let args = FindOutputsArgs {
            user_id: Some(self.user_id),
            tx_status: Some(vec![
                TransactionStatus::Completed,
                TransactionStatus::Unproven,
                TransactionStatus::Sending,
            ]),
            ..Default::default()
        };
        let outputs = self.storage.find_outputs(&auth, args).await?;
        let txids: Vec<String> = outputs
            .into_iter()
            .map(|o| o.txid)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        Ok(txids)
    }

    /// Returns the storage identity key and storage name from settings.
    ///
    /// # Returns
    ///
    /// A tuple of `(storage_identity_key, storage_name)`.
    pub fn get_storage_identity(&self) -> (String, String) {
        let settings = self.storage.get_settings();
        (
            settings.storage_identity_key.clone(),
            settings.storage_name.clone(),
        )
    }

    /// Lists actions (transactions) with NoSend status.
    ///
    /// Queries the storage for outputs associated with transactions that have
    /// a NoSend status, then returns the unique txids of those transactions.
    ///
    /// # Returns
    ///
    /// A vector of txid strings for transactions with NoSend status.
    pub async fn list_no_send_actions(&self) -> Result<Vec<String>> {
        let auth = self.auth();
        let args = FindOutputsArgs {
            user_id: Some(self.user_id),
            tx_status: Some(vec![TransactionStatus::NoSend]),
            ..Default::default()
        };
        let outputs = self.storage.find_outputs(&auth, args).await?;
        let txids: Vec<String> = outputs
            .into_iter()
            .map(|o| o.txid)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        Ok(txids)
    }

    /// The key route of one call: the privileged key manager for
    /// `privileged: true`, the everyday `ProtoWallet` otherwise (#186).
    fn key_route<'a>(&'a self, originator: Option<&'a str>) -> key_route::KeyRoute<'a> {
        key_route::KeyRoute::new(
            &self.proto_wallet,
            self.privileged_key_manager.as_ref(),
            originator,
        )
    }
}

// =============================================================================
// WalletInterface Implementation
// =============================================================================

impl<S, V> Wallet<S, V>
where
    S: WalletStorageProvider + Send + Sync + 'static,
    V: WalletServices + Send + Sync + 'static,
{
    /// The BEEF of the inputs of the action `txid`, just signed, as it leaves:
    /// `beef`, parsed from the `bytes` the action was made with, but where the
    /// store cut its own copy at a proof that came since. A proven transaction
    /// needs nothing of what it was built on, and one that has ended there is
    /// neither posted nor handed on. Nothing is asked where all of it is
    /// proven, nor of a store that is not in this process: a remote one is
    /// asked no question more for a whole bundle, which leaves as it was given.
    /// A store that does not answer changes nothing.
    async fn as_the_store_has_it(
        &self,
        txid: &str,
        bytes: &[u8],
        beef: bsv_rs::transaction::Beef,
    ) -> bsv_rs::transaction::Beef {
        use crate::txid_text::BeefText;
        let unproven =
            |tx: &bsv_rs::transaction::BeefTx| tx.bump_index().is_none() && !tx.is_txid_only();
        if !beef.txs().iter().any(unproven) || !self.storage.checks_received_beef_in_process().await
        {
            return beef;
        }
        let asked = crate::storage::FindProvenTxReqsArgs {
            txids: Some(vec![txid.to_string()]),
            ..Default::default()
        };
        let reqs = match self.storage.find_proven_tx_reqs(asked).await {
            Ok(reqs) => reqs,
            Err(e) => {
                tracing::warn!(txid = %txid, error = %e, "The signed action's request was not read: its BEEF is the one it was made with");
                return beef;
            }
        };
        let stored = reqs.into_iter().find(|req| req.txid == txid);
        let stored = stored.and_then(|req| req.input_beef);
        let Some(stored) = stored.filter(|stored| stored != bytes) else {
            return beef;
        };
        match bsv_rs::transaction::Beef::from_binary(&stored) {
            Ok(stored) => {
                let left = stored.unproven_txids().into_iter();
                let left: std::collections::HashSet<String> = left.collect();
                let cut = beef.unproven_txids().iter().any(|t| !left.contains(t));
                if cut {
                    stored
                } else {
                    beef
                }
            }
            Err(_) => beef,
        }
    }

    /// The sign door's abort after a signing or process failure. Returns the
    /// sentence the caller's error ends with: the release where the store's
    /// abort answered it; on a busy store, which wrote nothing, that the
    /// action is still reserved; on any other error, only what is true
    /// whatever the store did.
    async fn release_after_failure(&self, auth: &AuthId, reference: &str, step: &str) -> String {
        let args = bsv_rs::wallet::AbortActionArgs {
            reference: reference.to_string(),
        };
        let abort_err = match self.storage.abort_action(auth, args).await {
            Ok(answer) if answer.aborted => {
                return "Transaction aborted and UTXOs released.".to_string();
            }
            Ok(_) => {
                tracing::error!(reference = %reference, "The abort after a {step} error answered that it aborted nothing");
                return "Its abort answered that nothing was aborted: abortAction on its \
                        reference releases its coins if it is still reserved."
                    .to_string();
            }
            Err(abort_err) => abort_err,
        };
        tracing::error!(reference = %reference, error = %abort_err, "Failed to abort transaction after {step} error");
        if matches!(abort_err, Error::StoreBusy { .. }) {
            format!(
                "The release of its coins did not complete ({abort_err}): the action is \
                 still reserved under its reference, and abortAction releases it."
            )
        } else {
            format!(
                "Its abort answered an error ({abort_err}): abortAction on its reference \
                 releases its coins if it is still reserved."
            )
        }
    }

    /// The answer to a deferred draft that was not built: its action is
    /// released at the store, and the error says so only where it was.
    async fn refuse_deferred(&self, auth: &AuthId, reference: &str, e: Error) -> bsv_rs::Error {
        if !matches!(e, Error::DraftRefused { .. }) {
            let release = self.release_after_failure(auth, reference, "build").await;
            return internal_fault(format!("Failed to build transaction: {e}. {release}"));
        }
        let args = bsv_rs::wallet::AbortActionArgs {
            reference: reference.to_string(),
        };
        match self.storage.abort_action(auth, args).await {
            Ok(answer) if answer.aborted => e.released().into(),
            Ok(_) => {
                tracing::error!(reference = %reference, "The abort of a refused draft's action answered that it aborted nothing");
                e.into()
            }
            Err(abort_err) => {
                tracing::error!(reference = %reference, error = %abort_err, "Failed to abort the action of a refused draft");
                e.into()
            }
        }
    }

    /// Post signed actions by reference or txid, using the reference's `sendWith` path.
    ///
    /// Build with `create_action_offering` and `no_send`, then pass the handles in
    /// `send_with` with `is_send_with = true` and `is_new_tx = false`. A single
    /// handle may also be supplied as `reference` or `txid`. No wallet spending
    /// lock is taken, so independent signed actions may be posted concurrently.
    /// The storage resolves handles within this wallet, rebuilds the BEEF, and
    /// records each broadcaster's word after releasing its writer.
    ///
    /// An unsigned template returns `Error::InvalidTransactionStatus` without
    /// writes. An unknown handle returns `failed`; an already posted action
    /// returns `unproven` without another post, as at ts-stack edf6e03.
    /// `is_no_send` without `is_send_with` returns an empty result unchanged;
    /// `is_delayed` schedules the actions and returns their `sending` results.
    /// This door does not sign: `is_new_tx` and `raw_tx` are refused.
    ///
    /// # Errors
    /// Returns a validation error for an invalid originator, an invalid operation
    /// for signing arguments, or the storage's typed refusal before posting.
    pub async fn process_action(
        &self,
        mut args: StorageProcessActionArgs,
        originator: Option<&str>,
    ) -> Result<crate::storage::StorageProcessActionResults> {
        validate_originator(originator)?;
        if args.is_new_tx || args.raw_tx.is_some() {
            return Err(Error::InvalidOperation(
                "process_action posts stored signed actions; build or sign them before posting"
                    .to_string(),
            ));
        }
        // A wallet call requests a post; storage also has a legacy update-only
        // call with neither is_new_tx nor is_send_with set.
        if !args.is_no_send {
            args.is_send_with = true;
        }
        self.storage.process_action(&self.auth(), args).await
    }

    /// The owner's word on #188 (2026-10-26): one read of every certificate
    /// this wallet's storage holds, each re-verified as the issuance door now
    /// verifies (bsv-rs's `Certificate::verify` under BRC-52's derived key,
    /// bsv-rs #251 and #299), the count logged and answered. A one-off for a
    /// host to run once after the 0.9.0-beta.2 pin; it changes nothing and
    /// deletes nothing. Zero failures are expected if every stored certificate
    /// was issued by the reference or this crate at the pin.
    ///
    /// # Errors
    /// Returns the storage's error if a page cannot be read.
    pub async fn reverify_stored_certificates(&self) -> Result<StoredCertificateReverification> {
        const PAGE: u32 = 10_000;
        let auth = self.auth();
        let mut tally = StoredCertificateReverification::default();
        loop {
            let args = ListCertificatesArgs {
                certifiers: Vec::new(),
                types: Vec::new(),
                limit: Some(PAGE),
                offset: Some(tally.checked),
                privileged: None,
                privileged_reason: None,
            };
            let page = self.storage.list_certificates(&auth, args).await?;
            let read = page.certificates.len() as u32;
            for entry in page.certificates {
                let certificate = entry.certificate;
                let raw = super::certificate_issuance::CertificateResponse {
                    cert_type: certificate.certificate_type,
                    serial_number: certificate.serial_number,
                    subject: certificate.subject,
                    certifier: certificate.certifier,
                    revocation_outpoint: certificate.revocation_outpoint,
                    fields: crate::seeded::plain(&certificate.fields),
                    signature: certificate.signature,
                };
                if !super::certificate_issuance::issued_certificate_verifies(&raw) {
                    tracing::warn!(
                        cert_type = %raw.cert_type,
                        serial_number = %raw.serial_number,
                        certifier = %raw.certifier,
                        "stored certificate does not verify under the derived key"
                    );
                    tally.failed += 1;
                }
            }
            tally.checked += read;
            if read < PAGE {
                break;
            }
        }
        tracing::info!(
            checked = tally.checked,
            failed = tally.failed,
            "stored certificates re-verified (#188)"
        );
        Ok(tally)
    }

    /// `createAction` with the host's offer (bsv-wallet-cli #44): `offer`
    /// is the output ids of the change coins the host offers, and the
    /// allocation takes from these only, under concurrency too (the dry-run
    /// pick and the locked set are both intersected with it). An offer that
    /// does not cover the action, or an empty one, refuses
    /// `Insufficient funds:`. The `WalletInterface` method is unchanged:
    /// it offers every coin. The host never writes around the door to hold
    /// back the coins it does not offer.
    ///
    /// `must_spend` (#353, bsv-wallet-cli #313) is the output ids of the
    /// coins the action spends: each is allocated ahead of the pick, counts
    /// toward the target and is signed as a picked coin (storage-provided
    /// change, the wallet's derivation); the pick funds the remainder and the
    /// fee from the rest of the offer and change returns as always. Each must
    /// be wallet-managed change inside the offer, unspent and this user's;
    /// a received coin meets the rule a picked one does
    /// ([`WalletOptions::received_take`]: at the default a node holds its
    /// payment; `underReceivedRule`, or `underReceivedRule:<txid>` for that
    /// payment alone, where the host waits for the proof, or where it arrived
    /// over a transaction with no proof and that is not checked).
    /// Any other is refused by name, nothing written. Empty: the
    /// offer alone, as before.
    pub async fn create_action_offering(
        &self,
        args: CreateActionArgs,
        originator: Option<&str>,
        offer: &[i64],
        must_spend: &[i64],
    ) -> bsv_rs::Result<CreateActionResult> {
        self.create_action_at(args, originator, Some(offer), must_spend)
            .await
    }

    async fn create_action_at(
        &self,
        args: CreateActionArgs,
        originator: Option<&str>,
        offer: Option<&[i64]>,
        must_spend: &[i64],
    ) -> bsv_rs::Result<CreateActionResult> {
        validate_originator(originator)?;
        // ts-stack@edf6e03 Wallet.ts:1154 validates the arguments before any
        // storage call; the sqlx door runs the same checks again (#416).
        // With a manager a `p nosend` label is the module chain's (the
        // keeper's 2026-11-04 reading): the door judges the rest, and the
        // chain refuses it with the chained calls' one text.
        let door = self.nosend_labels_dropped(&args);
        super::create_args::validate_create_action_args(door.as_ref().unwrap_or(&args))?;

        // Serialize spending operations to prevent UTXO contention and
        // change-output chaining failures (SEEN_IN_ORPHAN_MEMPOOL).
        let spend_guard = self.spend_lock.lock().await;

        let (args, chain) = self.create_action_admit(args, originator).await?;
        // A `sendWith` with no inputs and no outputs is not a new
        // transaction (validationHelpers.ts 805-807): nothing is built, and
        // the stored post takes no spend lock.
        let result = if super::create_args::is_send_with_alone(&args) {
            drop(spend_guard);
            self.send_with_alone(args).await?
        } else {
            self.create_action_checked(args, offer, must_spend, spend_guard)
                .await?
        };
        let module_originator = originator.unwrap_or_default();
        crate::managers::chain_response::<CreateActionArgs>(&chain, result, module_originator).await
    }

    /// `create_action` with a `sendWith` and no inputs and no outputs: the
    /// reference's `isNewTx` false (ts-stack 57c5f130 `validationHelpers.ts`
    /// 805-807). No coin is taken, no transaction row is added and nothing
    /// is signed (`signer/methods/createAction.ts` 87 skips `createNewTx`);
    /// the named transactions go through the stored post
    /// (`processAction`, 132-137 and 304-323: `isNewTx` false, `isSendWith`
    /// true, `isNoSend` and `isDelayed` from the options), the path
    /// [`Wallet::process_action`] takes, without the spend lock. The answer
    /// carries `sendWithResults` alone, one entry a named txid: no `txid`,
    /// `tx` or `noSendChange`, since no transaction was made (87-129 set
    /// them inside the new-transaction branch only). Its caller has run
    /// the permission checks of any `create_action`, which with no output
    /// ask no spending authorization, on the arguments the modules answered.
    async fn send_with_alone(&self, args: CreateActionArgs) -> bsv_rs::Result<CreateActionResult> {
        let options = args.options.unwrap_or_default();
        let named = options.send_with.unwrap_or_default();
        let process = StorageProcessActionArgs {
            is_new_tx: false,
            is_send_with: true,
            is_no_send: options.no_send.unwrap_or(false),
            is_delayed: options.accept_delayed_broadcast.unwrap_or(false),
            txid: None,
            raw_tx: None,
            reference: None,
            send_with: named.iter().map(bsv_rs::Txid::to_string).collect(),
        };
        let processed = self.storage.process_action(&self.auth(), process).await?;
        let sent = processed.send_with_results.unwrap_or_default();
        Ok(CreateActionResult {
            send_with_results: Some(
                sent.iter()
                    .map(super::internalize_answer::send_result)
                    .collect(),
            ),
            ..Default::default()
        })
    }

    /// With a manager, `args` without the labels the module chain reads as
    /// `p nosend <payload>`, for the door to judge; `None` when none is
    /// dropped. A label the chain does not read so (`P NoSend ...`) stays
    /// the door's.
    fn nosend_labels_dropped(&self, args: &CreateActionArgs) -> Option<CreateActionArgs> {
        let labels = args.labels.as_deref().unwrap_or_default();
        let nosend = crate::managers::is_nosend_label;
        if self.permissions_manager.is_none() || !labels.iter().any(|l| nosend(l)) {
            return None;
        }
        let kept = labels.iter().filter(|l| !nosend(l)).cloned().collect();
        Some(CreateActionArgs {
            labels: Some(kept),
            ..args.clone()
        })
    }

    /// `create_action`'s modules and permission checks (#757): the chain the
    /// outputs' `p <scheme>` baskets and the `p <scheme>` labels name, ahead
    /// of every check (`WalletPermissionsManager.ts:4300-4302`), `nosend`
    /// refused with the chained calls' one text; the basket checks
    /// (`:4305-4312`); `onRequest` in order, its arguments validated again
    /// as the reference's underlying call validates its own
    /// (`callCreateActionWithPModules`, `:4500-4520`); then the spending
    /// check on the arguments the modules answered, as the reference
    /// authorises the spend of the action they built (`getExactActionSpend`,
    /// `:4516`): a module cannot lift the ceiling.
    async fn create_action_admit(
        &self,
        args: CreateActionArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<(CreateActionArgs, crate::managers::ModuleChain)> {
        let outputs = args.outputs.as_deref().unwrap_or_default();
        let chain = self.module_chain(
            outputs.iter().filter_map(|o| o.basket.as_deref()),
            args.labels.iter().flatten().map(String::as_str),
        )?;
        self.check_create_baskets(&args, originator).await?;
        let module_originator = originator.unwrap_or_default();
        let args = crate::managers::chain_request(&chain, args, module_originator).await?;
        if !chain.is_empty() {
            super::create_args::validate_create_action_args(&args)?;
        }
        self.check_create_spending(&args, originator).await?;
        Ok((args, chain))
    }

    /// `create_action`'s basket checks; a `p <scheme>` basket is its
    /// module's (`:4305`).
    async fn check_create_baskets(
        &self,
        args: &CreateActionArgs,
        originator: Option<&str>,
    ) -> Result<()> {
        if self.permissions_manager.is_none() {
            return Ok(());
        }
        let outputs = args.outputs.as_deref().unwrap_or_default();
        for basket in outputs.iter().filter_map(|o| o.basket.as_deref()) {
            if crate::managers::module_scheme(basket).is_none() {
                let insertion = crate::managers::BasketUsageType::Insertion;
                self.check_basket_permission(originator, basket, insertion)
                    .await?;
            }
        }
        Ok(())
    }

    /// `internalize_action`'s basket and label checks, ahead of its
    /// validation and its module chain, as the reference's manager asks
    /// before the underlying call (ts-stack@4d0ea63c8
    /// `WalletPermissionsManager.ts:5056-5072`): each basket insertion's
    /// basket that is not a `p ` basket at insertion usage, then each label
    /// that is not a `p ` label at apply usage, the request's description
    /// the reason for both (`authorizeInternalizeActionBaskets`,
    /// `authorizeInternalizeActionLabels`, `:4991-5021`). Nothing with no
    /// manager.
    async fn check_internalize_baskets_and_labels(
        &self,
        args: &InternalizeActionArgs,
        originator: Option<&str>,
    ) -> Result<()> {
        let Some(ref pm) = self.permissions_manager else {
            return Ok(());
        };
        let originator = originator.unwrap_or_default();
        let reason = Some(args.description.as_str());
        let not_a_module = |name: &&str| crate::managers::module_scheme(name).is_none();
        for basket in insertion_baskets(args).filter(not_a_module) {
            let insertion = crate::managers::BasketUsageType::Insertion;
            pm.ensure_basket_access(originator, basket, reason, insertion)
                .await?;
        }
        let labels = args.labels.iter().flatten().map(String::as_str);
        for label in labels.filter(not_a_module) {
            pm.ensure_label_apply_access(originator, label, reason)
                .await?;
        }
        Ok(())
    }

    /// `create_action`'s spending check (BRC-98/99) on the total output
    /// satoshis.
    async fn check_create_spending(
        &self,
        args: &CreateActionArgs,
        originator: Option<&str>,
    ) -> Result<()> {
        let total_satoshis = super::create_args::outputs_total(args)?;
        if total_satoshis > 0 {
            self.check_spending_permission(originator, total_satoshis)
                .await?;
        }
        Ok(())
    }

    /// `list_outputs` past its basket check: the limit validated, then
    /// storage, as for a module's arguments (#757).
    async fn list_outputs_unchecked(
        &self,
        args: ListOutputsArgs,
    ) -> bsv_rs::Result<ListOutputsResult> {
        // validateListOutputsArgs, validationHelpers.ts:1647 (#226); its
        // offset at 1648 carries no minimum (BRC-100's reverse paging).
        validate_list_limit(args.limit)?;

        let auth = self.auth();

        let result = self.storage.list_outputs(&auth, args).await?;

        Ok(result)
    }

    /// `relinquish_output` past its basket check, under the spend lock its
    /// caller holds (#757).
    async fn relinquish_output_unchecked(
        &self,
        args: RelinquishOutputArgs,
    ) -> bsv_rs::Result<RelinquishOutputResult> {
        let auth = self.auth();

        let _result = self.storage.relinquish_output(&auth, args).await?;

        Ok(RelinquishOutputResult { relinquished: true })
    }

    /// `create_action_at` past its permission checks and modules.
    async fn create_action_checked(
        &self,
        args: CreateActionArgs,
        offer: Option<&[i64]>,
        must_spend: &[i64],
        spend_guard: tokio::sync::MutexGuard<'_, ()>,
    ) -> bsv_rs::Result<CreateActionResult> {
        let auth = self.auth();
        let args = with_trust_self_default(args, self.options.trust_self.as_deref());

        // Check if we should sign and process immediately
        let sign_and_process = args
            .options
            .as_ref()
            .and_then(|o| o.sign_and_process)
            .unwrap_or(true);

        // BRC-100 isSignAction, ported verbatim from the authoritative TS SDK
        // (ts-sdk src/wallet/validationHelpers.ts):
        //
        //   vargs.isSignAction = vargs.isNewTx &&
        //     (!vargs.options.signAndProcess ||
        //      vargs.inputs.some(i => i.unlockingScript === undefined))
        //
        // The second disjunct is the one this port was missing: ANY caller
        // input declared with only `unlockingScriptLength` (no script yet)
        // FORCES the deferred-signing path, because the wallet cannot produce
        // that script — the caller builds it (a covenant unlock, a multisig,
        // ...) and supplies it later via sign_action. Checking only
        // `sign_and_process` made create_action try to sign such an input
        // itself and abort with "requires signing but has no
        // derivation_prefix", which broke every two-phase covenant spend
        // against this wallet while the same call succeeded on the TS stack.
        let is_sign_action =
            is_sign_action(sign_and_process, args.inputs.as_deref().unwrap_or(&[]));

        let no_send = args
            .options
            .as_ref()
            .and_then(|o| o.no_send)
            .unwrap_or(false);

        let accept_delayed_broadcast = args
            .options
            .as_ref()
            .and_then(|o| o.accept_delayed_broadcast)
            .unwrap_or(false);

        // The store may answer more than the caller asked back: the wallet
        // checks and posts with it, and trims its own answer.
        let left_out = LeftOut::of(&args);
        let return_txid_only = left_out.all;

        let send_with: Vec<String> = args
            .options
            .as_ref()
            .and_then(|o| o.send_with.clone())
            .map(|txids| txids.iter().map(bsv_rs::Txid::to_string).collect())
            .unwrap_or_default();

        // The door (bsv-wallet-cli #44): with signAndProcess, the create
        // step, the signing and processAction's writes are ONE write
        // transaction in the storage, committed once; the broadcast comes
        // after. A refusal leaves nothing written, so a busy is honestly
        // WalletBusy. The signer here is local CPU only.
        let key_deriver = self.proto_wallet.key_deriver();
        // The post this call makes is in flight from before the door's
        // commit (#945): the named transactions now, the action and what
        // it spends as it is signed, inside the door's write.
        let posts_now = !is_sign_action && !no_send && !accept_delayed_broadcast;
        let in_flight = match posts_now {
            true => self.storage.post_in_flight(&send_with).await,
            false => crate::storage::PostInFlight::inert(),
        };
        let in_flight = &in_flight;
        let sign = |storage_result: &crate::storage::StorageCreateActionResult| -> Result<Vec<u8>> {
            // The draft is checked and built once; the signer reads what
            // was built and nothing else of the draft. A script the caller
            // gave for an input it named is on that input, and the signer
            // inserts it without signing.
            let built =
                build_unsigned_transaction(storage_result, Some(key_deriver), &args, &self.options)
                    .map_err(|e| match e {
                        e @ Error::DraftRefused { .. } => e,
                        e => Error::TransactionError(format!("Failed to build transaction: {e}")),
                    })?;

            // Sign the transaction using the wallet signer
            let signed =
                self.signer
                    .sign_transaction(&built.raw_tx, &built.inputs, &self.proto_wallet)?;
            in_flight.cover(&[compute_txid(&signed)]);
            let spent = storage_result.inputs.iter();
            in_flight.cover(&spent.map(|i| i.source_txid.clone()).collect::<Vec<_>>());
            Ok(signed)
        };
        let door = crate::storage::CreateActionDoor {
            offer,
            must_spend,
            sign_and_process: (!is_sign_action).then(|| crate::storage::SignAndProcess {
                sign: &sign,
                process: StorageProcessActionArgs {
                    is_new_tx: true,
                    is_send_with: !send_with.is_empty(),
                    is_no_send: no_send,
                    is_delayed: accept_delayed_broadcast,
                    txid: None,
                    raw_tx: None,
                    reference: None,
                    send_with: send_with.clone(),
                },
            }),
        };
        // An action signed later is posted from what the wallet keeps of it,
        // so every store is asked for its sources whole (#1025).
        let asked = match is_sign_action {
            true => crate::storage::draft_sources::asking_them_whole(args.clone()),
            false => args.clone(),
        };
        let at_door = self.storage.create_action_at_door(&auth, asked, door);
        let at_door = in_flight.present(at_door).await;
        if at_door.is_err() {
            // No post follows a refusal of the door.
            in_flight.release();
        }
        let done = match at_door {
            Ok(done) => done,
            Err(crate::storage::DoorRefusal::Create(e)) => return Err(e.into()),
            Err(crate::storage::DoorRefusal::Sign(e @ Error::DraftRefused { .. })) => {
                tracing::error!(error = %e, "The store's draft was refused in create_action");
                return Err(e.into());
            }
            Err(crate::storage::DoorRefusal::Sign(e)) => {
                // Signing failed inside the door: rolled back, nothing written.
                tracing::error!(error = %e, "Signing failed in create_action; the action was not written");
                return Err(internal_fault(format!(
                    "Signing failed: {}. Transaction aborted and UTXOs released.",
                    e
                )));
            }
            // The signed transaction itself refused: nothing of it stands.
            Err(crate::storage::DoorRefusal::Process(e @ Error::TransactionRefused(_))) => {
                tracing::error!(error = %e, "Process action failed in create_action; the action was not written");
                return Err(internal_fault(format!(
                    "Process action failed: {}. Transaction aborted and UTXOs released.",
                    e
                )));
            }
            // Any other error keeps its class and says nothing of the coins: a
            // local store rolled the one transaction back (a busy one may be
            // repeated unchanged), a remote one holds the action (#980).
            Err(crate::storage::DoorRefusal::Process(e)) => return Err(e.into()),
        };
        let storage_result = done.created;

        // Signed and processed in the door: broadcast and answer.
        if let Some(processed) = done.processed {
            let crate::storage::DoorProcessed {
                txid,
                raw_tx: signed_tx,
                results: mut process_result,
            } = processed;

            // Debug: Log storage result outputs
            for (i, output) in storage_result.outputs.iter().enumerate() {
                tracing::debug!(
                    vout = output.vout,
                    satoshis = output.satoshis,
                    locking_script = %output.locking_script,
                    locking_script_len = output.locking_script.len(),
                    provided_by = ?output.provided_by,
                    purpose = ?output.purpose,
                    derivation_suffix = ?output.derivation_suffix,
                    "Storage output {}", i
                );
            }

            tracing::debug!(
                txid = %txid,
                raw_tx_hex = %hex::encode(&signed_tx),
                raw_tx_len = signed_tx.len(),
                "processAction done in the door with the signed transaction"
            );

            // Log the process result for debugging
            tracing::debug!(
                send_with_results = ?process_result.send_with_results,
                not_delayed_results = ?process_result.not_delayed_results,
                "processAction returned"
            );

            // Under returnTXIDOnly this crate's own store answers no BEEF.
            // processAction moved the untrimmed input BEEF to the committed
            // proof request. Read it only when this call must post at once.
            let unanswered = return_txid_only && storage_result.input_beef.is_none();
            let stored_input_beef = if unanswered && !no_send && !accept_delayed_broadcast {
                self.storage
                    .find_proven_tx_reqs(crate::storage::FindProvenTxReqsArgs {
                        txids: Some(vec![txid.clone()]),
                        ..Default::default()
                    })
                    .await?
                    .into_iter()
                    .find(|req| req.txid == txid)
                    .and_then(|req| req.input_beef)
            } else {
                None
            };
            let input_beef = stored_input_beef
                .as_ref()
                .or(storage_result.input_beef.as_ref());

            // Build the full BEEF (signed tx + ancestor proofs) for broadcasting and returning to caller,
            // trimmed for the caller where it knows a transaction the store answered whole
            let mut trimmed_beef = None;
            let full_beef_bytes = if let Some(input_beef_bytes) = input_beef {
                match bsv_rs::transaction::Beef::from_binary(input_beef_bytes) {
                    Ok(mut beef) => 'build: {
                        if let Err(e) = beef.merge_raw_tx(signed_tx.clone(), None) {
                            tracing::error!(txid = %txid, error = %e, "Failed to merge the signed transaction into the input BEEF");
                            break 'build None;
                        }

                        // Prune to the subject tx's ANCESTOR CLOSURE. An over-inclusive
                        // inputBEEF (e.g. one carrying a counterparty's fee-reserve sibling
                        // that is NOT an ancestor of `txid`) breaks ARC: its handler decodes
                        // via go-sdk ParseBeef — which rebuilds a V1 BEEF from the subject's
                        // ancestry ONLY, dropping non-ancestor txs — then advances its read
                        // cursor by len(re-serialized) instead of len(consumed). The dropped
                        // sibling's bytes are left over and mis-parsed as a bogus tx
                        // ("lockingScript(N): got M bytes: unexpected EOF" -> HTTP 400). Sending
                        // only the subject + ancestors makes ParseBeef length-stable so ARC
                        // parses cleanly (BRC-62: a BEEF should carry exactly the subject's
                        // dependency graph). BUMPs are left intact — retained txs' bump_index
                        // still resolves; surplus BUMPs are harmless.
                        let before = beef.txs().len();
                        super::send_set::keep_ancestor_closure(
                            &mut beef,
                            std::slice::from_ref(&txid),
                        );
                        if beef.txs().len() < before {
                            tracing::debug!(
                                txid = %txid,
                                pruned = before - beef.txs().len(),
                                kept = beef.txs().len(),
                                "Pruned BEEF to subject ancestor closure for ARC compatibility"
                            );
                        }

                        // Force V1 for ARC compatibility
                        let can_downgrade = beef.txs().iter().all(|tx| !tx.is_txid_only());
                        if can_downgrade && beef.version != bsv_rs::transaction::BEEF_V1 {
                            beef.version = bsv_rs::transaction::BEEF_V1;
                        }

                        match beef.to_binary() {
                            Ok(bytes) => {
                                trimmed_beef = left_out.of_posted(&txid, beef);
                                Some(bytes)
                            }
                            Err(e) => {
                                tracing::error!(txid = %txid, error = %e, "Failed to write the broadcast BEEF");
                                None
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!(txid = %txid, error = %e, "Failed to parse input BEEF");
                        None
                    }
                }
            } else {
                None
            };

            drop(spend_guard);

            // Broadcast the transaction if not no_send and not delayed
            // BUG-002/BUG-003 FIX: Update status AFTER broadcast attempt, not before
            if !no_send && !accept_delayed_broadcast {
                if let Some(ref beef_bytes) = full_beef_bytes {
                    // Validate BEEF structure and log its shape
                    match bsv_rs::transaction::Beef::from_binary(beef_bytes) {
                        Ok(parsed) => {
                            in_flight.cover(&super::send_set::carried_whole(&parsed));
                            // Structural validation: check leaf count and input coverage
                            if let Err(validation_err) =
                                crate::storage::broadcast::validate_beef_for_broadcast(
                                    &parsed, &txid,
                                )
                            {
                                tracing::warn!(
                                    txid = %txid,
                                    error = %validation_err,
                                    "BEEF structural validation warning (broadcast will proceed)"
                                );
                            }

                            tracing::info!(
                                txid = %txid,
                                beef_version = parsed.version,
                                num_bumps = parsed.bumps().len(),
                                num_txs = parsed.txs().len(),
                                beef_len = beef_bytes.len(),
                                "BEEF parsed for broadcast"
                            );
                        }
                        Err(e) => {
                            tracing::error!(
                                txid = %txid,
                                error = %e,
                                "BEEF pre-broadcast validation FAILED"
                            );
                        }
                    }
                    // One post: the action and every named transaction the
                    // process step queued with it in this call.
                    super::send_set::post_action_with_named(
                        &*self.storage,
                        &*self.services,
                        &txid,
                        beef_bytes,
                        &mut process_result.send_with_results,
                        in_flight,
                    )
                    .await;
                } else {
                    // The wallet's own fault, before any post: nothing reached a
                    // broadcaster, so the action is aborted (its inputs released)
                    // and the caller gets the error.
                    tracing::warn!(txid = %txid, "No BEEF available for broadcast");
                    in_flight.release();
                    if let Err(abort_err) = self
                        .storage
                        .abort_action(
                            &auth,
                            bsv_rs::wallet::AbortActionArgs {
                                reference: storage_result.reference.clone(),
                            },
                        )
                        .await
                    {
                        tracing::error!(txid = %txid, error = %abort_err, "Failed to abort transaction after a broadcast it could not build");
                    }
                    return Err(internal_fault(format!(
                        "No BEEF available for broadcast of txid {}. Transaction aborted and inputs released.",
                        txid
                    )));
                }
            }

            // Convert txid string to [u8; 32]
            let txid_bytes =
                hex::decode(&txid).map_err(|e| internal_fault(format!("Invalid txid: {}", e)))?;
            let mut txid_array = [0u8; 32];
            txid_array.copy_from_slice(&txid_bytes);
            let txid_array = bsv_rs::Txid::from_display_bytes(txid_array);

            return Ok(CreateActionResult {
                txid: Some(txid_array),
                tx: (!return_txid_only).then_some(signed_tx),
                no_send_change: storage_result.no_send_change_output_vouts.map(|vouts| {
                    vouts
                        .into_iter()
                        .map(|v| Outpoint {
                            txid: txid_array,
                            vout: v,
                        })
                        .collect()
                }),
                send_with_results: process_result.send_with_results.map(|results| {
                    results
                        .iter()
                        .map(super::internalize_answer::send_result)
                        .collect()
                }),
                signable_transaction: None,
                input_type: None,
                inputs: None,
                reference_number: None,
                beef: trimmed_beef
                    .or(full_beef_bytes)
                    .filter(|_| !return_txid_only),
            });
        }

        // Return the result with signable transaction for external signing
        // Build transaction before consuming storage_result fields
        // Pass the key_deriver so we can compute locking scripts for change outputs
        // The call still holds the request, so the draft is checked against
        // it here too; signAction signs these bytes and asks the store nothing.
        let built = build_unsigned_transaction(
            &storage_result,
            Some(self.proto_wallet.key_deriver()),
            &args,
            &self.options,
        );
        let Built {
            raw_tx: unsigned_tx,
            inputs: signer_inputs,
        } = match built {
            Ok(built) => built,
            Err(e) => {
                let reference = &storage_result.reference;
                return Err(self.refuse_deferred(&auth, reference, e).await);
            }
        };
        let reference = storage_result.reference.clone();
        // What is handed back is made before anything is kept: where it
        // cannot be made the action is released, as for every other failure
        // to build.
        let (reference_bytes, atomic_beef) =
            match signable_parts(&storage_result, &unsigned_tx, &left_out) {
                Ok(parts) => parts,
                Err(e) => return Err(self.refuse_deferred(&auth, &reference, e).await),
            };

        // The request's inputs are the first of the draft and remain the
        // caller's even if their stored outputs carry derivation. What
        // follows is the store's addition, whoever the draft says provided
        // it, and is the wallet's to sign.
        let caller_inputs = args.inputs.as_deref();
        let named = caller_inputs.unwrap_or(&[]).len();
        let added = signer_inputs.iter().skip(named);
        let storage_inputs = added.map(|input| input.vin).collect();

        // Like the reference's pendingSignActions, retain the caller's lengths
        // from the create args alongside the transaction until sign_action.
        let unlocking_script_lengths = caller_inputs
            .unwrap_or(&[])
            .iter()
            .map(|input| input.unlocking_script_length)
            .collect();

        // Cache the pending transaction for later signing via sign_action
        let pending_tx = PendingTransaction {
            reference: reference.clone(),
            raw_tx: unsigned_tx.clone(),
            inputs: signer_inputs,
            input_beef: storage_result.input_beef.clone(),
            is_no_send: no_send,
            is_delayed: accept_delayed_broadcast,
            send_with: args
                .options
                .as_ref()
                .and_then(|o| o.send_with.clone())
                .map(|txids| txids.iter().map(bsv_rs::Txid::to_string).collect())
                .unwrap_or_default(),
            created_at: Utc::now(),
        };

        // Store in the pending transactions cache
        {
            let mut cache = self.pending_transactions.write().await;
            // Clean up expired pending transactions while we have the lock
            let cutoff = Utc::now() - chrono::Duration::seconds(PENDING_TRANSACTION_TTL_SECS);
            cache.retain(|_, tx| tx.transaction.created_at > cutoff);
            // Add the new pending transaction
            cache.insert(
                reference.clone(),
                PendingSignAction {
                    transaction: pending_tx,
                    storage_inputs,
                    unlocking_script_lengths,
                    left_out,
                },
            );
        }

        Ok(CreateActionResult {
            txid: None,
            tx: None,
            no_send_change: storage_result.no_send_change_output_vouts.map(|vouts| {
                vouts
                    .into_iter()
                    .map(|v| Outpoint {
                        txid: bsv_rs::Txid::from_wire_bytes([0u8; 32]), // No txid yet for unsigned transaction
                        vout: v,
                    })
                    .collect()
            }),
            send_with_results: None,
            signable_transaction: Some(SignableTransaction {
                tx: atomic_beef,
                reference: reference_bytes,
            }),
            input_type: None,
            inputs: None,
            reference_number: None,
            beef: None, // Not available until signed
        })
    }
}

// The BRC-98/99 protocol check a key call asks: the request's `privileged`,
// counterparty and `privileged_reason`, as the reference's
// `ensureProtocolPermission` takes them (#581); `seek` passes the request's
// `seek_permission` where the reference does (`getPublicKey` alone, #720).
macro_rules! key_permission {
    ($wallet:expr, $originator:expr, $args:expr, $protocol:expr, $usage:ident) => {
        key_permission!($wallet, $originator, $args, $protocol, $usage, true)
    };
    ($wallet:expr, $originator:expr, $args:expr, $protocol:expr, $usage:ident, seek) => {
        key_permission!(
            $wallet,
            $originator,
            $args,
            $protocol,
            $usage,
            $args.seek_permission != Some(false)
        )
    };
    ($wallet:expr, $originator:expr, $args:expr, $protocol:expr, $usage:ident, $seek:expr) => {
        $wallet.check_protocol_permission(
            $originator,
            $args.privileged == Some(true),
            $protocol,
            $args.counterparty.as_ref(),
            $args.privileged_reason.as_deref(),
            crate::managers::PermissionUsageType::$usage,
            $seek,
        )
    };
}

// A key call's permission (#726): under a `p <scheme>` protocol the
// registered module owns the call and its answer returns from the calling
// function, the underlying call the key route's `$method` on the module's
// arguments; any other name takes `key_permission!`. The key-linkage
// reveals never delegate, as the reference's never do.
macro_rules! key_check {
    ($wallet:expr, $originator:expr, $args:ident, $protocol:expr, $usage:ident, $method:ident $(, $seek:ident)?) => {
        let underlying = |module_args| -> crate::managers::ModuleFuture<'_, _> {
            Box::pin(async move { $wallet.key_route($originator).$method(module_args).await })
        };
        if let Some(answer) = $wallet.module_answer($originator, $protocol, &$args, underlying).await {
            return answer;
        }
        key_permission!($wallet, $originator, $args, $protocol, $usage $(, $seek)?).await?;
    };
}

// A basket call's module (#757): under a `p <scheme>` basket the registered
// module owns the call and its answer returns from the calling function, the
// underlying call `$unchecked` on the module's arguments; any other name
// falls through to the basket check.
macro_rules! basket_delegation {
    ($wallet:expr, $originator:expr, $args:ident, $unchecked:ident) => {
        let underlying = |module_args| -> crate::managers::ModuleFuture<'_, _> {
            Box::pin(async move { $wallet.$unchecked(module_args).await })
        };
        if let Some(answer) = $wallet
            .module_name_answer($originator, &$args.basket, &$args, underlying)
            .await
        {
            return answer;
        }
    };
}

// `key_check!`, then the key route's `$method` on the caller's arguments.
macro_rules! key_call {
    ($wallet:expr, $originator:expr, $args:ident, $usage:ident, $method:ident) => {{
        key_check!(
            $wallet,
            $originator,
            $args,
            &$args.protocol_id,
            $usage,
            $method
        );
        $wallet.key_route($originator).$method($args).await
    }};
}

// A key-linkage reveal's BRC-98/99 check: the level-2 protocol `name` the
// reveal builds, the verifier as counterparty, the request's `privileged`
// and `privileged_reason`, `LinkageRevelation` (#589). Beside
// `key_permission!`, whose counterparty is the request's `counterparty`.
macro_rules! linkage_permission {
    ($wallet:expr, $originator:expr, $args:expr, $name:expr, $verifier:expr) => {
        $wallet.check_protocol_permission(
            $originator,
            $args.privileged == Some(true),
            &Protocol::new(SecurityLevel::Counterparty, $name),
            Some(&Counterparty::Other($verifier.clone())),
            $args.privileged_reason.as_deref(),
            crate::managers::PermissionUsageType::LinkageRevelation,
            true,
        )
    };
}

#[async_trait]
impl<S, V> WalletInterface for Wallet<S, V>
where
    S: WalletStorageProvider + Send + Sync + 'static,
    V: WalletServices + Send + Sync + 'static,
{
    // =========================================================================
    // Key Operations (the everyday ProtoWallet, or the privileged key
    // manager for `privileged: true`: key_route.rs)
    // =========================================================================

    async fn get_public_key(
        &self,
        args: GetPublicKeyArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<GetPublicKeyResult> {
        validate_originator(originator)?;
        // BRC-98/99: Check protocol permission for public key revelation
        if let Some(ref protocol_id) = args.protocol_id {
            key_check!(
                self,
                originator,
                args,
                protocol_id,
                PublicKey,
                get_public_key,
                seek
            );
        }
        // The identity key asks the level-1 protocol `identity key
        // retrieval` for `self`, as the reference does (ts-stack@edf6e03
        // `WalletPermissionsManager.ts:5174-5185`, #719).
        if args.identity_key {
            let protocol = Protocol::new(SecurityLevel::App, "identity key retrieval");
            self.check_protocol_permission(
                originator,
                args.privileged == Some(true),
                &protocol,
                Some(&Counterparty::Self_),
                args.privileged_reason.as_deref(),
                crate::managers::PermissionUsageType::IdentityKey,
                args.seek_permission != Some(false),
            )
            .await?;
        }
        self.key_route(originator).get_public_key(args).await
    }

    async fn encrypt(
        &self,
        args: EncryptArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<EncryptResult> {
        validate_originator(originator)?;
        // BRC-98/99: Check protocol permission for encryption
        key_call!(self, originator, args, Encrypting, encrypt)
    }

    async fn decrypt(
        &self,
        args: DecryptArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<DecryptResult> {
        validate_originator(originator)?;
        // BRC-98/99: Check protocol permission for decryption
        key_call!(self, originator, args, Encrypting, decrypt)
    }

    async fn create_hmac(
        &self,
        args: CreateHmacArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<CreateHmacResult> {
        validate_originator(originator)?;
        // BRC-98/99: Check protocol permission for HMAC
        key_call!(self, originator, args, Hmac, create_hmac)
    }

    async fn verify_hmac(
        &self,
        args: VerifyHmacArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<VerifyHmacResult> {
        validate_originator(originator)?;
        // BRC-98/99: Check protocol permission for HMAC verification
        key_call!(self, originator, args, Hmac, verify_hmac)
    }

    async fn create_signature(
        &self,
        args: CreateSignatureArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<CreateSignatureResult> {
        validate_originator(originator)?;
        // BRC-98/99: Check protocol permission for signing
        key_call!(self, originator, args, Signing, create_signature)
    }

    async fn verify_signature(
        &self,
        args: VerifySignatureArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<VerifySignatureResult> {
        validate_originator(originator)?;
        // BRC-98/99: Check protocol permission for signature verification
        key_call!(self, originator, args, Signing, verify_signature)
    }

    async fn reveal_counterparty_key_linkage(
        &self,
        args: InterfaceRevealCounterpartyArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<RevealCounterpartyKeyLinkageResult> {
        validate_originator(originator)?;
        // BRC-98/99: the level-2 `counterparty key linkage revelation <hex>`
        // for the verifier, as the reference asks (ts-stack@edf6e03
        // `WalletPermissionsManager.ts:5190-5203`, #589).
        let name = format!(
            "counterparty key linkage revelation {}",
            args.counterparty.to_hex()
        );
        linkage_permission!(self, originator, args, name, args.verifier).await?;
        self.key_route(originator)
            .reveal_counterparty_key_linkage(args)
            .await
    }

    async fn reveal_specific_key_linkage(
        &self,
        args: InterfaceRevealSpecificArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<RevealSpecificKeyLinkageResult> {
        validate_originator(originator)?;
        // BRC-98/99: the level-2 `specific key linkage revelation <protocol>
        // <key id or all>` for the verifier, as the reference asks
        // (ts-stack@edf6e03 `WalletPermissionsManager.ts:5205-5221`, #589).
        let key_id = match args.protocol_id.security_level {
            SecurityLevel::Counterparty => args.key_id.as_str(),
            _ => "all",
        };
        let name = format!(
            "specific key linkage revelation {} {key_id}",
            args.protocol_id.protocol_name
        );
        linkage_permission!(self, originator, args, name, args.verifier).await?;
        self.key_route(originator)
            .reveal_specific_key_linkage(args)
            .await
    }

    // =========================================================================
    // Action Operations (coordinated with storage and services)
    // =========================================================================

    async fn create_action(
        &self,
        args: CreateActionArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<CreateActionResult> {
        self.create_action_at(args, originator, None, &[]).await
    }

    async fn sign_action(
        &self,
        args: SignActionArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<SignActionResult> {
        validate_originator(originator)?;

        // Serialize spending operations (signs and broadcasts pending transactions).
        let _spend_guard = self.spend_lock.lock().await;

        // Callers base64-encode SignableTransaction.reference's raw bytes.
        // The cache and storage use that original base64 text unchanged.
        let reference = args.reference;

        if reference.is_empty() {
            return Err(bsv_rs::Error::WalletRefusal {
                class: bsv_rs::WalletRefusalClass::InvalidParameter,
                message: "Missing reference argument for sign action".to_string(),
            });
        }

        // validateSignActionArgs (validationHelpers.ts:834-881) runs ahead of
        // the session lookup (signAction.ts:57): options at 862, sendWith's
        // validateSendWith at 823.
        if let Some(send_with) = args.options.as_ref().and_then(|o| o.send_with.as_ref()) {
            super::create_args::validate_sign_action_send_with(send_with)?;
        }

        // A missing session follows ts-stack@edf6e03 signAction.ts:57-60.
        let pending_tx = {
            let cache = self.pending_transactions.read().await;
            cache.get(&reference).cloned()
        };

        let PendingSignAction {
            transaction: pending_tx,
            storage_inputs,
            unlocking_script_lengths,
            mut left_out,
        } = pending_tx.ok_or_else(|| bsv_rs::Error::WalletRefusal {
            class: bsv_rs::WalletRefusalClass::NotImplemented,
            message: format!("No pending transaction found for reference: {}", reference),
        })?;

        // The local TTL expires the session; use signAction.ts:57-60's class.
        let cutoff = Utc::now() - chrono::Duration::seconds(PENDING_TRANSACTION_TTL_SECS);
        if pending_tx.created_at < cutoff {
            // Remove expired transaction from cache
            let mut cache = self.pending_transactions.write().await;
            cache.remove(&reference);
            return Err(bsv_rs::Error::WalletRefusal {
                class: bsv_rs::WalletRefusalClass::NotImplemented,
                message: "Pending transaction has expired".to_string(),
            });
        }

        // Determine options from sign_action args, falling back to cached values
        let is_no_send = args
            .options
            .as_ref()
            .and_then(|o| o.no_send)
            .unwrap_or(pending_tx.is_no_send);

        let is_delayed = args
            .options
            .as_ref()
            .and_then(|o| o.accept_delayed_broadcast)
            .unwrap_or(pending_tx.is_delayed);

        if let Some(all) = args.options.as_ref().and_then(|o| o.return_txid_only) {
            left_out.all = all;
        }

        let send_with = args
            .options
            .as_ref()
            .and_then(|o| o.send_with.clone())
            .map(|txids| txids.iter().map(bsv_rs::Txid::to_string).collect())
            .unwrap_or_else(|| pending_tx.send_with.clone());

        let is_send_with = !send_with.is_empty();

        // An action under noSend beside a non-empty sendWith is refused
        // before anything is signed or written: the pending transaction
        // stays cached and the action unsigned, its inputs reserved.
        super::create_args::refuse_no_send_beside_send_with(is_no_send, send_with.len())?;

        // Merge any client-provided unlocking scripts AND sequence numbers from
        // args.spends. BRC-100 lets a signAction spend carry `sequenceNumber`;
        // covenant spends (PUSHTX) grind nSequence so the preimage they signed
        // is the one the network sees. Ignoring it here produced transactions
        // whose covenant CHECKSIG failed ("Signature must be zero for failed
        // CHECK(MULTI)SIG": the signed preimage carried the ground sequence,
        // the broadcast bytes carried 0xffffffff). The sequence is patched into
        // the raw bytes BEFORE signing so the wallet's own SIGHASH_ALL inputs
        // commit to it too.
        let mut inputs = pending_tx.inputs.clone();
        let mut raw_tx = pending_tx.raw_tx.clone();
        for (vin, spend) in &args.spends {
            // ts-stack@edf6e03 completeSignedTransaction.ts:19-24 accepts
            // only caller inputs with a deferred script. create_action requires
            // unlockingScriptLength when a caller input has no script.
            let (input, expected_length) = inputs
                .iter_mut()
                .find(|i| i.vin == *vin)
                .filter(|input| {
                    !storage_inputs.contains(vin) && input.unlocking_script.is_none()
                })
                .zip(
                    unlocking_script_lengths
                        .get(*vin as usize)
                        .copied()
                        .flatten(),
                )
                .ok_or_else(|| {
                    Error::ValidationError(
                        "The args parameter must be spend does not correspond to prior input with valid unlockingScriptLength."
                            .to_string(),
                    )
                })?;
            // ts-stack@edf6e03 completeSignedTransaction.ts:25-30 compares
            // bytes but reports the supplied script's hex-character count.
            if spend.unlocking_script.len() > expected_length as usize {
                return Err(Error::ValidationError(format!(
                    "The args parameter must be spend unlockingScript length {} exceeds expected length {}",
                    spend.unlocking_script.len() * 2,
                    expected_length,
                ))
                .into());
            }
            input.unlocking_script = Some(spend.unlocking_script.clone());
            if let Some(sequence) = spend.sequence_number {
                raw_tx = crate::wallet::signer::set_input_sequence(&raw_tx, *vin, sequence)
                    .map_err(|e| {
                        internal_fault(format!(
                            "signAction spend {vin}: cannot set sequence {sequence:#x}: {e}"
                        ))
                    })?;
            }
        }

        // Refuse a missing caller script before signing or changing the stored
        // action, so the caller can complete the same pending transaction.
        validate_named_input_unlocking_scripts(&inputs, &storage_inputs)?;

        // Sign the transaction using the wallet signer
        let signed_tx = match self
            .signer
            .sign_transaction(&raw_tx, &inputs, &self.proto_wallet)
        {
            Ok(tx) => tx,
            Err(e) => {
                // Signing failed - abort the transaction to release locked UTXOs
                tracing::error!(reference = %reference, error = %e, "Signing failed, aborting transaction to release UTXOs");
                let auth = self.auth();
                let released = self
                    .release_after_failure(&auth, &reference, "signing")
                    .await;
                return Err(internal_fault(format!("Signing failed: {e}. {released}")));
            }
        };

        // Compute txid from signed transaction
        let txid = compute_txid(&signed_tx);

        // The post this call makes is in flight from before the store's
        // write (#945): the action, what it spends and the named ones.
        let in_flight = match !is_no_send && !is_delayed {
            true => {
                let guard = self.storage.post_in_flight(&send_with).await;
                guard.cover(std::slice::from_ref(&txid));
                let spent = inputs.iter().map(|i| i.source_txid.clone());
                guard.cover(&spent.collect::<Vec<_>>());
                guard
            }
            false => crate::storage::PostInFlight::inert(),
        };

        // Process the signed transaction
        let auth = self.auth();
        let process_args = StorageProcessActionArgs {
            is_new_tx: true,
            is_send_with,
            is_no_send,
            is_delayed,
            txid: Some(txid.clone()),
            raw_tx: Some(signed_tx.clone()),
            reference: Some(reference.clone()),
            send_with,
        };

        let processed = self.storage.process_action(&auth, process_args);
        let processed = in_flight.present(processed).await;
        if processed.is_err() {
            // This call posts nothing: the action is as the store holds it.
            in_flight.release();
        }
        let mut process_result = match processed {
            Ok(result) => result,
            // Only a refusal of the signed transaction itself ends the action
            // (#980). After any other error (a spend refused or not judged,
            // #450; a busy store; a fault; a lost answer, the store having
            // taken the action or not) the action is as the store holds it
            // and its pending transaction stays cached: one left `unsigned`
            // is signed again, or ended by the abandoned-action task.
            Err(e) if !matches!(e, Error::TransactionRefused(_)) => {
                tracing::warn!(reference = %reference, error = %e, "Process action not answered with a refusal of the transaction; the action is left as the store holds it");
                return Err(e.into());
            }
            Err(e) => {
                // The transaction is refused - abort the transaction to release locked UTXOs
                tracing::error!(reference = %reference, error = %e, "Process action failed, aborting transaction to release UTXOs");
                let released = self
                    .release_after_failure(&auth, &reference, "process")
                    .await;
                return Err(internal_fault(format!(
                    "Process action failed: {e}. {released}"
                )));
            }
        };

        // The BEEF of its inputs, as it leaves now: none does where the caller
        // asked for no bytes and nothing is posted.
        let posts = !is_no_send && !is_delayed;
        let input_beef = match pending_tx.input_beef.as_deref() {
            Some(bytes) if !bytes.is_empty() => {
                let read = bsv_rs::transaction::Beef::from_binary(bytes);
                Some(match read {
                    Ok(beef) if posts || !left_out.all => {
                        Ok(self.as_the_store_has_it(&txid, bytes, beef).await)
                    }
                    read => read,
                })
            }
            _ => None,
        };

        // If not no_send and not delayed, broadcast the transaction
        // BUG-002/BUG-003 FIX: Update status AFTER broadcast attempt, not before
        if posts {
            let broadcast_beef = if let Some(ref read) = input_beef {
                // Create a new BEEF that includes both the signed tx and its ancestors
                match read.clone() {
                    Ok(mut broadcast_beef) => 'post: {
                        if let Err(e) = broadcast_beef.merge_raw_tx(signed_tx.clone(), None) {
                            break 'post Err(format!(
                                "Failed to merge the signed transaction into the broadcast BEEF: {e}"
                            ));
                        }

                        in_flight.cover(&super::send_set::carried_whole(&broadcast_beef));
                        // Structural validation (diagnostic only — does not block broadcast)
                        if let Err(validation_err) =
                            crate::storage::broadcast::validate_beef_for_broadcast(
                                &broadcast_beef,
                                &txid,
                            )
                        {
                            tracing::warn!(
                                txid = %txid,
                                error = %validation_err,
                                "BEEF structural validation warning (sign_action, broadcast will proceed)"
                            );
                        }

                        let beef_bytes = match broadcast_beef.to_binary() {
                            Ok(bytes) => bytes,
                            Err(e) => {
                                break 'post Err(format!("Failed to write the broadcast BEEF: {e}"))
                            }
                        };
                        Ok(beef_bytes)
                    }
                    Err(e) => {
                        tracing::error!(txid = %txid, error = %e, "Failed to parse input BEEF (sign_action)");
                        Err(format!("Failed to parse input BEEF: {}", e))
                    }
                }
            } else {
                tracing::warn!(txid = %txid, "No input_beef available for broadcast (sign_action)");
                Err("No input_beef available for broadcast".to_string())
            };
            let beef_bytes = match broadcast_beef {
                Ok(bytes) => bytes,
                Err(fault) => {
                    // The wallet's own fault, before any post: nothing reached
                    // a broadcaster, so the action is aborted (its inputs
                    // released) and the caller gets the error.
                    in_flight.release();
                    if let Err(abort_err) = self
                        .storage
                        .abort_action(
                            &auth,
                            bsv_rs::wallet::AbortActionArgs {
                                reference: reference.clone(),
                            },
                        )
                        .await
                    {
                        tracing::error!(txid = %txid, error = %abort_err, "Failed to abort transaction after a broadcast it could not build (sign_action)");
                    }
                    return Err(internal_fault(format!(
                        "{} for txid {}. Transaction aborted and inputs released.",
                        fault, txid
                    )));
                }
            };

            // One post, as the create door's: the action and every named
            // transaction the process step queued with it in this call, each
            // txid's word recorded with the post note (#330). After the post a
            // store fault is never the call's error, and a broadcaster's word
            // is never an error to the caller (bsv-stack-lean #66).
            super::send_set::post_action_with_named(
                &*self.storage,
                &*self.services,
                &txid,
                &beef_bytes,
                &mut process_result.send_with_results,
                &in_flight,
            )
            .await;
        }

        // Remove from pending transactions cache on success
        {
            let mut cache = self.pending_transactions.write().await;
            cache.remove(&reference);
        }

        // Convert txid string to [u8; 32]
        let txid_bytes =
            hex::decode(&txid).map_err(|e| internal_fault(format!("Invalid txid: {}", e)))?;
        let mut txid_array = [0u8; 32];
        txid_array.copy_from_slice(&txid_bytes);
        let txid_array = bsv_rs::Txid::from_display_bytes(txid_array);

        // BRC-100: `SignActionResult.tx` is ATOMIC BEEF, not the bare signed
        // transaction. Every consumer treats it that way — the TS toolbox
        // returns AtomicBEEF here, and callers hand `signed.tx` to
        // `Transaction.fromAtomicBEEF` or straight to an overlay `/submit`,
        // both of which need the ancestry. Returning the raw tx made every
        // deferred-signing caller fail AFTER broadcast, the worst possible
        // moment: the spend is on the network but the caller cannot parse or
        // submit what it got back. Build the AtomicBEEF exactly like
        // create_action's inline branch: the cached input_beef plus the signed
        // subject merged in.
        let atomic_tx = {
            let read = input_beef.unwrap_or_else(|| Ok(bsv_rs::transaction::Beef::new()));
            let read = read
                .map_err(Error::from)
                .and_then(|beef| left_out.of_read(beef));
            let mut beef = read.map_err(|e| {
                internal_fault(format!(
                    "sign_action: failed to parse cached input_beef: {e}"
                ))
            })?;
            beef.merge_raw_tx(signed_tx.clone(), None).map_err(|e| {
                internal_fault(format!(
                    "sign_action: failed to merge the signed transaction into input_beef: {e}"
                ))
            })?;
            bsv_rs::Txid::from_hex(&txid)
                .and_then(|t| beef.to_binary_atomic(t))
                .map_err(|e| {
                    internal_fault(format!(
                        "sign_action: failed to encode AtomicBEEF for result.tx: {}",
                        e
                    ))
                })?
        };

        Ok(SignActionResult {
            txid: Some(txid_array),
            tx: Some(atomic_tx),
            send_with_results: process_result.send_with_results.map(|results| {
                results
                    .iter()
                    .map(super::internalize_answer::send_result)
                    .collect()
            }),
        })
    }

    async fn abort_action(
        &self,
        args: AbortActionArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<AbortActionResult> {
        validate_originator(originator)?;

        // Serialize spending operations (restores locked UTXOs).
        let _spend_guard = self.spend_lock.lock().await;

        let auth = self.auth();

        let result = self.storage.abort_action(&auth, args).await?;

        Ok(result)
    }

    async fn list_actions(
        &self,
        args: ListActionsArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<ListActionsResult> {
        validate_originator(originator)?;
        // The modules the `p <scheme>` labels name, chained around the
        // listing (#757, `WalletPermissionsManager.ts:4920-4961`). The
        // reference's built-in `nosend` module parses the BRC-177 labels and
        // checks label access here (`:796-821`); the port does not run it
        // (it checks no labels on `list_actions`, #786) and refuses the
        // reserved name as the other chained calls do.
        let chain = self.module_chain([], args.labels.iter().map(String::as_str))?;
        let module_originator = originator.unwrap_or_default();
        let args = crate::managers::chain_request(&chain, args, module_originator).await?;
        // validateListActionsArgs, validationHelpers.ts:1708 (#226).
        validate_list_limit(args.limit)?;

        let auth = self.auth();

        let result = self.storage.list_actions(&auth, args).await?;

        crate::managers::chain_response::<ListActionsArgs>(&chain, result, module_originator).await
    }

    async fn internalize_action(
        &self,
        args: InternalizeActionArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<InternalizeActionResult> {
        validate_originator(originator)?;
        // The modules the insertions' `p <scheme>` baskets and the
        // `p <scheme>` labels name (#757, `WalletPermissionsManager.ts:
        // 5059-5078`), ahead of the door as the reference's chain runs ahead
        // of the underlying call's validation (`Wallet.ts:1245-1252`), so a
        // `p nosend` label meets the chained calls' one text. Their
        // arguments validate again, as the reference's underlying call does.
        let chain = self.module_chain(
            insertion_baskets(&args),
            args.labels.iter().flatten().map(String::as_str),
        )?;
        self.check_internalize_baskets_and_labels(&args, originator)
            .await?;
        // Validate arguments before the BRC-29 script comparison and storage;
        // each wallet payment's sender is the validated key (#453).
        let senders = super::internalize_args::validate_internalize_action_args(&args)?;
        let module_originator = originator.unwrap_or_default();
        let (args, senders) = if chain.is_empty() {
            (args, senders)
        } else {
            let args = crate::managers::chain_request(&chain, args, module_originator).await?;
            let senders = super::internalize_args::validate_internalize_action_args(&args)?;
            (args, senders)
        };

        // No `spend_lock`: the door picks no coin, the store takes its writes
        // one at a time, and the post it waits for is nobody else's to wait
        // for.

        // Validate derivation metadata matches locking scripts (death spiral prevention).
        // If the derived key doesn't match the script, this UTXO can never be signed.
        //
        // The check needs the subject's outputs and nothing of its ancestry,
        // so the subject is read without linking (`from_beef_subject`: the
        // parse, then the subject's own entry, the entry the storage door
        // reads). A linking read can refuse a BEEF the storage door accepts
        // (an ancestry past bsv-rs's link budget), and the check must run
        // for it all the same. A BEEF whose subject cannot be read is
        // refused here, before anything is stored.
        if args.outputs.iter().any(|o| o.payment_remittance.is_some()) {
            let tx = bsv_rs::transaction::Transaction::from_beef_subject(&args.tx, None).map_err(
                |e| bsv_rs::Error::WalletRefusal {
                    class: bsv_rs::WalletRefusalClass::InvalidParameter,
                    message: format!(
                        "Cannot read the BEEF's subject transaction to check payment outputs: {e}"
                    ),
                },
            )?;
            for (output, sender) in args.outputs.iter().zip(senders) {
                if let Some(payment) = &output.payment_remittance {
                    // The validator pairs a sender with every payment
                    // remittance (`internalize_args.rs:94-101`); without
                    // one the check cannot run, so the door stops.
                    let Some(sender) = sender else {
                        return Err(internal_fault(format!(
                            "internalize output {} carries a payment remittance with no validated sender",
                            output.output_index
                        )));
                    };
                    let vout = output.output_index as usize;
                    if vout >= tx.outputs().len() {
                        return Err(bsv_rs::Error::WalletRefusal {
                            class: bsv_rs::WalletRefusalClass::InvalidParameter,
                            message: format!(
                                "output_index {} exceeds transaction output count {}",
                                vout,
                                tx.outputs().len()
                            ),
                        });
                    }
                    let script = tx.outputs()[vout].locking_script.as_script().to_binary();
                    // The counterparty is the validated sender, trimmed as
                    // the reference's vargs carry it (internalizeAction.ts:86).
                    let counterparty = Counterparty::Other(sender);
                    let protocol = Protocol::new(SecurityLevel::Counterparty, "3241645161d8");
                    let key_id = format!(
                        "{} {}",
                        payment.derivation_prefix, payment.derivation_suffix
                    );
                    let derived = self
                        .proto_wallet
                        .key_deriver()
                        .derive_public_key(&protocol, &key_id, &counterparty, true)
                        .map_err(|e| {
                            internal_fault(format!("BRC-29 key derivation failed: {}", e))
                        })?;
                    // The output must be locked by the P2PKH of the derived
                    // key, byte for byte, whatever its script's shape (the
                    // reference's `setupWalletPaymentForOutput`).
                    let derived_hash = derived.hash160();
                    let expected = [&[0x76, 0xa9, 0x14][..], &derived_hash, &[0x88, 0xac]].concat();
                    if script != expected {
                        // A 25-byte P2PKH (OP_DUP OP_HASH160 <20> OP_EQUALVERIFY
                        // OP_CHECKSIG) paying another key names both hashes.
                        let is_p2pkh = script.len() == 25
                            && script[..3] == [0x76, 0xa9, 0x14]
                            && script[23..] == [0x88, 0xac];
                        let message = if is_p2pkh {
                            format!(
                                "Derivation mismatch for output {}: derived {} != script {}",
                                vout,
                                hex::encode(derived_hash),
                                hex::encode(&script[3..23])
                            )
                        } else {
                            "The paymentRemittance parameter must be locked by script \
                             conforming to BRC-29"
                                .to_string()
                        };
                        return Err(bsv_rs::Error::WalletRefusal {
                            class: bsv_rs::WalletRefusalClass::InvalidParameter,
                            message,
                        });
                    }
                }
            }
        }

        // The received BEEF is checked once, in this process: at the
        // storage's own door where it says so (a local store, or a manager
        // whose active store is one), else here with the services' chain
        // tracker, before storage is called (the reference's wallet
        // `validateAtomicBeef`). One function, one set of answers.
        if !self.storage.checks_received_beef_in_process().await {
            crate::storage::beef_verification::check_received_beef(
                &args.tx,
                None,
                Some(&*self.services),
                self.chain.as_str(),
                None,
            )
            .await?;
        }

        let auth = self.auth();

        let result = self.storage.internalize_action(&auth, args).await?;

        self.refuse_unless_taken(&result).await?;
        if !result.is_merge {
            tracing::debug!(
                txid = %result.txid,
                "Internalized tx saved and shared with the network"
            );
        }

        let result = InternalizeActionResult {
            accepted: result.base.accepted,
        };
        crate::managers::chain_response::<InternalizeActionArgs>(&chain, result, module_originator)
            .await
    }

    // =========================================================================
    // Output Operations (delegated to storage)
    // =========================================================================

    async fn list_outputs(
        &self,
        args: ListOutputsArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<ListOutputsResult> {
        validate_originator(originator)?;

        // A `p <scheme>` basket: the module owns the call, the basket check
        // skipped, the listing on its arguments (#757,
        // `WalletPermissionsManager.ts:5086-5099`).
        basket_delegation!(self, originator, args, list_outputs_unchecked);

        // BRC-98/99: Check basket access permission for listing
        self.check_basket_permission(
            originator,
            &args.basket,
            crate::managers::BasketUsageType::Listing,
        )
        .await?;
        self.list_outputs_unchecked(args).await
    }

    async fn relinquish_output(
        &self,
        args: RelinquishOutputArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<RelinquishOutputResult> {
        validate_originator(originator)?;

        // Serialize spending operations (modifies UTXO state).
        let _spend_guard = self.spend_lock.lock().await;

        // A `p <scheme>` basket: the module owns the call, the basket check
        // skipped (#757, `WalletPermissionsManager.ts:5120-5131`).
        basket_delegation!(self, originator, args, relinquish_output_unchecked);

        // BRC-98/99: Check basket access permission for removal
        self.check_basket_permission(
            originator,
            &args.basket,
            crate::managers::BasketUsageType::Removal,
        )
        .await?;
        self.relinquish_output_unchecked(args).await
    }

    // =========================================================================
    // Certificate Operations (delegated to storage)
    // =========================================================================

    async fn acquire_certificate(
        &self,
        args: AcquireCertificateArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<WalletCertificate> {
        validate_originator(originator)?;

        // Route based on acquisition protocol:
        // - Direct: validate, verify and prove the keyring before storing
        // - Issuance: use BRC-104 HTTP communication with certifier service

        match args.acquisition_protocol {
            bsv_rs::wallet::AcquisitionProtocol::Direct => {
                // Direct certificate storage
                tracing::debug!("Acquiring certificate via direct protocol");
                let auth = self.auth();

                // validateAcquireDirectCertificateArgs (validationHelpers.ts
                // 1401-1450) before any write (#311): the stored row carries
                // its normalized values, the outpoint's txid lowercased so a
                // normalized prove argument finds it (#291).
                let direct_acquire::ValidDirectAcquire {
                    mut certificate,
                    verifier,
                    keyring,
                } = direct_acquire::validate_acquire_direct_args(&args)?;

                // The subject is the identity key the caller named, the
                // privileged key manager's for `privileged: true`, else the
                // reference's refusal (Wallet.ts:698-704, #142).
                let keys = self.key_route(originator);
                certificate.subject = keys
                    .get_public_key(GetPublicKeyArgs {
                        identity_key: true,
                        privileged: args.privileged,
                        privileged_reason: args.privileged_reason.clone(),
                        ..Default::default()
                    })
                    .await?
                    .public_key;
                direct_acquire::verify_acquire_direct(&keys, &certificate, &keyring, &args).await?;

                let now = chrono::Utc::now();

                // Convert to TableCertificate for storage
                let table_cert = TableCertificate {
                    certificate_id: 0, // Will be assigned by storage
                    user_id: self.user_id,
                    cert_type: certificate.certificate_type.clone(),
                    serial_number: certificate.serial_number.clone(),
                    certifier: certificate.certifier.clone(),
                    subject: certificate.subject.clone(),
                    verifier: Some(verifier),
                    revocation_outpoint: certificate.revocation_outpoint.clone(),
                    signature: certificate.signature.clone(),
                    created_at: now,
                    updated_at: now,
                };

                // The certificate and its fields (with their master keys
                // from the keyring) in one write: a busy store writes none
                // of them, so a busy answer is honest and the call may be
                // repeated (bsv-wallet-cli #44 review 4 G1).
                let fields = certificate
                    .fields
                    .iter()
                    .map(|(field_name, field_value)| TableCertificateField {
                        certificate_field_id: 0, // Will be assigned by storage
                        certificate_id: 0,       // The certificate's, in storage
                        user_id: self.user_id,
                        field_name: field_name.clone(),
                        field_value: field_value.clone(),
                        master_key: keyring.get(field_name).cloned().unwrap_or_default(),
                        created_at: now,
                        updated_at: now,
                    })
                    .collect();
                self.storage
                    .insert_certificate_with_fields(&auth, table_cert, fields)
                    .await?;

                Ok(certificate)
            }
            bsv_rs::wallet::AcquisitionProtocol::Issuance => {
                // Use the certificate issuance module (BRC-104 protocol)
                tracing::debug!("Acquiring certificate via issuance protocol");
                let auth = self.auth();

                super::certificate_issuance::acquire_certificate_issuance(
                    self,
                    self.proto_wallet.clone(),
                    self.storage.as_ref(),
                    &auth,
                    args,
                    &self.identity_key,
                    originator,
                )
                .await
                .map_err(Into::into)
            }
            // A protocol a later bsv-rs names is refused, never acquired
            // (MIGRATION-0.9 row 9).
            _ => Err(crate::Error::ValidationError(
                "The acquisitionProtocol parameter must be \"direct\" or \"issuance\"".to_string(),
            )
            .into()),
        }
    }

    async fn list_certificates(
        &self,
        args: ListCertificatesArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<ListCertificatesResult> {
        validate_originator(originator)?;
        // validateListCertificatesArgs, validationHelpers.ts:1199 (#226).
        validate_list_limit(args.limit)?;

        let auth = self.auth();

        let result = self.storage.list_certificates(&auth, args).await?;

        Ok(result)
    }

    async fn prove_certificate(
        &self,
        args: ProveCertificateArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<ProveCertificateResult> {
        validate_originator(originator)?;

        // BRC-98/99: Check certificate disclosure permission
        self.check_certificate_permission(
            originator,
            args.privileged.unwrap_or(false),
            &args.verifier,
            &args.certificate.certificate_type,
            &args.fields_to_reveal,
            crate::managers::CertificateUsageType::Disclosure,
        )
        .await?;

        // Argument checks in ts-stack@edf6e03 validationHelpers.ts order:
        // validatePrivilege(args, false) at 1477 (its body at 207-222), then
        // certificate.fields at 1478-1480, ahead of 1483-1518; validateArray's
        // 100000-item bound (105-114) at 1506 ahead of the names; the
        // privilegedReason check at 1511 repeats 1477 on the same value and
        // never fires. The helper retains its own name, map and serial checks
        // on the stored row (MasterCertificate.ts:348-365). SQLite matches the normalized certifier byte for
        // byte; the remote storage server decides its own collation.
        validate_privilege_arg(args.privileged, args.privileged_reason.as_deref())?;
        validate_certificate_fields_arg(&crate::seeded::plain(&args.certificate.fields))?;
        let certificate_type = validate_certificate_base64_arg(
            &args.certificate.certificate_type,
            "certificate.type",
        )?;
        let serial_number = validate_certificate_base64_arg(
            &args.certificate.serial_number,
            "certificate.serialNumber",
        )?;
        let (normalized_certifier, certifier) =
            validate_public_key_arg(&args.certificate.certifier, "certificate.certifier")?;
        let (subject, _) =
            validate_public_key_arg(&args.certificate.subject, "certificate.subject")?;
        let revocation_outpoint = validate_outpoint_arg(
            &args.certificate.revocation_outpoint,
            "certificate.revocationOutpoint",
        )?;
        let signature = validate_certificate_signature_arg(
            &args.certificate.signature,
            "certificate.signature",
        )?;
        if args.fields_to_reveal.len() > MAXIMUM_WALLET_COLLECTION_ITEMS {
            return Err(invalid_certificate_argument(
                "fieldsToReveal",
                &format!("an array of at most {MAXIMUM_WALLET_COLLECTION_ITEMS} items"),
            ));
        }
        for name in &args.fields_to_reveal {
            let rule = if name.is_empty() {
                "at least 1 length."
            } else if name.len() > 50 {
                "no more than 50 length."
            } else {
                continue;
            };
            return Err(invalid_certificate_argument(
                &format!("fieldsToReveal {name}"),
                rule,
            ));
        }
        let (_, verifier) = validate_public_key_arg(&args.verifier, "verifier")?;
        if args.fields_to_reveal.len() > MAXIMUM_CERTIFICATE_REVEAL_FIELDS {
            return Err(invalid_certificate_argument(
                "fieldsToReveal",
                &format!("at most {MAXIMUM_CERTIFICATE_REVEAL_FIELDS} fields"),
            ));
        }
        let mut seen = HashSet::new();
        if !args.fields_to_reveal.iter().all(|name| seen.insert(name)) {
            return Err(invalid_certificate_argument(
                "fieldsToReveal",
                "unique field names",
            ));
        }

        let auth = self.auth();

        // Build list_certificates args to find the certificate matching the provided certificate
        // We query by all identifying fields to ensure a unique match
        let list_args = ListCertificatesArgs {
            certifiers: vec![normalized_certifier],
            types: vec![certificate_type],
            limit: Some(2), // Request 2 to detect multiple matches
            offset: Some(0),
            privileged: args.privileged,
            privileged_reason: args.privileged_reason.clone(),
        };

        let list_result = self.storage.list_certificates(&auth, list_args).await?;

        // Filter by serial number, subject, revocation outpoint, and signature
        let matching_certs: Vec<_> = list_result
            .certificates
            .into_iter()
            .filter(|cert| {
                cert.certificate.serial_number == serial_number
                    && cert.certificate.subject == subject
                    && cert.certificate.revocation_outpoint == revocation_outpoint
                    && cert.certificate.signature == signature
            })
            .collect();

        // Ensure exactly one certificate matches
        if matching_certs.is_empty() {
            return Err(bsv_rs::Error::WalletRefusal {
                class: bsv_rs::WalletRefusalClass::InvalidParameter,
                message: "Certificate not found with the provided arguments".to_string(),
            });
        }
        if matching_certs.len() > 1 {
            return Err(bsv_rs::Error::WalletRefusal {
                class: bsv_rs::WalletRefusalClass::InvalidParameter,
                message:
                    "Multiple certificates match the provided arguments, expected unique match"
                        .to_string(),
            });
        }

        let storage_cert = &matching_certs[0];

        // Get the master keyring from storage
        let master_keyring = storage_cert.keyring.as_ref().ok_or_else(|| {
            internal_fault("Certificate does not have a master keyring stored".to_string())
        })?;

        // Create keyring for verifier
        // This follows the TypeScript/Go implementation:
        // 1. For each field to reveal, decrypt the master key
        // 2. Re-encrypt the symmetric key for the verifier
        // The keyring is derived under the key the caller named
        // (MasterCertificate.ts:383-401 with `privileged`, #142): the
        // privileged key manager's, never the everyday key. With no manager
        // the route's refusal meets the helper's decrypt catch, as the
        // reference's does (`Failed to decrypt certificate field!`,
        // MasterCertificate.ts:564-623); no field to reveal touches no key.
        let keys = self.key_route(originator);
        let keyring_for_verifier = create_keyring_for_verifier(
            &keys,
            &certifier,
            &verifier,
            &crate::seeded::plain(&storage_cert.certificate.fields),
            &args.fields_to_reveal,
            &crate::seeded::plain(master_keyring),
            &storage_cert.certificate.serial_number,
            args.privileged,
            args.privileged_reason.as_deref(),
        )
        .await?;

        Ok(ProveCertificateResult {
            keyring_for_verifier: crate::seeded::seeded(&keyring_for_verifier),
            certificate: None,
            verifier: None,
        })
    }

    async fn relinquish_certificate(
        &self,
        args: RelinquishCertificateArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<RelinquishCertificateResult> {
        validate_originator(originator)?;

        let auth = self.auth();

        let _result = self.storage.relinquish_certificate(&auth, args).await?;

        Ok(RelinquishCertificateResult { relinquished: true })
    }

    // =========================================================================
    // Discovery Operations
    // =========================================================================

    async fn discover_by_identity_key(
        &self,
        args: DiscoverByIdentityKeyArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<DiscoverCertificatesResult> {
        validate_originator(originator)?;
        let resolver = self.discovery_resolver();
        Ok(self
            .discover_identity_with_resolver(args, &resolver)
            .await?)
    }

    async fn discover_by_attributes(
        &self,
        args: DiscoverByAttributesArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<DiscoverCertificatesResult> {
        validate_originator(originator)?;
        let resolver = self.discovery_resolver();
        Ok(self
            .discover_attributes_with_resolver(args, &resolver)
            .await?)
    }

    // =========================================================================
    // Chain/Status Operations
    // =========================================================================

    async fn is_authenticated(
        &self,
        originator: Option<&str>,
    ) -> bsv_rs::Result<AuthenticatedResult> {
        validate_originator(originator)?;

        // Wallet is always authenticated (it has a key)
        Ok(AuthenticatedResult {
            authenticated: true,
        })
    }

    async fn wait_for_authentication(
        &self,
        originator: Option<&str>,
    ) -> bsv_rs::Result<AuthenticatedResult> {
        // Wallet is always authenticated: the same answer, the same check
        self.is_authenticated(originator).await
    }

    async fn get_height(&self, originator: Option<&str>) -> bsv_rs::Result<GetHeightResult> {
        validate_originator(originator)?;

        let height = self.services.get_height().await?;

        Ok(GetHeightResult { height })
    }

    async fn get_header_for_height(
        &self,
        args: GetHeaderArgs,
        originator: Option<&str>,
    ) -> bsv_rs::Result<GetHeaderResult> {
        validate_originator(originator)?;

        let header_bytes = self.services.get_header_for_height(args.height).await?;

        // GetHeaderResult expects header as hex string
        Ok(GetHeaderResult {
            header: hex::encode(&header_bytes),
        })
    }

    async fn get_network(&self, originator: Option<&str>) -> bsv_rs::Result<GetNetworkResult> {
        validate_originator(originator)?;

        let network = match self.chain {
            Chain::Main => Network::Mainnet,
            Chain::Test | Chain::Regtest => Network::Testnet,
        };

        Ok(GetNetworkResult { network })
    }

    async fn get_version(&self, originator: Option<&str>) -> bsv_rs::Result<GetVersionResult> {
        validate_originator(originator)?;

        Ok(GetVersionResult {
            version: WALLET_VERSION.to_string(),
        })
    }
}

// =============================================================================
// Helper Functions
// =============================================================================

#[path = "discovery_trust.rs"]
mod discovery_trust;

#[cfg(test)]
#[path = "discovery_trust_tests.rs"]
mod discovery_trust_tests;

/// A fault the wallet raises itself (bsv-rs #439): its own build, parse or
/// signing failed, or the SDK reference's plain `Error` path. The family is
/// `Internal`; the message, its display and its wire frame are the former
/// `WalletError`'s, byte for byte.
fn internal_fault(message: impl Into<String>) -> bsv_rs::Error {
    crate::error::direct_fault(bsv_rs::WalletFaultFamily::Internal, message)
}

/// Validates an in-process originator (`ts-stack@edf6e03`, `validationHelpers.ts:1003-1036`).
/// `None` is the reference's `undefined` and passes; `Some("")` is a supplied
/// string and fails its length rule (#284, bsv-rs #329).
fn validate_originator(originator: Option<&str>) -> Result<()> {
    let Some(originator) = originator else {
        return Ok(());
    };
    let originator = trim_ecmascript_whitespace(originator).to_lowercase();
    let invalid = |name: &str, rule: &str| {
        Error::ValidationError(format!("The {name} parameter must be {rule}"))
    };
    let check_length = |value: &str, name: &str, max: usize| -> Result<()> {
        if value.is_empty() {
            return Err(invalid(name, "at least 1 length."));
        }
        if value.len() > max {
            return Err(invalid(name, &format!("no more than {max} length.")));
        }
        Ok(())
    };
    check_length(&originator, "originator", 250)?;

    let hostname_rule = "a canonical DNS hostname with an optional port";
    let hostname = if let Some((hostname, port)) = originator.rsplit_once(':') {
        if hostname.contains(':')
            || port.is_empty()
            || port.len() > 5
            || !port.bytes().all(|byte| byte.is_ascii_digit())
            || port.parse::<u16>().is_err()
        {
            return Err(invalid("originator", hostname_rule));
        }
        hostname
    } else {
        &originator
    };
    check_length(hostname, "originator hostname", 250)?;
    for part in hostname.split('.') {
        check_length(part, "originator part", 63)?;
        if part.starts_with('-')
            || part.ends_with('-')
            || !part
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            return Err(invalid("originator", hostname_rule));
        }
    }
    Ok(())
}

/// The largest `limit` a list call accepts (BRC-100's
/// `PositiveIntegerDefault10Max10000`).
const MAXIMUM_LIST_LIMIT: u32 = 10_000;

/// Validates a list call's `limit` as `validateInteger(args.limit, 'limit',
/// 10, 1, 10000)` does (`ts-stack@edf6e03`, `validationHelpers.ts:306-324`),
/// never clamping (#226). `None` passes; storage reads it as 10.
fn validate_list_limit(limit: Option<u32>) -> Result<()> {
    let rule = match limit {
        Some(0) => "at least 1 length.".to_string(),
        Some(limit) if limit > MAXIMUM_LIST_LIMIT => {
            format!("no more than {MAXIMUM_LIST_LIMIT} length.")
        }
        _ => return Ok(()),
    };
    Err(Error::ValidationError(format!(
        "The limit parameter must be {rule}"
    )))
}

/// Computes the txid (double SHA256, reversed) from raw transaction bytes.
/// The wallet's `trustSelf` is the default for a createAction that names
/// none (ts-stack@edf6e03 wallet-toolbox `src/Wallet.ts:1150-1151`,
/// `args.options ??= {}; args.options.trustSelf ||= this.trustSelf`): storage
/// then resolves the caller's txid-only entries it holds before verifying.
fn with_trust_self_default(
    mut args: CreateActionArgs,
    trust_self: Option<&str>,
) -> CreateActionArgs {
    if trust_self == Some("known") {
        let options = args.options.get_or_insert_with(Default::default);
        if options.trust_self.is_none() {
            options.trust_self = Some(bsv_rs::wallet::TrustSelf::Known);
        }
    }
    args
}

pub(super) fn compute_txid(raw_tx: &[u8]) -> String {
    let mut reversed = sha256d(raw_tx).to_vec();
    reversed.reverse();
    hex::encode(reversed)
}

/// The `sendWithResults` entry of `txid` after the wallet's own post of it
/// (#1015): `unproven` where a broadcaster took it (the reference's
/// `attemptToPostReqsToNetwork` sets that on a success, and a host reads it as
/// "it is out"), and `sending` after any other outcome, which leaves the
/// transaction to be sent again. What the store wrote was written ahead of the
/// post and says nothing of it: a remote store may answer `unproven`, or no
/// entry at all, and the wallet's own word is written over it or added.
fn mark_send_with_result_after_broadcast(
    results: &mut Option<Vec<crate::storage::SendWithResult>>,
    txid: &str,
    outcome: &BroadcastOutcome,
) {
    let status = match outcome {
        BroadcastOutcome::Success => "unproven",
        _ => "sending",
    };
    let results = results.get_or_insert_default();
    let mut written = false;
    for entry in results.iter_mut() {
        if entry.txid.eq_ignore_ascii_case(txid) {
            entry.status = status.to_string();
            written = true;
        }
    }
    if !written {
        results.push(crate::storage::SendWithResult {
            txid: txid.to_string(),
            status: status.to_string(),
        });
    }
}

/// A post's word recorded after the post (#187, #330): the `processActionPost`
/// note and the statuses through `update_transaction_status_after_post`, a
/// store fault logged and never the call's error (bsv-wallet-cli #44), then
/// the sendWith result marked.
pub(super) async fn record_post<S: WalletStorageProvider>(
    storage: &S,
    txid: &str,
    outcome: &BroadcastOutcome,
    (words, fault): (&[crate::services::PostBeefResult], Option<&str>),
    send_with_results: &mut Option<Vec<crate::storage::SendWithResult>>,
) {
    if let Err(e) = storage
        .update_transaction_status_after_post(txid, outcome, words, fault)
        .await
    {
        crate::storage::broadcast::post_broadcast_status_write_failed(txid, &e);
    }
    mark_send_with_result_after_broadcast(send_with_results, txid, outcome);
}

/// Builds an unsigned transaction from StorageCreateActionResult.
///
/// If `key_deriver` is provided, it will be used to compute locking scripts
/// for change outputs that have a derivation_suffix but no locking_script.
///
/// The draft is checked against the caller's `request` and the host's limits
/// (`draft.rs`); one that does not pass is `Error::DraftRefused`. What is
/// built is the draft's one view: the unsigned bytes, and beside them the
/// signer's inputs in the bytes' own order, each with the value and the
/// locking script its source transaction's bytes hold.
fn build_unsigned_transaction(
    result: &crate::storage::StorageCreateActionResult,
    key_deriver: Option<&dyn bsv_rs::wallet::KeyDeriverApi>,
    request: &CreateActionArgs,
    options: &WalletOptions,
) -> Result<Built> {
    let refused = |why| Error::DraftRefused {
        why,
        held: Some(result.reference.clone()),
    };
    let caller_inputs = request.inputs.as_deref().unwrap_or(&[]);
    let caller_outputs = request.outputs.as_deref();

    let view = draft::view(result, request).map_err(refused)?;
    let sources = draft::sources(result, request, &view).map_err(refused)?;
    let sorted_inputs = &view.inputs;

    // ── GHSA-36f9-7rg5-cpf8 guard (CVE-2026-56744) ──────────────────────────
    // A malicious/compromised STORAGE operator can substitute or inject
    // output scripts in the createAction result; pre-guard code signed the
    // echoed lockingScripts verbatim, silently paying an attacker-chosen
    // address. An output the request did not ask for is signed only where it
    // is change the wallet derives itself, or the one output marked as the
    // storage's fee, up to the host's `max_server_fee` (`draft::take_added`;
    // none is taken where the host set no limit).
    //
    // Multiset claim over (script, satoshis): every caller-REQUESTED output
    // must be echoed byte-identically; leftovers must be change we can
    // re-derive ourselves. Verification happens below inside the output
    // loop (change scripts are re-derived and compared, never trusted).
    use std::collections::HashMap;
    let mut requested_pool: HashMap<(String, u64), usize> = HashMap::new();
    for co in caller_outputs.unwrap_or(&[]) {
        *requested_pool
            .entry((hex::encode(&co.locking_script).to_lowercase(), co.satoshis))
            .or_insert(0) += 1;
    }
    let requested_total: usize = requested_pool.values().sum();
    let mut requested_claimed: usize = 0;
    let mut server_fee_taken = false;

    let mut tx = Vec::new();

    // Version
    tx.extend_from_slice(&result.version.to_le_bytes());

    // Input count
    tx.extend_from_slice(&to_var_int(sorted_inputs.len() as u64));

    // Inputs
    for (vin, input) in sorted_inputs.iter().enumerate() {
        // Previous txid - needs to be reversed from display format to transaction format
        let mut txid_bytes = hex::decode(&input.source_txid)
            .map_err(|e| Error::TransactionError(format!("Invalid txid: {}", e)))?;
        txid_bytes.reverse(); // Reverse from display format to internal format
        tx.extend_from_slice(&txid_bytes);

        // Previous vout
        tx.extend_from_slice(&input.source_vout.to_le_bytes());

        // Script (empty for unsigned)
        tx.push(0);

        // Sequence. A caller-provided (covenant) input MUST be broadcast with the
        // exact nSequence its frontend signed into the preimage — under
        // ANYONECANPAY|SINGLE the input's own nSequence is still committed. Use the
        // caller's sequence_number if set, else 0xffffffff (the @bsv/sdk default the
        // frontend's preimage uses when it doesn't override, e.g. upvote/reply).
        // Wallet-selected funding/change inputs keep the non-final 0xfffffffe.
        // The request's inputs are the first of the view, in its order.
        let sequence = caller_inputs
            .get(vin)
            .map(|ci| ci.sequence_number.unwrap_or(0xffffffff))
            .unwrap_or(0xfffffffe);
        tx.extend_from_slice(&sequence.to_le_bytes());
    }

    let sorted_outputs = &view.outputs;

    // Output count
    tx.extend_from_slice(&to_var_int(sorted_outputs.len() as u64));

    // Outputs
    let mut built = Vec::with_capacity(sorted_outputs.len());
    for output in sorted_outputs {
        // Satoshis
        tx.extend_from_slice(&output.satoshis.to_le_bytes());

        // Derive our own change script when derivation info is present —
        // NEVER trust a storage-supplied script for a derivable output
        // (GHSA guard: always-re-derive is stricter than pre-fix TS, which
        // only derived when storage sent an empty script).
        let derived_change: Option<Vec<u8>> =
            if let (Some(key_deriver), Some(suffix)) = (key_deriver, &output.derivation_suffix) {
                use bsv_rs::wallet::{Protocol, SecurityLevel};

                // BRC-29 protocol: security level 2, protocol name "3241645161d8"
                let brc29_protocol = Protocol::new(SecurityLevel::Counterparty, "3241645161d8");
                // Key ID has a SPACE between prefix and suffix
                let key_id = format!("{} {}", result.derivation_prefix, suffix);

                let pubkey = key_deriver
                    .derive_private_key(
                        &brc29_protocol,
                        &key_id,
                        &bsv_rs::wallet::Counterparty::Self_,
                    )
                    .map_err(|e| {
                        Error::TransactionError(format!("Failed to derive change key: {}", e))
                    })?
                    .public_key();

                use bsv_rs::script::template::ScriptTemplate;
                Some(
                    bsv_rs::script::templates::P2PKH::new()
                        .lock(&pubkey.hash160())
                        .map_err(|e| {
                            Error::TransactionError(format!("Failed to create P2PKH script: {}", e))
                        })?
                        .to_binary(),
                )
            } else {
                None
            };

        // Classify + verify (GHSA guard):
        //  1. requested echo — byte-identical (script, satoshis) claim;
        //  2. change — derivation info present: use OUR derived script; a
        //     storage-supplied script must match it exactly;
        //  3. anything else — the storage's fee within the host's limit, or
        //     refused. A script that is not hexadecimal is neither.
        let supplied = hex::decode(&output.locking_script).ok();
        let claimed = supplied
            .as_ref()
            .filter(|sup| !sup.is_empty())
            .is_some_and(|sup| {
                let key = (hex::encode(sup), output.satoshis);
                let left = requested_pool.get_mut(&key).filter(|left| **left > 0);
                left.map(|left| *left -= 1).is_some()
            });
        let ours = output.locking_script.is_empty() || supplied == derived_change;
        let (script, change): (Vec<u8>, bool) = match (supplied, derived_change) {
            (Some(asked), _) if claimed => {
                requested_claimed += 1;
                (asked, false)
            }
            (_, Some(derived)) if ours => (derived, true),
            (supplied, _) => {
                draft::take_added(output, &mut server_fee_taken, options.max_server_fee)
                    .map_err(refused)?;
                (supplied.unwrap_or_default(), false)
            }
        };

        tx.extend_from_slice(&to_var_int(script.len() as u64));
        tx.extend_from_slice(&script);
        built.push(draft::BuiltOutput {
            satoshis: output.satoshis,
            script_length: script.len(),
            change,
        });
    }

    // Every requested output must have been echoed (GHSA guard: a dropped
    // or substituted output is as dangerous as an injected one).
    if requested_claimed < requested_total {
        return Err(refused(draft::DraftRefusal::MissingOutputs {
            missing: u32::try_from(requested_total - requested_claimed).unwrap_or(u32::MAX),
            asked: u32::try_from(requested_total).unwrap_or(u32::MAX),
        }));
    }

    draft::check_output_order(&view, request).map_err(refused)?;
    draft::check_amounts(&view, &sources, &built, request, options).map_err(refused)?;

    // Locktime
    tx.extend_from_slice(&result.lock_time.to_le_bytes());

    // The signer's inputs, in the order of the bytes above. Only an input the
    // request names carries the caller's script; every other is the store's
    // addition and is signed by the wallet's own key.
    let inputs = sorted_inputs
        .iter()
        .zip(sources)
        .enumerate()
        .map(|(vin, (input, source))| SignerInput {
            vin: input.vin,
            source_txid: input.source_txid.clone(),
            source_vout: input.source_vout,
            satoshis: source.satoshis,
            source_locking_script: Some(source.locking_script),
            unlocking_script: caller_inputs
                .get(vin)
                .and_then(|named| named.unlocking_script.clone()),
            derivation_prefix: input.derivation_prefix.clone(),
            derivation_suffix: input.derivation_suffix.clone(),
            sender_identity_key: input.sender_identity_key.clone(),
        })
        .collect();

    Ok(Built { raw_tx: tx, inputs })
}

/// The reference and the transaction a deferred `createAction` hands back.
///
/// The canonical TS `WalletPermissionsManager.createAction`
/// parses `signableTransaction.tx` via
/// `Transaction.fromAtomicBEEF(createResult.signableTransaction.tx)`
/// before authorizing the spend. That parser throws
/// "Serialized BEEF must start with 4022206465 or 4022206466
/// but starts with 1" on raw transaction bytes (raw tx version
/// is little-endian `0x01000000` = 1). The field therefore must
/// be AtomicBEEF, not raw tx.
///
/// Build AtomicBEEF from `input_beef` (the parent chain already
/// assembled by `validate_with_canonical_storage`) plus the
/// unsigned transaction merged in as the atomic subject.
/// `WPM.computeNetSpend` uses the parsed structural fields
/// (outputs, inputs) for spending authorization, not the
/// final-signed txid, so the tentative txid computed from the
/// unsigned bytes is the correct atomic subject at this point.
///
/// Same builder pattern as the sign-and-process branch above
/// (which already returns AtomicBEEF in `tx`), applied
/// symmetrically to the deferred-signing return.
fn signable_parts(
    draft: &crate::storage::StorageCreateActionResult,
    unsigned_tx: &[u8],
    left_out: &LeftOut,
) -> Result<(Vec<u8>, Vec<u8>)> {
    let fault = |what: &str, e: &dyn std::fmt::Display| {
        Error::TransactionError(format!("create_action: {what}: {e}"))
    };
    // Storage and signAction use base64 text; the SDK result carries the
    // decoded bytes, as does the reference's binary wallet wire.
    let reference = bsv_rs::primitives::from_base64(&draft.reference)
        .map_err(|e| Error::TransactionError(format!("Invalid storage reference: {e}")))?;
    let mut beef = left_out
        .of_inputs(draft.input_beef.as_deref())
        .map_err(|e| fault("failed to parse input_beef", &e))?;
    beef.merge_raw_tx(unsigned_tx.to_vec(), None).map_err(|e| {
        fault(
            "failed to merge the unsigned transaction into input_beef",
            &e,
        )
    })?;
    let atomic = bsv_rs::Txid::from_hex(&compute_txid(unsigned_tx))
        .and_then(|txid| beef.to_binary_atomic(txid))
        .map_err(|e| fault("failed to encode AtomicBEEF for signableTransaction.tx", &e))?;
    Ok((reference, atomic))
}

/// A draft as the wallet built it from its one view (`draft::View`).
#[derive(Debug)]
struct Built {
    /// The unsigned transaction.
    raw_tx: Vec<u8>,
    /// The signer's inputs, in the transaction's own order.
    inputs: Vec<SignerInput>,
}

/// Protocol for certificate field encryption (BRC-52/53).
const CERTIFICATE_FIELD_ENCRYPTION_PROTOCOL: &str = "certificate field encryption";

// Input validation used only by create_keyring_for_verifier.
const MAX_CERTIFICATE_FIELDS: usize = 100;

fn validate_certificate_field_name(name: &str) -> bsv_rs::Result<()> {
    if name.is_empty()
        || name.len() > 50
        || matches!(name, "__proto__" | "constructor" | "prototype")
    {
        return Err(internal_fault(
            "Certificate field name must be a safe UTF-8 string of 1–50 bytes".to_string(),
        ));
    }
    Ok(())
}

fn validate_certificate_reveal_names(names: &[String]) -> bsv_rs::Result<()> {
    if names.len() > MAX_CERTIFICATE_FIELDS {
        return Err(internal_fault(format!(
            "fieldsToReveal must be an array of at most {MAX_CERTIFICATE_FIELDS} strings"
        )));
    }
    let mut seen = HashSet::new();
    for name in names {
        validate_certificate_field_name(name)?;
        if !seen.insert(name) {
            return Err(internal_fault(format!(
                "fieldsToReveal contains duplicate field: {name}"
            )));
        }
    }
    Ok(())
}

fn validate_certificate_record(
    record: &IndexMap<String, String>,
    label: &str,
) -> bsv_rs::Result<()> {
    if record.len() > MAX_CERTIFICATE_FIELDS {
        return Err(internal_fault(format!(
            "{label} cannot contain more than {MAX_CERTIFICATE_FIELDS} entries"
        )));
    }
    for name in record.keys() {
        validate_certificate_field_name(name)?;
    }
    Ok(())
}

fn validate_certificate_base64_values(
    record: &IndexMap<String, String>,
    label: &str,
) -> bsv_rs::Result<()> {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};

    for (name, value) in record {
        // STANDARD requires padding and zero trailing bits, as does the
        // reference's base64ToBytes. Value size caps remain with #223.
        let decoded = BASE64.decode(value).map_err(|_| {
            internal_fault(format!("{label} {name} must use canonical base64 encoding"))
        })?;
        if decoded.is_empty() {
            return Err(internal_fault(format!(
                "{label} {name} is empty, oversized, or non-canonical"
            )));
        }
    }
    Ok(())
}

/// Trims ECMAScript whitespace as in ts-stack@edf6e03 validationHelpers.ts:524.
pub(super) fn trim_ecmascript_whitespace(value: &str) -> &str {
    // WhiteSpace: TAB U+0009, VT U+000B, FF U+000C, SP U+0020, NBSP U+00A0,
    // ZWNBSP U+FEFF, and the other Zs category code points listed below.
    // LineTerminator: LF U+000A, CR U+000D, LS U+2028, PS U+2029.
    value.trim_matches(|c| {
        matches!(
            c,
            '\u{0009}'..='\u{000d}'
                | '\u{0020}'
                | '\u{00a0}'
                | '\u{1680}'
                | '\u{2000}'..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{feff}'
        )
    })
}

pub(super) fn invalid_certificate_argument(name: &str, rule: &str) -> bsv_rs::Error {
    Error::ValidationError(format!("The {name} parameter must be {rule}")).into()
}

// validateHexString at validationHelpers.ts:522-534, including UTF-16 length
// in its odd-length refusal and ECMAScript trimming before normalization.
fn validate_certificate_hex_arg(value: &str, name: &str) -> bsv_rs::Result<String> {
    let value = trim_ecmascript_whitespace(value);
    let length = value.encode_utf16().count();
    if length % 2 == 1 {
        return Err(invalid_certificate_argument(
            name,
            &format!("even length, not {length}."),
        ));
    }
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(invalid_certificate_argument(name, "hexadecimal string."));
    }
    Ok(value.to_ascii_lowercase())
}

/// Normalizes and validates a compressed public key argument through bsv-rs's
/// `validatePublicKey` helper (bsv-rs #579; ts-stack@edf6e03
/// validationHelpers.ts:185-191,522-534, WERR_INVALID_PARAMETER.ts:14), its
/// words kept as this gate's `ValidationError`; the text is the key's
/// lowercase hex, the trimmed value validateHexString returns (533).
pub(crate) fn validate_public_key_arg(
    value: &str,
    name: &str,
) -> bsv_rs::Result<(String, PublicKey)> {
    let key = bsv_rs::wallet::validate_public_key(value, name)
        .map_err(|refusal| bsv_rs::Error::from(Error::ValidationError(refusal.to_string())))?;
    Ok((key.to_hex(), key))
}

// validateBase64String at validationHelpers.ts:439-497 checks structure and
// decoded size, without enforcing the helper's canonical padding bits.
pub(crate) fn validate_certificate_base64_arg(value: &str, name: &str) -> bsv_rs::Result<String> {
    let (value, bytes) = validate_base64_structure_arg(value, name)?;
    if bytes < 32 {
        return Err(invalid_certificate_argument(name, "at least 32 bytes"));
    }
    if bytes > 32 {
        return Err(invalid_certificate_argument(name, "no more than 32 bytes"));
    }
    Ok(value)
}

// validateBase64String's structure checks (488-494) without a size bound:
// the trimmed text and its decoded byte count.
fn validate_base64_structure_arg(value: &str, name: &str) -> bsv_rs::Result<(String, usize)> {
    let value = trim_ecmascript_whitespace(value);
    let invalid = || invalid_certificate_argument(name, "valid base64 string");
    if value.is_empty() {
        return Err(invalid());
    }
    let mut padding = 0;
    for (index, byte) in value.bytes().enumerate() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/') {
            continue;
        }
        if byte != b'=' || index < value.len().saturating_sub(2) {
            return Err(invalid());
        }
        padding += 1;
    }
    let remainder = value.len() % 4;
    if padding > 2
        || (padding > 0 && remainder != 0)
        || (remainder != 0 && remainder != 4 - padding)
    {
        return Err(invalid());
    }
    let bytes = (value.len() - padding) * 3 / 4;
    Ok((value.to_string(), bytes))
}

// validateCertificateFields at validationHelpers.ts:1232-1241 on the
// argument's map (1478-1480). validateRecord (81-103) bounds the map at
// 100000 keys (67, 90-92) and refuses an unsafe key (94-96, SafeRecord.ts:2-3)
// before any name, then each name is 1 to 50 UTF-8 bytes (348-355). A Rust
// map holds only string values, so 1238 cannot fail; names retain the
// argument map's insertion order (bsv-rs #385 and #394).
fn validate_certificate_fields_arg(fields: &IndexMap<String, String>) -> bsv_rs::Result<()> {
    for name in validate_record_arg(fields, "fields")? {
        validate_record_name_arg(name, "field name")?;
    }
    Ok(())
}

// validateRecord (81-103) on a string map: the 100000-key bound, then the
// unsafe keys; names retain the argument map's insertion order.
fn validate_record_arg<'a>(
    map: &'a IndexMap<String, String>,
    name: &str,
) -> bsv_rs::Result<Vec<&'a String>> {
    if map.len() > MAXIMUM_WALLET_COLLECTION_ITEMS {
        return Err(invalid_certificate_argument(
            name,
            &format!("an object with at most {MAXIMUM_WALLET_COLLECTION_ITEMS} properties"),
        ));
    }
    if map
        .keys()
        .any(|key| matches!(key.as_str(), "__proto__" | "constructor" | "prototype"))
    {
        return Err(invalid_certificate_argument(
            name,
            "an object with safe string keys",
        ));
    }
    Ok(map.keys().collect())
}

// validateStringLength(name, parameter, 1, 50) at 348-355.
fn validate_record_name_arg(name: &str, parameter: &str) -> bsv_rs::Result<()> {
    if name.is_empty() {
        return Err(invalid_certificate_argument(
            parameter,
            "at least 1 length.",
        ));
    }
    if name.len() > 50 {
        return Err(invalid_certificate_argument(
            parameter,
            "no more than 50 length.",
        ));
    }
    Ok(())
}

// validatePrivilege(args, false) at validationHelpers.ts:207-222: a present
// reason is 5 to 50 UTF-8 bytes (212-217), then privileged needs one (218-220).
fn validate_privilege_arg(privileged: Option<bool>, reason: Option<&str>) -> bsv_rs::Result<()> {
    if let Some(reason) = reason {
        let rule = if reason.len() < 5 {
            "at least 5 length."
        } else if reason.len() > 50 {
            "no more than 50 length."
        } else {
            return Ok(());
        };
        return Err(invalid_certificate_argument("privilegedReason", rule));
    }
    if privileged == Some(true) {
        return Err(invalid_certificate_argument(
            "privilegedReason",
            "a value when 'privileged' is true",
        ));
    }
    Ok(())
}

/// `MAXIMUM_CERTIFICATE_REVEAL_FIELDS` at ts-stack@edf6e03 validationHelpers.ts:70.
const MAXIMUM_CERTIFICATE_REVEAL_FIELDS: usize = 100;

/// `MAXIMUM_WALLET_COLLECTION_ITEMS` at ts-stack@edf6e03 validationHelpers.ts:67,
/// validateArray's default bound (105-114).
const MAXIMUM_WALLET_COLLECTION_ITEMS: usize = 100_000;

// validateOutpointString at validationHelpers.ts:1099-1116: the shape
// /^([0-9A-Fa-f]{64})\.(0|[1-9]\d*)$/ untrimmed with ASCII digits, the txid
// lowercased (522-534) and the vout bounded by validateInteger (306-324).
fn validate_outpoint_arg(value: &str, name: &str) -> bsv_rs::Result<String> {
    // Number(vout) is a safe integer only up to 2^53 - 1 (16 digits).
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    let shape = || {
        invalid_certificate_argument(
            name,
            "a 32-byte txid and canonical numeric output index joined with '.'",
        )
    };
    let (txid, vout) = value.split_once('.').ok_or_else(shape)?;
    if txid.len() != 64
        || !txid.bytes().all(|b| b.is_ascii_hexdigit())
        || vout.is_empty()
        || !vout.bytes().all(|b| b.is_ascii_digit())
        || (vout.len() > 1 && vout.starts_with('0'))
    {
        return Err(shape());
    }
    let vout_name = format!("{name} vout");
    let number = match vout.parse::<u64>() {
        Ok(number) if vout.len() <= 16 && number <= MAX_SAFE_INTEGER => number,
        _ => return Err(invalid_certificate_argument(&vout_name, "a safe integer")),
    };
    if number > u64::from(u32::MAX) {
        return Err(invalid_certificate_argument(
            &vout_name,
            "no more than 4294967295 length.",
        ));
    }
    Ok(format!("{}.{number}", txid.to_ascii_lowercase()))
}

// Secp256k1Validation.ts:33-50 accepts minimal DER with 0 < r,s < n,
// including high S. The SDK's to_der normalizes S, so the rule is proved by
// test_prove_certificate_valid_arg_boundaries, which builds an s = n-1 DER by hand.
fn is_canonical_certificate_signature(bytes: &[u8]) -> bool {
    const ORDER: [u8; 32] = [
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xfe, 0xba, 0xae, 0xdc, 0xe6, 0xaf, 0x48, 0xa0, 0x3b, 0xbf, 0xd2, 0x5e, 0x8c, 0xd0, 0x36,
        0x41, 0x41,
    ];
    if !(8..=72).contains(&bytes.len())
        || bytes[0] != 0x30
        || usize::from(bytes[1]) != bytes.len() - 2
    {
        return false;
    }
    let mut offset = 2;
    for _ in 0..2 {
        if offset + 2 > bytes.len() || bytes[offset] != 0x02 {
            return false;
        }
        let length = usize::from(bytes[offset + 1]);
        offset += 2;
        if !(1..=33).contains(&length) || offset + length > bytes.len() {
            return false;
        }
        let integer = &bytes[offset..offset + length];
        if integer[0] & 0x80 != 0 || (length > 1 && integer[0] == 0 && integer[1] & 0x80 == 0) {
            return false;
        }
        let magnitude = integer.strip_prefix(&[0]).unwrap_or(integer);
        if magnitude.len() > 32
            || magnitude.iter().all(|&byte| byte == 0)
            || (magnitude.len() == 32 && magnitude >= ORDER.as_slice())
        {
            return false;
        }
        offset += length;
    }
    offset == bytes.len()
}

fn validate_certificate_signature_arg(value: &str, name: &str) -> bsv_rs::Result<String> {
    let normalized = validate_certificate_hex_arg(value, name)?;
    let bytes = hex::decode(&normalized)
        .map_err(|_| invalid_certificate_argument(name, "hexadecimal string."))?;
    if !is_canonical_certificate_signature(&bytes) {
        return Err(invalid_certificate_argument(
            name,
            "a canonical DER-encoded ECDSA signature",
        ));
    }
    Ok(normalized)
}

/// Creates a keyring for a verifier, enabling them to decrypt specific certificate fields.
///
/// This function follows the TypeScript/Go implementation:
/// 1. For each field to reveal, decrypt the master symmetric key using the master keyring
/// 2. Verify that the recovered key decrypts the field ciphertext
/// 3. Re-encrypt the symmetric key for the verifier with a verifiable key ID
///
/// # Arguments
/// * `keys` - The subject's keys: the everyday ProtoWallet, or the privileged
///   key manager when `privileged` is true (`MasterCertificate.ts:383-401`)
/// * `certifier` - The certifier's public key, validated as an argument before the lookup
/// * `verifier` - The verifier's public key who will receive the keyring, validated likewise
/// * `fields` - All encrypted field values from the certificate (base64 encoded)
/// * `fields_to_reveal` - Field names to include in the verifier keyring
/// * `master_keyring` - The master keyring containing encrypted symmetric keys (base64 encoded)
/// * `serial_number` - Certificate serial number (base64 encoded)
/// * `privileged`, `privileged_reason` - The caller's, on every decrypt and
///   encrypt, as `MasterCertificate.createKeyringForVerifier` passes them
///
/// # Returns
/// A keyring for the verifier: field_name -> base64 encoded encrypted symmetric key
#[allow(clippy::too_many_arguments)]
async fn create_keyring_for_verifier(
    keys: &key_route::KeyRoute<'_>,
    certifier: &PublicKey,
    verifier: &PublicKey,
    fields: &IndexMap<String, String>,
    fields_to_reveal: &[String],
    master_keyring: &IndexMap<String, String>,
    serial_number: &str,
    privileged: Option<bool>,
    privileged_reason: Option<&str>,
) -> bsv_rs::Result<IndexMap<String, String>> {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
    use bsv_rs::primitives::SymmetricKey;
    use bsv_rs::wallet::{DecryptArgs as ProtoDecryptArgs, EncryptArgs as ProtoEncryptArgs};

    // Match the pre-loop order at ts-stack@edf6e03 MasterCertificate.ts:348-365.
    // Rust's borrowed string containers already provide stable typed inputs.
    validate_certificate_reveal_names(fields_to_reveal)?;
    validate_certificate_record(fields, "Certificate fields")?;
    validate_certificate_record(master_keyring, "Master certificate keyring")?;
    validate_certificate_base64_values(fields, "Certificate field")?;
    validate_certificate_base64_values(master_keyring, "Master certificate keyring field")?;

    // canonical32ByteBase64 at MasterCertificate.ts:76-78,365 checks the
    // encoding and length before the subset loop or any verifier key IDs.
    let serial_bytes = BASE64.decode(serial_number).map_err(|_| {
        internal_fault("Certificate serial number must use canonical base64 encoding".to_string())
    })?;
    if serial_bytes.is_empty() || serial_bytes.len() > 32 {
        return Err(internal_fault(
            "Certificate serial number is empty, oversized, or non-canonical".to_string(),
        ));
    }
    if serial_bytes.len() != 32 {
        return Err(internal_fault(
            "Certificate serial number must encode exactly 32 bytes".to_string(),
        ));
    }

    let decryption_error = || internal_fault("Failed to decrypt certificate field!".to_string());

    let protocol = Protocol::new(
        SecurityLevel::Counterparty,
        CERTIFICATE_FIELD_ENCRYPTION_PROTOCOL,
    );

    let mut keyring_for_verifier = IndexMap::new();

    for field_name in fields_to_reveal {
        // Match the subset check at MasterCertificate.ts:370-379, including
        // its empty-value arm (refused by the earlier value validation).
        if fields.get(field_name).is_none_or(String::is_empty) {
            return Err(internal_fault(format!(
                "Fields to reveal must be a subset of the certificate fields. Missing the \"{field_name}\" field."
            )));
        }

        // Match the check inside recovery at ts-stack@edf6e03
        // MasterCertificate.ts:23-29,573-574 and SafeRecord.ts:2-3.
        if field_name.is_empty()
            || field_name.len() > 50
            || matches!(
                field_name.as_str(),
                "__proto__" | "constructor" | "prototype"
            )
        {
            return Err(decryption_error());
        }

        // Get the master key for this field (base64 encoded encrypted symmetric key)
        let master_key_base64 = master_keyring
            .get(field_name)
            .ok_or_else(decryption_error)?;

        // Decode master key from base64
        let master_key_ciphertext = BASE64
            .decode(master_key_base64)
            .map_err(|_| decryption_error())?;

        // Decrypt the master symmetric key using the certifier as counterparty
        // Key ID for master is just the field name
        let decrypted = keys
            .decrypt(ProtoDecryptArgs {
                ciphertext: master_key_ciphertext,
                protocol_id: protocol.clone(),
                key_id: field_name.clone(),
                counterparty: Some(Counterparty::Other(certifier.clone())),
                privileged,
                privileged_reason: privileged_reason.map(str::to_string),
                ..Default::default()
            })
            .await
            .map_err(|_| decryption_error())?;

        // Match MasterCertificate.decryptField before releasing the key to a
        // verifier (ts-stack@edf6e03 MasterCertificate.ts:382-393,612-622).
        let field_ciphertext = BASE64
            .decode(&fields[field_name])
            .map_err(|_| decryption_error())?;
        // Restore omitted leading zero bytes in legacy keys before sharing
        // them (ts-stack@edf6e03 MasterCertificate.ts:606-619).
        let symmetric_key =
            SymmetricKey::from_bytes(&decrypted.plaintext).map_err(|_| decryption_error())?;
        let field_plaintext = symmetric_key
            .decrypt(&field_ciphertext)
            .map_err(|_| decryption_error())?;
        // Match the strict UTF-8 recovery at MasterCertificate.ts:619-622.
        std::str::from_utf8(&field_plaintext).map_err(|_| decryption_error())?;

        // Re-encrypt the symmetric key for the verifier
        // Key ID for verifiable is: "{serial_number} {field_name}"
        let verifiable_key_id = format!("{} {}", serial_number, field_name);

        let re_encrypted = keys
            .encrypt(ProtoEncryptArgs {
                plaintext: symmetric_key.as_bytes().to_vec(),
                protocol_id: protocol.clone(),
                key_id: verifiable_key_id,
                counterparty: Some(Counterparty::Other(verifier.clone())),
                privileged,
                privileged_reason: privileged_reason.map(str::to_string),
                ..Default::default()
            })
            .await?;

        // Encode the re-encrypted symmetric key as base64
        let encrypted_base64 = BASE64.encode(&re_encrypted.ciphertext);
        keyring_for_verifier.insert(field_name.clone(), encrypted_base64);
    }

    Ok(keyring_for_verifier)
}

// =============================================================================
// Address Helpers
// =============================================================================

/// Decodes a Base58Check BSV address into a P2PKH locking script.
fn address_to_p2pkh_script(address: &str) -> Result<Vec<u8>> {
    const ALPHABET: &[u8] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

    let mut result = [0u8; 25];
    for &ch in address.as_bytes() {
        let mut carry = ALPHABET.iter().position(|&c| c == ch).ok_or_else(|| {
            Error::ValidationError(format!("Invalid Base58 character: {}", ch as char))
        })? as u32;

        for byte in result.iter_mut().rev() {
            carry += 58 * (*byte as u32);
            *byte = (carry % 256) as u8;
            carry /= 256;
        }

        if carry != 0 {
            return Err(Error::ValidationError("Address too long".to_string()));
        }
    }

    let leading_zeros = address.bytes().take_while(|&b| b == b'1').count();
    let first_nonzero = result.iter().position(|&b| b != 0).unwrap_or(result.len());
    if first_nonzero < leading_zeros {
        return Err(Error::ValidationError(
            "Invalid address encoding".to_string(),
        ));
    }

    let decoded = &result[(first_nonzero - leading_zeros)..];

    if decoded.len() != 25 {
        return Err(Error::ValidationError(format!(
            "Invalid address length: expected 25, got {}",
            decoded.len()
        )));
    }

    let payload = &decoded[..21];
    let checksum = &decoded[21..25];
    if &sha256d(payload)[..4] != checksum {
        return Err(Error::ValidationError(
            "Invalid address checksum".to_string(),
        ));
    }

    let version = decoded[0];
    if version != 0x00 && version != 0x6f {
        return Err(Error::ValidationError(format!(
            "Unsupported address version: 0x{:02x}",
            version
        )));
    }

    let pubkey_hash = &decoded[1..21];

    let mut script = Vec::with_capacity(25);
    script.push(0x76); // OP_DUP
    script.push(0xa9); // OP_HASH160
    script.push(0x14); // PUSH 20 bytes
    script.extend_from_slice(pubkey_hash);
    script.push(0x88); // OP_EQUALVERIFY
    script.push(0xac); // OP_CHECKSIG

    Ok(script)
}

// =============================================================================
// Debug Implementation
// =============================================================================

impl<S, V> std::fmt::Debug for Wallet<S, V>
where
    S: WalletStorageProvider + Send + Sync,
    V: WalletServices + Send + Sync,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Wallet")
            .field("identity_key", &self.identity_key)
            .field("chain", &self.chain)
            .field(
                "has_privileged_key_manager",
                &self.privileged_key_manager.is_some(),
            )
            .finish_non_exhaustive()
    }
}

// =============================================================================
// Tests
// =============================================================================

/// BRC-100 `isSignAction`, ported verbatim from the authoritative TS SDK
/// (`ts-sdk src/wallet/validationHelpers.ts`):
///
/// ```ts
/// vargs.isSignAction = vargs.isNewTx &&
///   (!vargs.options.signAndProcess ||
///    vargs.inputs.some(i => i.unlockingScript === undefined))
/// ```
///
/// `is_new_tx` is already established by the caller (create_action has
/// validated a real transaction by this point), so this evaluates the
/// disjunction: deferred signing is forced either by the caller opting out of
/// sign-and-process, or by ANY caller input declared with only
/// `unlockingScriptLength` — a script the wallet cannot produce (a covenant
/// unlock, a multisig, ...), which the caller builds and supplies later via
/// `sign_action`.
fn is_sign_action(
    sign_and_process: bool,
    caller_inputs: &[bsv_rs::wallet::CreateActionInput],
) -> bool {
    !sign_and_process || caller_inputs.iter().any(|i| i.unlocking_script.is_none())
}

// ts-stack@edf6e03: signAction.ts:65-90 completes only the planned storage
// inputs, then verifyUnlockScripts.ts:51-64 reports WERR_INVALID_PARAMETER
// for an invalid caller unlock. This is an argument error, not a status error.
fn validate_named_input_unlocking_scripts(
    inputs: &[SignerInput],
    storage_inputs: &HashSet<u32>,
) -> Result<()> {
    for input in inputs {
        if !storage_inputs.contains(&input.vin)
            && input.unlocking_script.as_ref().is_none_or(Vec::is_empty)
        {
            return Err(Error::ValidationError(format!(
                "The inputs[{}].unlockScript parameter must be valid.",
                input.vin
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The keyring helper under the everyday key, as its tests call it: the
    /// route never awaits on that path, so the future is ready at once.
    #[allow(clippy::too_many_arguments)]
    fn create_keyring_for_verifier(
        subject_wallet: &ProtoWallet,
        certifier: &PublicKey,
        verifier: &PublicKey,
        fields: &IndexMap<String, String>,
        fields_to_reveal: &[String],
        master_keyring: &IndexMap<String, String>,
        serial_number: &str,
        originator: Option<&str>,
    ) -> bsv_rs::Result<IndexMap<String, String>> {
        futures::executor::block_on(super::create_keyring_for_verifier(
            &key_route::KeyRoute::new(subject_wallet, None, originator),
            certifier,
            verifier,
            fields,
            fields_to_reveal,
            master_keyring,
            serial_number,
            None,
            None,
        ))
    }

    // Its consumers are the SQL-store door tests below (#429).
    #[cfg(feature = "sqlite")]
    fn assert_argument_refusal<T: std::fmt::Debug>(
        scenario: &str,
        result: bsv_rs::Result<T>,
        expected: &str,
    ) {
        let error = result.expect_err(scenario);
        assert!(
            matches!(
                error,
                bsv_rs::Error::WalletRefusal {
                    class: bsv_rs::WalletRefusalClass::InvalidParameter,
                    ..
                }
            ),
            "{scenario}: {error:?}"
        );
        assert_eq!(error.to_string(), expected, "{scenario}");
    }

    #[test]
    fn test_pending_transaction_struct() {
        // Test that PendingTransaction can be created
        let pending = PendingTransaction {
            reference: "test-ref-123".to_string(),
            raw_tx: vec![0x01, 0x00, 0x00, 0x00],
            inputs: vec![SignerInput {
                vin: 0,
                source_txid: "0000000000000000000000000000000000000000000000000000000000000000"
                    .to_string(),
                source_vout: 0,
                satoshis: 50000,
                source_locking_script: Some(vec![0x76, 0xa9]),
                unlocking_script: None,
                derivation_prefix: Some("1".to_string()),
                derivation_suffix: Some("suffix".to_string()),
                sender_identity_key: None,
            }],
            input_beef: Some(vec![0xBE, 0xEF]),
            is_no_send: false,
            is_delayed: false,
            send_with: vec![],
            created_at: Utc::now(),
        };

        assert_eq!(pending.reference, "test-ref-123");
        assert_eq!(pending.inputs.len(), 1);
        assert_eq!(pending.inputs[0].vin, 0);
        assert!(!pending.is_no_send);
    }

    #[test]
    fn test_pending_transaction_ttl_constant() {
        // TTL should be 24 hours in seconds
        assert_eq!(PENDING_TRANSACTION_TTL_SECS, 24 * 60 * 60);
        assert_eq!(PENDING_TRANSACTION_TTL_SECS, 86400);
    }

    #[test]
    fn test_pending_transaction_clone() {
        let pending = PendingTransaction {
            reference: "clone-test".to_string(),
            raw_tx: vec![0x01, 0x02],
            inputs: vec![],
            input_beef: None,
            is_no_send: true,
            is_delayed: true,
            send_with: vec!["txid1".to_string()],
            created_at: Utc::now(),
        };

        let cloned = pending.clone();
        assert_eq!(cloned.reference, pending.reference);
        assert_eq!(cloned.is_no_send, pending.is_no_send);
        assert_eq!(cloned.is_delayed, pending.is_delayed);
        assert_eq!(cloned.send_with, pending.send_with);
    }

    #[test]
    fn test_pending_transaction_with_send_with() {
        let pending = PendingTransaction {
            reference: "sendwith-test".to_string(),
            raw_tx: vec![],
            inputs: vec![],
            input_beef: None,
            is_no_send: false,
            is_delayed: false,
            send_with: vec!["abc123".to_string(), "def456".to_string()],
            created_at: Utc::now(),
        };

        assert_eq!(pending.send_with.len(), 2);
        assert_eq!(pending.send_with[0], "abc123");
    }

    #[test]
    fn test_pending_transaction_debug() {
        let pending = PendingTransaction {
            reference: "debug-test".to_string(),
            raw_tx: vec![0x01],
            inputs: vec![],
            input_beef: None,
            is_no_send: false,
            is_delayed: false,
            send_with: vec![],
            created_at: Utc::now(),
        };

        // Should be Debug-printable
        let debug_str = format!("{:?}", pending);
        assert!(debug_str.contains("debug-test"));
    }

    #[test]
    fn test_compute_txid() {
        // Test vector: a simple transaction
        let raw_tx = hex::decode(
            "01000000010000000000000000000000000000000000000000000000000000000000000000\
             ffffffff0704ffff001d0104ffffffff0100f2052a0100000043410496b538e853519c726a\
             2c91e61ec11600ae1390813a627c66fb8be7947be63c52da7589379515d4e0a604f8141781\
             e62294721166bf621e73a82cbf2342c858eeac00000000",
        )
        .unwrap();

        let txid = compute_txid(&raw_tx);
        // This is the coinbase transaction from block 1
        assert_eq!(
            txid,
            "0e3e2357e806b6cdb1f70b54c3a3a17b6714ee1f0e68bebb44a74b1efd512098"
        );
    }

    #[test]
    fn test_validate_originator() {
        // Valid originator
        assert!(validate_originator(Some("app.example.com")).is_ok());

        // Absent originator: the reference's `undefined` (#284)
        assert!(validate_originator(None).is_ok());

        // Empty originator: a supplied string, refused by the length rule
        assert_eq!(
            validate_originator(Some("")).unwrap_err().to_string(),
            "Validation error: The originator parameter must be at least 1 length."
        );

        // Too long originator
        let long_originator = "a".repeat(254);
        assert!(validate_originator(Some(&long_originator)).is_err());
    }

    // #284 (PR #290's witnesses on bsv-rs #329's `Option<&str>`): `None` is
    // absence and passes; `Some("")` is a supplied string and is refused.
    #[cfg(feature = "sqlite")]
    mod originator_284 {
        use super::super::busy_door_tests::{fund_tagged, wallet};
        use super::*;

        async fn create(originator: Option<&str>) -> bsv_rs::Result<CreateActionResult> {
            let (_dir, wallet) = wallet().await;
            fund_tagged(&wallet, &[0x51], 284).await;
            let args = serde_json::from_value(serde_json::json!({
                "description": "originator boundary witness",
                "outputs": [{
                    "lockingScript": "51",
                    "satoshis": 1_000,
                    "outputDescription": "local unsigned output"
                }],
                "options": {"noSend": true, "signAndProcess": false}
            }))
            .unwrap();
            wallet.create_action(args, originator).await
        }

        async fn list(originator: Option<&str>) -> bsv_rs::Result<ListOutputsResult> {
            let (_dir, wallet) = wallet().await;
            let args = serde_json::from_value(serde_json::json!({"basket": "default"})).unwrap();
            wallet.list_outputs(args, originator).await
        }

        // The boundary keeps the validation text without the SDK's generic wrapper.
        const EMPTY: &str = "Validation error: The originator parameter must be at least 1 length.";

        #[tokio::test]
        async fn named_originator_reaches_both_doors() {
            let created = create(Some("app.example.com")).await.unwrap();
            assert!(created.signable_transaction.is_some());
            assert_eq!(
                list(Some("app.example.com")).await.unwrap().total_outputs,
                0
            );
        }

        #[tokio::test]
        async fn create_action_accepts_absent_originator() {
            let config = bsv_rs::identity::IdentityClientConfig::default();
            assert!(config.originator.is_none());
            let result = create(config.originator.as_deref()).await;
            assert!(result.is_ok(), "absent originator refused: {result:?}");
        }

        #[tokio::test]
        async fn list_outputs_accepts_absent_originator() {
            let config = bsv_rs::identity::IdentityClientConfig::default();
            assert!(config.originator.is_none());
            let result = list(config.originator.as_deref()).await;
            assert!(result.is_ok(), "absent originator refused: {result:?}");
        }

        #[tokio::test]
        async fn create_action_refuses_empty_originator() {
            assert_argument_refusal("create originator", create(Some("")).await, EMPTY);
        }

        #[tokio::test]
        async fn list_outputs_refuses_empty_originator() {
            assert_argument_refusal("list originator", list(Some("")).await, EMPTY);
        }

        #[test]
        fn supplied_originator_rules() {
            // Pinned validationHelpers.ts:1005-1036, including UTF-8 limits,
            // ECMAScript trimming, single-label hosts and optional ports.
            let maximum_host = [
                "a".repeat(63),
                "b".repeat(63),
                "c".repeat(63),
                "d".repeat(58),
            ]
            .join(".");
            for originator in [
                "localhost",
                "A-B.Example:65535",
                "localhost:00000",
                " \u{feff}APP.EXAMPLE.COM:80\u{2029}",
                &maximum_host,
            ] {
                assert!(
                    validate_originator(Some(originator)).is_ok(),
                    "{originator:?}"
                );
            }

            let overlong_host = format!("{maximum_host}x");
            let overlong_part = "a".repeat(64);
            for (originator, name, rule) in [
                ("", "originator", "at least 1 length."),
                (" \u{feff} ", "originator", "at least 1 length."),
                (&overlong_host, "originator", "no more than 250 length."),
                (":80", "originator hostname", "at least 1 length."),
                (&overlong_part, "originator part", "no more than 63 length."),
                (".example", "originator part", "at least 1 length."),
                ("example.", "originator part", "at least 1 length."),
            ] {
                let error = validate_originator(Some(originator)).unwrap_err();
                assert_eq!(
                    error.to_string(),
                    format!("Validation error: The {name} parameter must be {rule}"),
                    "{originator:?}"
                );
            }

            for originator in [
                "example:65536",
                "example:123456",
                "example:",
                "example:abc",
                "example:80:90",
                "-example",
                "example-",
                "bad_name.example",
                "\u{0085}example",
                "éxample",
            ] {
                assert_eq!(
                    validate_originator(Some(originator)).unwrap_err().to_string(),
                    "Validation error: The originator parameter must be a canonical DNS hostname with an optional port",
                    "{originator:?}"
                );
            }
        }
    }

    // #226: each list door refuses a limit of 0 and above 10000 as
    // `validateInteger(args.limit, 'limit', 10, 1, 10000)` does
    // (ts-stack@edf6e03 validationHelpers.ts:306-324, at 1199, 1647, 1708).
    #[cfg(feature = "sqlite")]
    mod list_limit_226 {
        use super::super::busy_door_tests::wallet;
        use super::*;

        const ZERO: &str = "Validation error: The limit parameter must be at least 1 length.";
        const ABOVE: &str =
            "Validation error: The limit parameter must be no more than 10000 length.";

        async fn actions(limit: Option<u32>) -> bsv_rs::Result<ListActionsResult> {
            let (_dir, wallet) = wallet().await;
            let mut args: ListActionsArgs =
                serde_json::from_value(serde_json::json!({"labels": []})).unwrap();
            args.limit = limit;
            wallet.list_actions(args, None).await
        }

        async fn outputs(limit: Option<u32>) -> bsv_rs::Result<ListOutputsResult> {
            let (_dir, wallet) = wallet().await;
            let mut args: ListOutputsArgs =
                serde_json::from_value(serde_json::json!({"basket": "default"})).unwrap();
            args.limit = limit;
            wallet.list_outputs(args, None).await
        }

        async fn certificates(limit: Option<u32>) -> bsv_rs::Result<ListCertificatesResult> {
            let (_dir, wallet) = wallet().await;
            let args = ListCertificatesArgs {
                certifiers: Vec::new(),
                types: Vec::new(),
                limit,
                offset: None,
                privileged: None,
                privileged_reason: None,
            };
            wallet.list_certificates(args, None).await
        }

        #[tokio::test]
        async fn list_actions_refuses_limit_out_of_range() {
            assert_argument_refusal("actions 0", actions(Some(0)).await, ZERO);
            assert_argument_refusal("actions 10001", actions(Some(10_001)).await, ABOVE);
            for limit in [None, Some(1), Some(10_000)] {
                let result = actions(limit).await;
                assert!(result.is_ok(), "actions {limit:?}: {result:?}");
            }
        }

        #[tokio::test]
        async fn list_outputs_refuses_limit_out_of_range() {
            assert_argument_refusal("outputs 0", outputs(Some(0)).await, ZERO);
            assert_argument_refusal("outputs 10001", outputs(Some(10_001)).await, ABOVE);
            for limit in [None, Some(1), Some(10_000)] {
                let result = outputs(limit).await;
                assert!(result.is_ok(), "outputs {limit:?}: {result:?}");
            }
        }

        #[tokio::test]
        async fn list_certificates_refuses_limit_out_of_range() {
            assert_argument_refusal("certificates 0", certificates(Some(0)).await, ZERO);
            assert_argument_refusal(
                "certificates 10001",
                certificates(Some(10_001)).await,
                ABOVE,
            );
            for limit in [None, Some(1), Some(10_000)] {
                let result = certificates(limit).await;
                assert!(result.is_ok(), "certificates {limit:?}: {result:?}");
            }
        }
    }

    #[test]
    fn test_wallet_options_default() {
        let options = WalletOptions::default();
        assert!(options.include_all_source_transactions);
        assert!(!options.auto_known_txids);
        assert_eq!(options.trust_self, Some("known".to_string()));
    }

    #[test]
    fn test_trust_self_default_reaches_create_action_args() {
        let args = CreateActionArgs {
            description: "trust self default".to_string(),
            input_beef: None,
            inputs: None,
            outputs: None,
            lock_time: None,
            version: None,
            labels: None,
            options: None,
        };
        let known = Some(bsv_rs::wallet::TrustSelf::Known);
        let with = with_trust_self_default(args.clone(), Some("known"));
        assert_eq!(with.options.unwrap().trust_self, known);
        let without = with_trust_self_default(args, None);
        assert!(without.options.is_none());
    }

    #[test]
    fn test_write_varint() {
        // Amended (bsv-rs 0.6.0 migration): the local writer is gone; the same
        // rows now run against `bsv_rs::primitives::to_var_int`, which the
        // transaction builder above calls.
        let mut buf = Vec::new();

        // Single byte
        buf.extend_from_slice(&to_var_int(0));
        assert_eq!(buf, vec![0x00]);

        buf.clear();
        buf.extend_from_slice(&to_var_int(252));
        assert_eq!(buf, vec![0xfc]);

        // Two bytes
        buf.clear();
        buf.extend_from_slice(&to_var_int(253));
        assert_eq!(buf, vec![0xfd, 0xfd, 0x00]);
    }

    // Tests for create_keyring_for_verifier helper function
    mod prove_certificate_tests {
        use super::*;
        use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
        use bsv_rs::primitives::PrivateKey;

        const FIELD_NAME_ERROR: &str =
            "Certificate field name must be a safe UTF-8 string of 1–50 bytes";

        // The reference throws plain Error; the wallet boundary answers an
        // Internal WalletFault (bsv-rs #439), its text the former WalletError's.
        fn assert_wallet_error<T: std::fmt::Debug>(
            scenario: &str,
            result: bsv_rs::Result<T>,
            expected: &str,
        ) {
            match result {
                Err(bsv_rs::Error::WalletFault(fault)) => {
                    assert_eq!(fault.family, bsv_rs::WalletFaultFamily::Internal);
                    assert_eq!(fault.message, expected, "{scenario}");
                }
                other => panic!("{scenario}: expected WalletFault({expected:?}), got {other:?}"),
            }
        }

        fn assert_field_recovery_error(
            scenario: &str,
            result: bsv_rs::Result<IndexMap<String, String>>,
        ) {
            assert_wallet_error(scenario, result, "Failed to decrypt certificate field!");
        }

        fn keyring_for_field_name(field_name: &str) -> bsv_rs::Result<IndexMap<String, String>> {
            use bsv_rs::primitives::SymmetricKey;
            use bsv_rs::wallet::EncryptArgs;

            let subject = PrivateKey::from_hex(&format!("{:064x}", 10)).unwrap();
            let certifier = PrivateKey::from_hex(&format!("{:064x}", 11)).unwrap();
            let verifier = PrivateKey::from_hex(&format!("{:064x}", 12)).unwrap();
            let subject_wallet = ProtoWallet::new(Some(subject));
            let field_key = SymmetricKey::from_bytes(&[13; 32]).unwrap();
            let encrypted_value = field_key.encrypt(b"field name witness").unwrap();
            let master_entry = subject_wallet
                .encrypt(EncryptArgs {
                    key_id: field_name.to_string(),
                    counterparty: Some(Counterparty::Other(certifier.public_key())),
                    plaintext: field_key.as_bytes().to_vec(),
                    protocol_id: Protocol::new(
                        SecurityLevel::Counterparty,
                        CERTIFICATE_FIELD_ENCRYPTION_PROTOCOL,
                    ),
                    ..Default::default()
                })
                .unwrap();
            let fields = IndexMap::from([(field_name.to_string(), BASE64.encode(encrypted_value))]);
            let master_keyring = IndexMap::from([(
                field_name.to_string(),
                BASE64.encode(master_entry.ciphertext),
            )]);

            // Both maps contain the requested name and valid encrypted data, so
            // refusal must come from the field-name rule.
            create_keyring_for_verifier(
                &subject_wallet,
                &certifier.public_key(),
                &verifier.public_key(),
                &fields,
                &[field_name.to_string()],
                &master_keyring,
                &BASE64.encode([14; 32]),
                Some("certificate.test"),
            )
        }

        #[test]
        fn test_create_keyring_rejects_overlong_field_names() {
            // MasterCertificate.ts:25-27 counts UTF-8 bytes, not characters.
            for field_name in ["n".repeat(51), "é".repeat(26)] {
                assert_wallet_error(
                    &field_name,
                    keyring_for_field_name(&field_name),
                    FIELD_NAME_ERROR,
                );
            }
        }

        #[test]
        fn test_create_keyring_rejects_unsafe_field_names() {
            // SafeRecord.ts:2-3 rejects these exact names, without a character allowlist.
            for field_name in ["__proto__", "constructor", "prototype"] {
                assert_wallet_error(
                    field_name,
                    keyring_for_field_name(field_name),
                    FIELD_NAME_ERROR,
                );
            }
        }

        #[test]
        fn test_create_keyring_accepts_valid_field_names() {
            for field_name in [
                "n".to_string(),
                "n".repeat(50),
                "é".repeat(25),
                "名前 / public.email-✓".to_string(),
                "__proto__.safe".to_string(),
                "Constructor".to_string(),
                "prototype.value".to_string(),
            ] {
                let keyring = keyring_for_field_name(&field_name).unwrap();
                assert_eq!(keyring.len(), 1, "{field_name}");
                assert!(keyring.contains_key(&field_name), "{field_name}");
            }
        }

        #[test]
        fn test_create_keyring_invalid_missing_field_uses_name_gate() {
            let subject_wallet = ProtoWallet::new(Some(PrivateKey::random()));
            let public_key = PrivateKey::random().public_key();
            let result = create_keyring_for_verifier(
                &subject_wallet,
                &public_key,
                &public_key,
                &IndexMap::new(),
                &["__proto__".to_string()],
                &IndexMap::from([("__proto__".to_string(), "unused".to_string())]),
                &BASE64.encode([14; 32]),
                Some("certificate.test"),
            );
            assert_wallet_error("invalid absent name", result, FIELD_NAME_ERROR);
        }

        #[test]
        fn test_create_keyring_empty_master_keyring_fails() {
            let subject_key = PrivateKey::random();
            let certifier_key = PrivateKey::random();
            let verifier_key = PrivateKey::random();
            let subject_wallet = ProtoWallet::new(Some(subject_key));

            let fields: IndexMap<String, String> =
                IndexMap::from([("name".to_string(), BASE64.encode("encrypted_name"))]);
            let master_keyring: IndexMap<String, String> = IndexMap::new(); // Empty
            let fields_to_reveal = vec!["name".to_string()];

            let result = create_keyring_for_verifier(
                &subject_wallet,
                &certifier_key.public_key(),
                &verifier_key.public_key(),
                &fields,
                &fields_to_reveal,
                &master_keyring,
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", // 32-byte serial
                Some("test.app.com"),
            );

            assert_field_recovery_error("empty master keyring", result);
        }

        #[test]
        fn test_create_keyring_field_not_in_certificate_fails() {
            let subject_key = PrivateKey::random();
            let certifier_key = PrivateKey::random();
            let verifier_key = PrivateKey::random();
            let subject_wallet = ProtoWallet::new(Some(subject_key));

            let fields: IndexMap<String, String> =
                IndexMap::from([("name".to_string(), BASE64.encode("encrypted_name"))]);
            let master_keyring: IndexMap<String, String> = IndexMap::from([
                ("name".to_string(), BASE64.encode("encrypted_key")),
                ("email".to_string(), BASE64.encode("encrypted_key2")),
            ]);
            // Request a field that doesn't exist in certificate
            let fields_to_reveal = vec!["nonexistent".to_string()];

            let result = create_keyring_for_verifier(
                &subject_wallet,
                &certifier_key.public_key(),
                &verifier_key.public_key(),
                &fields,
                &fields_to_reveal,
                &master_keyring,
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                Some("test.app.com"),
            );

            assert_wallet_error(
                "missing certificate field",
                result,
                "Fields to reveal must be a subset of the certificate fields. Missing the \"nonexistent\" field.",
            );
        }

        #[test]
        fn test_create_keyring_field_not_in_master_keyring_fails() {
            let subject_key = PrivateKey::random();
            let certifier_key = PrivateKey::random();
            let verifier_key = PrivateKey::random();
            let subject_wallet = ProtoWallet::new(Some(subject_key));

            let fields: IndexMap<String, String> = IndexMap::from([
                ("name".to_string(), BASE64.encode("encrypted_name")),
                ("email".to_string(), BASE64.encode("encrypted_email")),
            ]);
            // Master keyring missing 'email' key
            let master_keyring: IndexMap<String, String> =
                IndexMap::from([("name".to_string(), BASE64.encode("encrypted_key"))]);
            let fields_to_reveal = vec!["email".to_string()];

            let result = create_keyring_for_verifier(
                &subject_wallet,
                &certifier_key.public_key(),
                &verifier_key.public_key(),
                &fields,
                &fields_to_reveal,
                &master_keyring,
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                Some("test.app.com"),
            );

            assert_field_recovery_error("missing master entry", result);
        }

        #[test]
        fn test_create_keyring_invalid_base64_master_key_fails() {
            let subject_key = PrivateKey::random();
            let certifier_key = PrivateKey::random();
            let verifier_key = PrivateKey::random();
            let subject_wallet = ProtoWallet::new(Some(subject_key));

            let fields: IndexMap<String, String> =
                IndexMap::from([("name".to_string(), BASE64.encode("encrypted_name"))]);
            // Invalid base64
            let master_keyring: IndexMap<String, String> =
                IndexMap::from([("name".to_string(), "not-valid-base64!!!".to_string())]);
            let fields_to_reveal = vec!["name".to_string()];

            assert_wallet_error(
                "non-base64 master entry",
                create_keyring_for_verifier(
                    &subject_wallet,
                    &certifier_key.public_key(),
                    &verifier_key.public_key(),
                    &fields,
                    &fields_to_reveal,
                    &master_keyring,
                    "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                    Some("test.app.com"),
                ),
                "Master certificate keyring field name must use canonical base64 encoding",
            );
        }

        mod preloop_gate {
            use super::*;

            fn invalid_field_names() -> [String; 6] {
                [
                    String::new(),
                    "n".repeat(51),
                    "é".repeat(26),
                    "__proto__".to_string(),
                    "constructor".to_string(),
                    "prototype".to_string(),
                ]
            }

            struct Request {
                fields: IndexMap<String, String>,
                reveal: Vec<String>,
                master: IndexMap<String, String>,
                serial: String,
            }

            impl Request {
                fn new() -> Self {
                    Self {
                        // Canonical but not ciphertext: the gate must precede recovery.
                        fields: IndexMap::from([("name".to_string(), "YQ==".to_string())]),
                        reveal: vec!["name".to_string()],
                        master: IndexMap::from([("name".to_string(), "Yg==".to_string())]),
                        serial: BASE64.encode([32; 32]),
                    }
                }

                fn valid() -> Self {
                    use bsv_rs::primitives::SymmetricKey;
                    use bsv_rs::wallet::EncryptArgs;

                    let key = PrivateKey::from_hex(&format!("{:064x}", 31)).unwrap();
                    let public_key = key.public_key();
                    let wallet = ProtoWallet::new(Some(key));
                    let field_key = SymmetricKey::from_bytes(&[34; 32]).unwrap();
                    let protocol = Protocol::new(
                        SecurityLevel::Counterparty,
                        CERTIFICATE_FIELD_ENCRYPTION_PROTOCOL,
                    );
                    let wrapped = wallet
                        .encrypt(EncryptArgs {
                            plaintext: field_key.as_bytes().to_vec(),
                            protocol_id: protocol,
                            key_id: "name".to_string(),
                            counterparty: Some(Counterparty::Other(public_key)),
                            ..Default::default()
                        })
                        .unwrap();
                    let mut request = Self::new();
                    request.fields.insert(
                        "name".to_string(),
                        BASE64.encode(field_key.encrypt(b"serial witness").unwrap()),
                    );
                    request
                        .master
                        .insert("name".to_string(), BASE64.encode(wrapped.ciphertext));
                    request
                }

                fn create(&self) -> bsv_rs::Result<IndexMap<String, String>> {
                    let key = PrivateKey::from_hex(&format!("{:064x}", 31)).unwrap();
                    let public_key = key.public_key();
                    create_keyring_for_verifier(
                        &ProtoWallet::new(Some(key)),
                        &public_key,
                        &public_key,
                        &self.fields,
                        &self.reveal,
                        &self.master,
                        &self.serial,
                        Some("certificate.test"),
                    )
                }

                #[cfg(feature = "sqlite")]
                async fn prove(&self) -> bsv_rs::Result<ProveCertificateResult> {
                    let key = PrivateKey::from_hex(&format!("{:064x}", 31)).unwrap();
                    let public_key = key.public_key().to_hex();
                    self.prove_with(Some(&public_key), &public_key, &public_key)
                        .await
                }

                /// Proves as the subject of key 31 against a store holding
                /// this certificate under `stored_certifier`, or none.
                #[cfg(feature = "sqlite")]
                async fn prove_with(
                    &self,
                    stored_certifier: Option<&str>,
                    certifier: &str,
                    verifier: &str,
                ) -> bsv_rs::Result<ProveCertificateResult> {
                    self.prove_with_args(stored_certifier, certifier, verifier, |_| {})
                        .await
                }

                #[cfg(feature = "sqlite")]
                async fn prove_with_args(
                    &self,
                    stored_certifier: Option<&str>,
                    certifier: &str,
                    verifier: &str,
                    mutate: impl FnOnce(&mut ProveCertificateArgs),
                ) -> bsv_rs::Result<ProveCertificateResult> {
                    use crate::services::mock::MockWalletServices;
                    use crate::storage::WalletStorageWriter;

                    let key = PrivateKey::from_hex(&format!("{:064x}", 31)).unwrap();
                    let public_key = key.public_key().to_hex();
                    let storage = crate::StorageSqlx::in_memory().await.unwrap();
                    storage.migrate("preloop-gate", &public_key).await.unwrap();
                    storage.make_available().await.unwrap();
                    let wallet = Wallet::new(Some(key), storage, MockWalletServices::new())
                        .await
                        .unwrap();
                    let certificate = WalletCertificate {
                        certificate_type: BASE64.encode([33; 32]),
                        serial_number: self.serial.clone(),
                        subject: public_key.clone(),
                        certifier: certifier.to_string(),
                        // Hex letters, so a case-normalized argument is observable.
                        revocation_outpoint: format!("{}.0", "ab".repeat(32)),
                        // Canonical DER with in-range scalars; this door does not
                        // verify the certificate's signature cryptographically.
                        signature: "300602010a02010b".to_string(),
                        fields: self.fields.clone().into_iter().collect(),
                    };
                    let auth = wallet.auth();
                    let now = Utc::now();
                    let stored = TableCertificate {
                        certificate_id: 0,
                        user_id: auth.user_id.unwrap(),
                        cert_type: certificate.certificate_type.clone(),
                        serial_number: certificate.serial_number.clone(),
                        subject: certificate.subject.clone(),
                        certifier: stored_certifier.unwrap_or_default().to_string(),
                        verifier: None,
                        revocation_outpoint: certificate.revocation_outpoint.clone(),
                        signature: certificate.signature.clone(),
                        created_at: now,
                        updated_at: now,
                    };
                    let fields = self
                        .fields
                        .iter()
                        .map(|(name, value)| TableCertificateField {
                            certificate_field_id: 0,
                            certificate_id: 0,
                            user_id: stored.user_id,
                            field_name: name.clone(),
                            field_value: value.clone(),
                            master_key: self.master.get(name).cloned().unwrap_or_default(),
                            created_at: now,
                            updated_at: now,
                        })
                        .collect();
                    if stored_certifier.is_some() {
                        wallet
                            .storage()
                            .insert_certificate_with_fields(&auth, stored, fields)
                            .await
                            .unwrap();
                    }
                    let mut args = ProveCertificateArgs {
                        certificate,
                        fields_to_reveal: self.reveal.clone(),
                        verifier: verifier.to_string(),
                        privileged: None,
                        privileged_reason: None,
                    };
                    // Mutate only the request, preserving the stored certificate.
                    mutate(&mut args);
                    wallet
                        .prove_certificate(args, Some("certificate.test"))
                        .await
                }

                #[cfg(feature = "sqlite")]
                async fn assert_gate_error(&self, expected: &str) {
                    assert_wallet_error("create_keyring_for_verifier", self.create(), expected);
                    assert_wallet_error("prove_certificate", self.prove().await, expected);
                }

                #[cfg(feature = "sqlite")]
                async fn assert_gate_errors(&self, helper_error: &str, argument_error: &str) {
                    let direct = self.create();
                    let door = self.prove().await;
                    assert_wallet_error("create_keyring_for_verifier", direct, helper_error);
                    assert_argument_refusal("prove_certificate", door, argument_error);
                }
            }

            fn noncanonical_serials() -> Vec<String> {
                let canonical = BASE64.encode([0; 32]);
                vec![
                    "!".to_string(),
                    canonical.trim_end_matches('=').to_string(),
                    format!("{canonical}="),
                    format!("{canonical}\n"),
                    format!(" {canonical}"),
                    format!("{}B=", "A".repeat(42)), // Nonzero unused padding bits.
                    BASE64.encode([255; 32]).replace('/', "_"),
                ]
            }

            #[test]
            fn test_create_keyring_serial_noncanonical() {
                for serial in noncanonical_serials() {
                    let mut request = Request::valid();
                    request.serial = serial;
                    assert_wallet_error(
                        &request.serial,
                        request.create(),
                        "Certificate serial number must use canonical base64 encoding",
                    );
                }
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_prove_certificate_serial_noncanonical() {
                let encoding_error = "Validation error: The certificate.serialNumber parameter must be valid base64 string";
                // Trimming changes the lookup argument. Nonzero pad bits still
                // pass the argument validator and reach the helper's gate.
                let errors = [
                    (encoding_error, true),
                    (encoding_error, true),
                    (encoding_error, true),
                    ("Certificate not found with the provided arguments", true),
                    ("Certificate not found with the provided arguments", true),
                    (
                        "Certificate serial number must use canonical base64 encoding",
                        false,
                    ),
                    (encoding_error, true),
                ];
                for (serial, (expected, invalid_argument)) in
                    noncanonical_serials().into_iter().zip(errors)
                {
                    let mut request = Request::valid();
                    request.serial = serial;
                    let result = request.prove().await;
                    if invalid_argument {
                        assert_argument_refusal(&request.serial, result, expected);
                    } else {
                        assert_wallet_error(&request.serial, result, expected);
                    }
                }
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_serial_length() {
                for length in [0, 1, 31, 33] {
                    let mut request = Request::valid();
                    request.serial = BASE64.encode(vec![32; length]);
                    let expected = if length == 0 || length > 32 {
                        "Certificate serial number is empty, oversized, or non-canonical"
                    } else {
                        "Certificate serial number must encode exactly 32 bytes"
                    };
                    let rule = match length {
                        0 => "valid base64 string",
                        1 | 31 => "at least 32 bytes",
                        _ => "no more than 32 bytes",
                    };
                    request
                        .assert_gate_errors(expected, &format!(
                            "Validation error: The certificate.serialNumber parameter must be {rule}"
                        ))
                        .await;
                }
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_serial_before_subset_and_recovery() {
                let mut request = Request::new();
                request.serial = "!".to_string();
                let expected = "Certificate serial number must use canonical base64 encoding";
                let argument_error = "Validation error: The certificate.serialNumber parameter must be valid base64 string";
                request.assert_gate_errors(expected, argument_error).await;
                request.reveal = vec!["missing".to_string()];
                request.assert_gate_errors(expected, argument_error).await;
                request.reveal.clear();
                request.fields.clear();
                request.master.clear();
                assert_wallet_error("empty maps", request.create(), expected);
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_serial_after_map_values() {
                let mut request = Request::new();
                request.serial = "!".to_string();
                request.fields.insert("name".to_string(), "!".to_string());
                request
                    .assert_gate_errors(
                        "Certificate field name must use canonical base64 encoding",
                        "Validation error: The certificate.serialNumber parameter must be valid base64 string",
                    )
                    .await;
                request
                    .fields
                    .insert("name".to_string(), "YQ==".to_string());
                request.master.insert("name".to_string(), "!".to_string());
                request
                    .assert_gate_errors(
                        "Master certificate keyring field name must use canonical base64 encoding",
                        "Validation error: The certificate.serialNumber parameter must be valid base64 string",
                    )
                    .await;
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_serial_accepts_32_bytes() {
                for byte in [0, 32, 255] {
                    let mut request = Request::valid();
                    request.serial = BASE64.encode([byte; 32]);
                    assert_eq!(request.create().unwrap().len(), 1);
                    assert_eq!(request.prove().await.unwrap().keyring_for_verifier.len(), 1);
                }
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_prove_certificate_empty_request_reveals_nothing() {
                let mut request = Request::valid();
                let disclosed = request.prove().await.unwrap().keyring_for_verifier;
                assert!(disclosed.contains_key("name"));
                request.reveal.clear();
                assert!(request.create().unwrap().is_empty());
                let empty = request.prove().await.unwrap().keyring_for_verifier;
                assert!(
                    empty.is_empty(),
                    "empty request disclosed fields: {empty:?}"
                );
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_prove_certificate_empty_request_skips_recovery() {
                // These values pass the Base64 gate but cannot be decrypted.
                let mut request = Request::new();
                request.reveal.clear();
                assert!(request.create().unwrap().is_empty());
                let result = request.prove().await.unwrap();
                assert!(result.keyring_for_verifier.is_empty());
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_prove_certificate_empty_request_validates_inputs() {
                let mut request = Request::new();
                request.reveal.clear();
                request.serial = "!".to_string();
                request
                    .assert_gate_errors(
                        "Certificate serial number must use canonical base64 encoding",
                        "Validation error: The certificate.serialNumber parameter must be valid base64 string",
                    )
                    .await;
                request.serial = BASE64.encode([32; 32]);
                request.fields.insert("name".to_string(), "!".to_string());
                request
                    .assert_gate_error("Certificate field name must use canonical base64 encoding")
                    .await;
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_preloop_overlong_requested_name() {
                for name in ["n".repeat(51), "é".repeat(26)] {
                    let mut request = Request::new();
                    request.reveal = vec![name.clone()];
                    assert_wallet_error("helper name", request.create(), FIELD_NAME_ERROR);
                    assert_argument_refusal(
                        "argument name",
                        request.prove().await,
                        &format!("Validation error: The fieldsToReveal {name} parameter must be no more than 50 length."),
                    );
                }
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_preloop_reserved_requested_name() {
                for name in ["__proto__", "constructor", "prototype"] {
                    let mut request = Request::new();
                    request.reveal = vec![name.to_string()];
                    request.assert_gate_error(FIELD_NAME_ERROR).await;
                }
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_preloop_empty_requested_name() {
                let mut request = Request::new();
                request.reveal = vec![String::new()];
                request
                    .assert_gate_errors(
                        FIELD_NAME_ERROR,
                        "Validation error: The fieldsToReveal  parameter must be at least 1 length.",
                    )
                    .await;
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_preloop_duplicate_requested_name() {
                let mut request = Request::new();
                request.reveal.push("name".to_string());
                // #270: the door refuses at validationHelpers.ts:1516-1518, ahead of the helper.
                request
                    .assert_gate_errors(
                        "fieldsToReveal contains duplicate field: name",
                        "Validation error: The fieldsToReveal parameter must be unique field names",
                    )
                    .await;
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_preloop_invalid_field_key() {
                // #291: the prove door refuses the argument's map ahead of the
                // helper (validationHelpers.ts:1478-1480); the helper keeps its text.
                for name in invalid_field_names() {
                    let door = match name.as_str() {
                        "" => "The field name parameter must be at least 1 length.",
                        "__proto__" | "constructor" | "prototype" => {
                            "The fields parameter must be an object with safe string keys"
                        }
                        _ => "The field name parameter must be no more than 50 length.",
                    };
                    let mut request = Request::new();
                    request.fields.insert(name, "YQ==".to_string());
                    request
                        .assert_gate_errors(FIELD_NAME_ERROR, &format!("Validation error: {door}"))
                        .await;
                }
            }

            #[test]
            fn test_create_keyring_preloop_invalid_master_key() {
                // SQL has no master-only rows; exercise the helper's separate map.
                for name in invalid_field_names() {
                    let mut request = Request::new();
                    request.reveal.clear();
                    request.master.insert(name, "YQ==".to_string());
                    assert_wallet_error("master key name", request.create(), FIELD_NAME_ERROR);
                }
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_preloop_requested_entry_limit() {
                let mut request = Request::new();
                request.reveal = (0..101).map(|i| format!("field{i}")).collect();
                // #270: the door refuses at validationHelpers.ts:1513-1515, ahead of the helper.
                request
                    .assert_gate_errors(
                        "fieldsToReveal must be an array of at most 100 strings",
                        "Validation error: The fieldsToReveal parameter must be at most 100 fields",
                    )
                    .await;
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_preloop_field_entry_limit() {
                let mut request = Request::new();
                request
                    .fields
                    .extend((0..100).map(|i| (format!("field{i}"), "YQ==".to_string())));
                request
                    .assert_gate_error("Certificate fields cannot contain more than 100 entries")
                    .await;
            }

            #[test]
            fn test_create_keyring_preloop_master_entry_limit() {
                let mut request = Request::new();
                request.reveal.clear();
                request
                    .master
                    .extend((0..100).map(|i| (format!("field{i}"), "YQ==".to_string())));
                assert_wallet_error(
                    "master entry count",
                    request.create(),
                    "Master certificate keyring cannot contain more than 100 entries",
                );
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_preloop_noncanonical_field_value() {
                for value in ["YQ", "YR==", "YQ===", "YQ==\n", "-_8="] {
                    let mut request = Request::new();
                    request
                        .fields
                        .insert("extra".to_string(), value.to_string());
                    request
                        .assert_gate_error(
                            "Certificate field extra must use canonical base64 encoding",
                        )
                        .await;
                }
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_preloop_noncanonical_master_value() {
                for value in ["YQ", "YR==", "YQ===", "YQ==\n", "-_8="] {
                    let mut request = Request::new();
                    request
                        .fields
                        .insert("extra".to_string(), "YQ==".to_string());
                    request
                        .master
                        .insert("extra".to_string(), value.to_string());
                    request
                        .assert_gate_error("Master certificate keyring field extra must use canonical base64 encoding")
                        .await;
                }
            }

            #[cfg(feature = "sqlite")]
            #[tokio::test]
            async fn test_create_keyring_preloop_empty_field_value() {
                // :351-356/:70-71 reject empty values before the :375 subset arm.
                for name in ["name", "extra"] {
                    let mut request = Request::new();
                    request.fields.insert(name.to_string(), String::new());
                    request
                        .assert_gate_error(&format!(
                            "Certificate field {name} is empty, oversized, or non-canonical"
                        ))
                        .await;
                }
            }

            #[test]
            fn test_create_keyring_preloop_empty_master_value() {
                // SQL drops empty master entries; this helper takes the raw map.
                let mut request = Request::new();
                request.master.insert("name".to_string(), String::new());
                assert_wallet_error(
                    "empty master value",
                    request.create(),
                    "Master certificate keyring field name is empty, oversized, or non-canonical",
                );
            }

            #[test]
            fn test_create_keyring_preloop_order() {
                let mut request = Request::new();
                request.fields.insert("name".to_string(), "!".to_string());
                request
                    .master
                    .insert("prototype".to_string(), "!".to_string());
                assert_wallet_error(
                    "map keys precede values",
                    request.create(),
                    FIELD_NAME_ERROR,
                );
                request.reveal.push("name".to_string());
                assert_wallet_error(
                    "requests precede maps",
                    request.create(),
                    "fieldsToReveal contains duplicate field: name",
                );
                request.reveal = vec![String::new()];
                request.master.clear();
                assert_wallet_error(
                    "names precede empty master recovery",
                    request.create(),
                    FIELD_NAME_ERROR,
                );
            }

            #[test]
            fn test_create_keyring_preloop_accepts_limits_and_empty_request() {
                let mut request = Request::new();
                request.fields = (0..100)
                    .map(|i| (format!("field{i}"), "YQ==".to_string()))
                    .collect();
                request.master = request.fields.clone();
                request.reveal.clear();
                assert!(request.create().unwrap().is_empty());
                request.reveal = request.fields.keys().cloned().collect();
                assert_field_recovery_error("100 requested names pass the gate", request.create());
                request.reveal.clear();
                request.fields.clear();
                request.master.clear();
                assert!(request.create().unwrap().is_empty());
            }

            // #249: the verifier and the certifier are argument checks at
            // ts-stack@edf6e03 validationHelpers.ts:1490-1493,1509, before the
            // lookup at proveCertificate.ts:28, so no stored row changes the text.
            #[cfg(feature = "sqlite")]
            mod key_gate {
                use super::*;

                const NOT_FOUND: &str = "Certificate not found with the provided arguments";

                fn key(scalar: u64) -> String {
                    PrivateKey::from_hex(&format!("{scalar:064x}"))
                        .unwrap()
                        .public_key()
                        .to_hex()
                }

                // Each bad key with the end of its text (validationHelpers.ts:185-191,522-534).
                fn bad_keys() -> Vec<(String, &'static str)> {
                    let uncompressed = PrivateKey::from_hex(&format!("{:064x}", 7))
                        .unwrap()
                        .public_key()
                        .to_uncompressed();
                    vec![
                        ("abc".to_string(), "even length, not 3."),
                        (String::new(), "hexadecimal string."),
                        ("zz".repeat(33), "hexadecimal string."),
                        ("02ab".to_string(), "at least 66 length."),
                        (hex::encode(uncompressed), "no more than 66 length."),
                        (
                            format!("04{}", "11".repeat(32)),
                            "a valid compressed secp256k1 public key",
                        ),
                        (
                            format!("02{}", "ff".repeat(32)),
                            "a valid compressed secp256k1 public key",
                        ),
                    ]
                }

                fn refusal(parameter: &str, must_be: &str) -> String {
                    format!("Validation error: The {parameter} parameter must be {must_be}")
                }

                async fn prove(
                    stored_certifier: Option<&str>,
                    certifier: &str,
                    verifier: &str,
                    reveal: &[&str],
                ) -> bsv_rs::Result<ProveCertificateResult> {
                    let mut request = Request::new();
                    request.reveal = reveal.iter().map(|name| name.to_string()).collect();
                    request
                        .prove_with(stored_certifier, certifier, verifier)
                        .await
                }

                /// Proves each bad key as `parameter`, the other key valid, with
                /// a certificate stored under the request's certifier or none.
                async fn assert_bad_keys(parameter: &str, stored: bool, reveal: &[&str]) {
                    let good = key(5);
                    for (bad, must_be) in bad_keys() {
                        let (certifier, verifier) = if parameter == "verifier" {
                            (good.as_str(), bad.as_str())
                        } else {
                            (bad.as_str(), good.as_str())
                        };
                        let stored_certifier = stored.then_some(certifier);
                        let result = prove(stored_certifier, certifier, verifier, reveal).await;
                        assert_argument_refusal(
                            &format!("{parameter} {bad:?}, stored {stored}, reveal {reveal:?}"),
                            result,
                            &refusal(parameter, must_be),
                        );
                    }
                }

                // An empty store: the lookup would refuse as not found.
                #[tokio::test]
                async fn test_prove_certificate_bad_verifier_refuses_before_lookup() {
                    assert_bad_keys("verifier", false, &["name"]).await;
                }

                #[tokio::test]
                async fn test_prove_certificate_bad_certifier_refuses_before_lookup() {
                    assert_bad_keys("certificate.certifier", false, &["name"]).await;
                }

                // A matching row: the empty request reaches no field loop.
                #[tokio::test]
                async fn test_prove_certificate_empty_request_bad_verifier() {
                    assert_bad_keys("verifier", true, &[]).await;
                }

                #[tokio::test]
                async fn test_prove_certificate_empty_request_bad_certifier() {
                    assert_bad_keys("certificate.certifier", true, &[]).await;
                }

                #[tokio::test]
                async fn test_prove_certificate_certifier_before_verifier() {
                    // certificate.certifier at 1490-1493 precedes verifier at 1509.
                    let result = prove(None, "abc", "zz", &["name"]).await;
                    assert_argument_refusal(
                        "both bad",
                        result,
                        &refusal("certificate.certifier", "even length, not 3."),
                    );
                }

                // #260: the same argument refusals with no matching row and
                // with a stored row, ahead of the helper and its distinct texts.
                mod arg_gate {
                    use super::*;

                    async fn prove_args(
                        stored: bool,
                        mutate: impl FnOnce(&mut ProveCertificateArgs),
                    ) -> bsv_rs::Result<ProveCertificateResult> {
                        let mut request = Request::new();
                        request.reveal.clear();
                        let public_key = key(31);
                        request
                            .prove_with_args(
                                stored.then_some(public_key.as_str()),
                                &public_key,
                                &public_key,
                                mutate,
                            )
                            .await
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_bad_subject_before_lookup() {
                        for stored in [false, true] {
                            for (bad, rule) in bad_keys() {
                                let result = prove_args(stored, |args| {
                                    args.certificate.subject = bad;
                                })
                                .await;
                                assert_argument_refusal(
                                    "subject before lookup",
                                    result,
                                    &refusal("certificate.subject", rule),
                                );
                            }
                        }
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_bad_signature_before_lookup() {
                        let signatures = [
                            ("", "hexadecimal string."),
                            ("abc", "even length, not 3."),
                            ("zz", "hexadecimal string."),
                            ("00", "a canonical DER-encoded ECDSA signature"),
                            (
                                "3006020100020101",
                                "a canonical DER-encoded ECDSA signature",
                            ),
                            (
                                "3006020180020101",
                                "a canonical DER-encoded ECDSA signature",
                            ),
                            (
                                "300702020001020101",
                                "a canonical DER-encoded ECDSA signature",
                            ),
                            (
                                "300602010102010100",
                                "a canonical DER-encoded ECDSA signature",
                            ),
                            ("30050201010200", "a canonical DER-encoded ECDSA signature"),
                        ];
                        for stored in [false, true] {
                            for (signature, rule) in signatures {
                                let result = prove_args(stored, |args| {
                                    args.certificate.signature = signature.to_string();
                                })
                                .await;
                                assert_argument_refusal(
                                    signature,
                                    result,
                                    &refusal("certificate.signature", rule),
                                );
                            }
                        }
                        // The reference also rejects scalars at the curve order.
                        for signature in [
                            format!(
                                "3026022100{}020101",
                                "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141"
                            ),
                            format!(
                                "3026020101022100{}",
                                "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141"
                            ),
                        ] {
                            let result = prove_args(false, |args| {
                                args.certificate.signature = signature;
                            })
                            .await;
                            assert_argument_refusal(
                                "scalar at curve order",
                                result,
                                &refusal(
                                    "certificate.signature",
                                    "a canonical DER-encoded ECDSA signature",
                                ),
                            );
                        }
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_field_name_before_lookup() {
                        for stored in [false, true] {
                            for name in [String::new(), "n".repeat(51), "é".repeat(26)] {
                                let rule = if name.is_empty() {
                                    "at least 1 length."
                                } else {
                                    "no more than 50 length."
                                };
                                let result = prove_args(stored, |args| {
                                    args.fields_to_reveal = vec![name.clone()];
                                })
                                .await;
                                assert_argument_refusal(
                                    "field name before lookup",
                                    result,
                                    &refusal(&format!("fieldsToReveal {name}"), rule),
                                );
                            }
                        }
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_field_name_before_verifier() {
                        for name in [String::new(), "n".repeat(51)] {
                            let rule = if name.is_empty() {
                                "at least 1 length."
                            } else {
                                "no more than 50 length."
                            };
                            let result = prove_args(false, |args| {
                                args.fields_to_reveal = vec![name.clone()];
                                args.verifier = "abc".to_string();
                            })
                            .await;
                            assert_argument_refusal(
                                "field name before bad verifier",
                                result,
                                &refusal(&format!("fieldsToReveal {name}"), rule),
                            );
                        }
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_type_and_serial_before_lookup() {
                        for parameter in ["certificate.type", "certificate.serialNumber"] {
                            for (value, rule) in [
                                ("!".to_string(), "valid base64 string"),
                                (String::new(), "valid base64 string"),
                                ("A".to_string(), "valid base64 string"),
                                (BASE64.encode([1; 31]), "at least 32 bytes"),
                                (BASE64.encode([1; 33]), "no more than 32 bytes"),
                            ] {
                                let result = prove_args(false, |args| {
                                    if parameter == "certificate.type" {
                                        args.certificate.certificate_type = value;
                                    } else {
                                        args.certificate.serial_number = value;
                                    }
                                })
                                .await;
                                assert_argument_refusal(
                                    parameter,
                                    result,
                                    &refusal(parameter, rule),
                                );
                            }
                        }
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_argument_order() {
                        for stage in 0..5 {
                            let result = prove_args(false, |args| {
                                if stage == 0 {
                                    args.certificate.certificate_type = "!".to_string();
                                }
                                if stage <= 1 {
                                    args.certificate.serial_number = "!".to_string();
                                }
                                if stage <= 2 {
                                    args.certificate.certifier = "abc".to_string();
                                }
                                if stage <= 3 {
                                    args.certificate.subject = "abc".to_string();
                                }
                                args.certificate.signature = "zz".to_string();
                                args.fields_to_reveal = vec![String::new()];
                                args.verifier = "abc".to_string();
                            })
                            .await;
                            let (parameter, rule) = [
                                ("certificate.type", "valid base64 string"),
                                ("certificate.serialNumber", "valid base64 string"),
                                ("certificate.certifier", "even length, not 3."),
                                ("certificate.subject", "even length, not 3."),
                                ("certificate.signature", "hexadecimal string."),
                            ][stage];
                            assert_argument_refusal(
                                "argument order",
                                result,
                                &refusal(parameter, rule),
                            );
                        }
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_normalized_args_match_row() {
                        let result = prove_args(true, |args| {
                            args.certificate.subject =
                                format!("\u{feff}{} ", key(31).to_uppercase());
                            args.certificate.signature =
                                format!(" {}\u{feff}", args.certificate.signature.to_uppercase());
                            args.certificate.certificate_type =
                                format!(" {} ", args.certificate.certificate_type);
                            args.certificate.serial_number =
                                format!(" {}\n", args.certificate.serial_number);
                        })
                        .await
                        .unwrap();
                        assert!(result.keyring_for_verifier.is_empty());
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_valid_arg_boundaries() {
                        for name in [
                            "n".to_string(),
                            "n".repeat(50),
                            "é".repeat(25),
                            " ".to_string(),
                        ] {
                            let result = prove_args(false, |args| {
                                args.fields_to_reveal = vec![name];
                                // High S is canonical DER in the reference, with no low-S gate.
                                args.certificate.signature = format!("3026020101022100{}", "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364140");
                            })
                            .await;
                            assert_argument_refusal(
                                "valid arguments reach lookup",
                                result,
                                NOT_FOUND,
                            );
                        }
                        // Reserved names pass the argument length check, then the
                        // verifier check. The helper retains its safe-name gate.
                        let result = prove_args(false, |args| {
                            args.fields_to_reveal = vec!["prototype".to_string()];
                            args.verifier = "abc".to_string();
                        })
                        .await;
                        assert_argument_refusal(
                            "reserved name",
                            result,
                            &refusal("verifier", "even length, not 3."),
                        );
                    }

                    // #270: validateOptionalOutpointString at 1498-1501 (its
                    // validator at 1083-1116), privilegedReason at 1477 (207-222)
                    // and the post-vargs fieldsToReveal count and uniqueness at
                    // 1513-1518.
                    const OUTPOINT: &str = "certificate.revocationOutpoint";
                    const OUTPOINT_SHAPE: &str =
                        "a 32-byte txid and canonical numeric output index joined with '.'";

                    fn names(count: usize) -> Vec<String> {
                        (0..count).map(|index| format!("f{index}")).collect()
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_bad_revocation_outpoint_before_lookup() {
                        let txid = "ab".repeat(32);
                        let vout = format!("{OUTPOINT} vout");
                        let cases = [
                            (String::new(), OUTPOINT, OUTPOINT_SHAPE),
                            ("abc.0".to_string(), OUTPOINT, OUTPOINT_SHAPE),
                            (txid.clone(), OUTPOINT, OUTPOINT_SHAPE),
                            (format!("{txid}."), OUTPOINT, OUTPOINT_SHAPE),
                            (format!("{txid}.01"), OUTPOINT, OUTPOINT_SHAPE),
                            (format!("{txid}.-1"), OUTPOINT, OUTPOINT_SHAPE),
                            (format!("{txid}.0.0"), OUTPOINT, OUTPOINT_SHAPE),
                            (format!("{txid}.0\n"), OUTPOINT, OUTPOINT_SHAPE),
                            (format!(" {txid}.0"), OUTPOINT, OUTPOINT_SHAPE),
                            (format!("{txid}.\u{0663}"), OUTPOINT, OUTPOINT_SHAPE),
                            (format!("{}.0", "zz".repeat(32)), OUTPOINT, OUTPOINT_SHAPE),
                            (format!("{}.0", "ab".repeat(33)), OUTPOINT, OUTPOINT_SHAPE),
                            (
                                format!("{txid}.4294967296"),
                                vout.as_str(),
                                "no more than 4294967295 length.",
                            ),
                            (
                                format!("{txid}.9007199254740991"),
                                vout.as_str(),
                                "no more than 4294967295 length.",
                            ),
                            (
                                format!("{txid}.9007199254740992"),
                                vout.as_str(),
                                "a safe integer",
                            ),
                            (
                                format!("{txid}.{}", "9".repeat(400)),
                                vout.as_str(),
                                "a safe integer",
                            ),
                        ];
                        for stored in [false, true] {
                            for (outpoint, parameter, rule) in &cases {
                                let result = prove_args(stored, |args| {
                                    args.certificate.revocation_outpoint = outpoint.clone();
                                })
                                .await;
                                assert_argument_refusal(
                                    outpoint,
                                    result,
                                    &refusal(parameter, rule),
                                );
                            }
                        }
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_outpoint_between_subject_and_signature() {
                        // certificate.subject at 1494-1497 precedes the outpoint.
                        let result = prove_args(false, |args| {
                            args.certificate.subject = "abc".to_string();
                            args.certificate.revocation_outpoint = "abc.0".to_string();
                            args.certificate.signature = "zz".to_string();
                        })
                        .await;
                        assert_argument_refusal(
                            "subject before outpoint",
                            result,
                            &refusal("certificate.subject", "even length, not 3."),
                        );
                        // The outpoint at 1498-1501 precedes certificate.signature at 1502-1505.
                        let result = prove_args(false, |args| {
                            args.certificate.revocation_outpoint = "abc.0".to_string();
                            args.certificate.signature = "zz".to_string();
                        })
                        .await;
                        assert_argument_refusal(
                            "outpoint before signature",
                            result,
                            &refusal(OUTPOINT, OUTPOINT_SHAPE),
                        );
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_valid_outpoint_args() {
                        // The normalized outpoint (a lowercase txid) is the one
                        // the lookup matches, as vargs feed proveCertificate.ts:18.
                        let result = prove_args(true, |args| {
                            args.certificate.revocation_outpoint =
                                args.certificate.revocation_outpoint.to_uppercase();
                        })
                        .await
                        .unwrap();
                        assert!(result.keyring_for_verifier.is_empty());
                        let result = prove_args(false, |args| {
                            args.certificate.revocation_outpoint =
                                format!("{}.4294967295", "AB".repeat(32));
                        })
                        .await;
                        assert_argument_refusal("largest vout reaches lookup", result, NOT_FOUND);
                    }

                    // #291: a direct acquire normalizes the outpoint as
                    // validationHelpers.ts:1435 does (1099-1116, the txid
                    // lowercased at 533), so the row it stores is the one a
                    // normalized prove argument (proveCertificate.ts:18) finds.
                    #[tokio::test]
                    async fn test_direct_acquire_uppercase_outpoint_proves() {
                        use crate::services::mock::MockWalletServices;
                        use crate::storage::WalletStorageWriter;

                        let key31 = PrivateKey::from_hex(&format!("{:064x}", 31)).unwrap();
                        let storage = crate::StorageSqlx::in_memory().await.unwrap();
                        storage.migrate("acquire-outpoint", &key(31)).await.unwrap();
                        storage.make_available().await.unwrap();
                        let wallet = Wallet::new(Some(key31), storage, MockWalletServices::new())
                            .await
                            .unwrap();
                        let txid = "AB".repeat(32);
                        let mut args =
                            crate::wallet::wallet::direct_acquire_tests::signed_args(&wallet).await;
                        args.revocation_outpoint = Some(format!("{txid}.0"));
                        let acquired = wallet
                            .acquire_certificate(args, Some("certificate.test"))
                            .await
                            .unwrap();
                        let lowercase = format!("{}.0", txid.to_lowercase());
                        for outpoint in [lowercase.clone(), format!("{txid}.0")] {
                            let mut certificate = acquired.clone();
                            certificate.revocation_outpoint = outpoint.clone();
                            let result = wallet
                                .prove_certificate(
                                    ProveCertificateArgs {
                                        certificate,
                                        fields_to_reveal: Vec::new(),
                                        verifier: key(5),
                                        privileged: None,
                                        privileged_reason: None,
                                    },
                                    Some("certificate.test"),
                                )
                                .await;
                            assert!(
                                result.is_ok(),
                                "prove with {outpoint} after an uppercase acquire: {result:?}"
                            );
                        }
                        // The returned certificate carries the stored value, as
                        // acquireDirectCertificate.ts:47 returns vargs'.
                        assert_eq!(acquired.revocation_outpoint, lowercase);
                    }

                    // #291: 1435 refuses a malformed outpoint with the
                    // validator's texts under the bare name, and stores nothing.
                    #[tokio::test]
                    async fn test_direct_acquire_refuses_malformed_outpoint() {
                        use crate::services::mock::MockWalletServices;
                        use crate::storage::WalletStorageWriter;
                        use bsv_rs::wallet::AcquisitionProtocol;

                        let key31 = PrivateKey::from_hex(&format!("{:064x}", 31)).unwrap();
                        let storage = crate::StorageSqlx::in_memory().await.unwrap();
                        storage.migrate("acquire-outpoint", &key(31)).await.unwrap();
                        storage.make_available().await.unwrap();
                        let wallet = Wallet::new(Some(key31), storage, MockWalletServices::new())
                            .await
                            .unwrap();
                        for (outpoint, parameter, rule) in [
                            ("abc123.0".to_string(), "revocationOutpoint", OUTPOINT_SHAPE),
                            (
                                format!("{}.01", "ab".repeat(32)),
                                "revocationOutpoint",
                                OUTPOINT_SHAPE,
                            ),
                            (
                                format!("{}.4294967296", "ab".repeat(32)),
                                "revocationOutpoint vout",
                                "no more than 4294967295 length.",
                            ),
                        ] {
                            let result = wallet
                                .acquire_certificate(
                                    AcquireCertificateArgs {
                                        certificate_type: BASE64.encode([33; 32]),
                                        certifier: key(31),
                                        acquisition_protocol: AcquisitionProtocol::Direct,
                                        fields: IndexMap::new().into_iter().collect(),
                                        serial_number: Some(BASE64.encode([32; 32])),
                                        revocation_outpoint: Some(outpoint.clone()),
                                        signature: Some("300602010a02010b".to_string()),
                                        certifier_url: None,
                                        keyring_revealer: Some(
                                            bsv_rs::wallet::KeyringRevealer::Certifier,
                                        ),
                                        keyring_for_subject: Some(
                                            IndexMap::new().into_iter().collect(),
                                        ),
                                        privileged: None,
                                        privileged_reason: None,
                                    },
                                    Some("certificate.test"),
                                )
                                .await;
                            assert_argument_refusal(&outpoint, result, &refusal(parameter, rule));
                        }
                        let stored: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM certificates")
                            .fetch_one(wallet.storage().pool())
                            .await
                            .unwrap();
                        assert_eq!(stored, 0);
                    }

                    // validateRecord's bound (validationHelpers.ts:67, 90-92)
                    // precedes its key checks (93-96) and the names (1236-1237).
                    #[tokio::test]
                    async fn test_prove_certificate_fields_record_bound() {
                        let result = prove_args(false, |args| {
                            args.certificate.fields = (0..100_001)
                                .map(|i| (format!("f{i}"), String::new()))
                                .collect();
                            args.certificate.fields.insert(String::new(), String::new());
                            args.certificate
                                .fields
                                .insert("__proto__".to_string(), String::new());
                        })
                        .await;
                        assert_argument_refusal(
                            "record bound",
                            result,
                            &refusal("fields", "an object with at most 100000 properties"),
                        );
                        let result = prove_args(false, |args| {
                            args.certificate.fields.insert(String::new(), String::new());
                            args.certificate
                                .fields
                                .insert("__proto__".to_string(), String::new());
                        })
                        .await;
                        assert_argument_refusal(
                            "safe keys before names",
                            result,
                            &refusal("fields", "an object with safe string keys"),
                        );
                    }

                    // #291: certificate.fields at validationHelpers.ts:1478-1480
                    // (validateCertificateFields at 1232-1241, validateRecord at
                    // 81-103) runs after validatePrivilege (1477) and ahead of
                    // certificate.type (1483), on the argument's map, stored row or not.
                    #[tokio::test]
                    async fn test_prove_certificate_fields_before_type() {
                        for stored in [false, true] {
                            for (name, parameter, rule) in [
                                (String::new(), "field name", "at least 1 length."),
                                ("n".repeat(51), "field name", "no more than 50 length."),
                                ("é".repeat(26), "field name", "no more than 50 length."),
                                (
                                    "__proto__".to_string(),
                                    "fields",
                                    "an object with safe string keys",
                                ),
                                (
                                    "constructor".to_string(),
                                    "fields",
                                    "an object with safe string keys",
                                ),
                                (
                                    "prototype".to_string(),
                                    "fields",
                                    "an object with safe string keys",
                                ),
                            ] {
                                let result = prove_args(stored, |args| {
                                    args.certificate
                                        .fields
                                        .insert(name.clone(), "YQ==".to_string());
                                    args.certificate.certificate_type = "!".to_string();
                                })
                                .await;
                                assert_argument_refusal(
                                    &format!("field {name:?} before type, stored {stored}"),
                                    result,
                                    &refusal(parameter, rule),
                                );
                            }
                        }
                        // validatePrivilege at 1477 precedes the fields at 1478.
                        let result = prove_args(false, |args| {
                            args.privileged = Some(true);
                            args.certificate
                                .fields
                                .insert(String::new(), "YQ==".to_string());
                        })
                        .await;
                        assert_argument_refusal(
                            "privilege before fields",
                            result,
                            &refusal("privilegedReason", "a value when 'privileged' is true"),
                        );
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_privileged_reason_length() {
                        for stored in [false, true] {
                            for (reason, rule) in [
                                (String::new(), "at least 5 length."),
                                ("abcd".to_string(), "at least 5 length."),
                                ("n".repeat(51), "no more than 50 length."),
                                ("é".repeat(26), "no more than 50 length."),
                            ] {
                                let result = prove_args(stored, |args| {
                                    args.privileged_reason = Some(reason.clone());
                                })
                                .await;
                                assert_argument_refusal(
                                    &reason,
                                    result,
                                    &refusal("privilegedReason", rule),
                                );
                            }
                        }
                        for reason in ["n".repeat(5), "n".repeat(50), "é".repeat(25)] {
                            let result = prove_args(false, |args| {
                                args.privileged_reason = Some(reason);
                            })
                            .await;
                            assert_argument_refusal(
                                "valid reason reaches lookup",
                                result,
                                NOT_FOUND,
                            );
                        }
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_privileged_reason_order() {
                        // validatePrivilege at 1477 precedes certificate.type at 1483,
                        // the certifier at 1490-1493 and the verifier at 1509.
                        for mutate in [
                            (|args: &mut ProveCertificateArgs| {
                                args.certificate.certificate_type = "zz".to_string();
                            }) as fn(&mut ProveCertificateArgs),
                            |args| args.certificate.certifier = "abc".to_string(),
                            |args| args.verifier = "abc".to_string(),
                        ] {
                            let result = prove_args(false, |args| {
                                mutate(args);
                                args.privileged_reason = Some("abcd".to_string());
                            })
                            .await;
                            assert_argument_refusal(
                                "reason before certificate arguments",
                                result,
                                &refusal("privilegedReason", "at least 5 length."),
                            );
                        }
                        // privilegedReason at 1477 precedes the count and uniqueness at 1513-1518.
                        for reveal in [names(101), vec!["a".to_string(), "a".to_string()]] {
                            let result = prove_args(false, |args| {
                                args.fields_to_reveal = reveal;
                                args.privileged_reason = Some("abcd".to_string());
                            })
                            .await;
                            assert_argument_refusal(
                                "reason before count and uniqueness",
                                result,
                                &refusal("privilegedReason", "at least 5 length."),
                            );
                        }
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_privileged_without_reason() {
                        // validatePrivilege at 218-220 refuses a privileged request
                        // with no reason before certificate.type at 1483.
                        let rule = refusal("privilegedReason", "a value when 'privileged' is true");
                        for stored in [false, true] {
                            let result = prove_args(stored, |args| {
                                args.privileged = Some(true);
                                args.privileged_reason = None;
                                args.certificate.certificate_type = "zz".to_string();
                                args.verifier = "abc".to_string();
                            })
                            .await;
                            assert_argument_refusal("privileged without reason", result, &rule);
                        }
                        // The length rule at 212-217 precedes the missing-value rule.
                        let result = prove_args(false, |args| {
                            args.privileged = Some(true);
                            args.privileged_reason = Some("abcd".to_string());
                        })
                        .await;
                        assert_argument_refusal(
                            "length before missing value",
                            result,
                            &refusal("privilegedReason", "at least 5 length."),
                        );
                        for privileged in [None, Some(false)] {
                            let result = prove_args(false, |args| {
                                args.privileged = privileged;
                                args.privileged_reason = None;
                            })
                            .await;
                            assert_argument_refusal(
                                "unprivileged reaches lookup",
                                result,
                                NOT_FOUND,
                            );
                        }
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_fields_to_reveal_count_and_uniqueness() {
                        let count = refusal("fieldsToReveal", "at most 100 fields");
                        let unique = refusal("fieldsToReveal", "unique field names");
                        let mut duplicated = names(100);
                        duplicated.push("f0".to_string());
                        for stored in [false, true] {
                            for (reveal, expected) in [
                                (names(101), &count),
                                // The count at 1513 precedes uniqueness at 1516.
                                (duplicated.clone(), &count),
                                (vec!["a".to_string(), "a".to_string()], &unique),
                                (
                                    vec!["a".to_string(), "b".to_string(), "a".to_string()],
                                    &unique,
                                ),
                            ] {
                                let result = prove_args(stored, |args| {
                                    args.fields_to_reveal = reveal;
                                })
                                .await;
                                assert_argument_refusal("count and uniqueness", result, expected);
                            }
                        }
                        let result = prove_args(false, |args| {
                            args.fields_to_reveal = names(100);
                        })
                        .await;
                        assert_argument_refusal("100 fields reach lookup", result, NOT_FOUND);
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_count_and_uniqueness_after_vargs() {
                        // Every vargs check at 1483-1511 precedes 1513-1518.
                        for reveal in [names(101), vec!["a".to_string(), "a".to_string()]] {
                            let result = prove_args(false, |args| {
                                args.fields_to_reveal = reveal.clone();
                                args.verifier = "abc".to_string();
                            })
                            .await;
                            assert_argument_refusal(
                                "verifier before count and uniqueness",
                                result,
                                &refusal("verifier", "even length, not 3."),
                            );
                            let mut with_bad_name = reveal;
                            with_bad_name.push(String::new());
                            let result = prove_args(false, |args| {
                                args.fields_to_reveal = with_bad_name;
                            })
                            .await;
                            assert_argument_refusal(
                                "field name before count and uniqueness",
                                result,
                                &refusal("fieldsToReveal ", "at least 1 length."),
                            );
                        }
                    }

                    #[tokio::test]
                    async fn test_prove_certificate_fields_to_reveal_item_limit() {
                        // validateArray at 1506 (its bound at 105-114) refuses more
                        // than 100000 items before any name is checked.
                        let limit = refusal("fieldsToReveal", "an array of at most 100000 items");
                        let mut duplicated = names(100_000);
                        duplicated.push("f0".to_string());
                        let mut with_bad_name = names(100_000);
                        with_bad_name.push(String::new());
                        for stored in [false, true] {
                            for reveal in
                                [names(100_001), duplicated.clone(), with_bad_name.clone()]
                            {
                                let result = prove_args(stored, |args| {
                                    args.fields_to_reveal = reveal;
                                })
                                .await;
                                assert_argument_refusal("item limit", result, &limit);
                            }
                        }
                        // certificate.signature at 1502-1505 precedes the bound.
                        let result = prove_args(false, |args| {
                            args.certificate.signature = "zz".to_string();
                            args.fields_to_reveal = names(100_001);
                        })
                        .await;
                        assert_argument_refusal(
                            "signature before item limit",
                            result,
                            &refusal("certificate.signature", "hexadecimal string."),
                        );
                        // privilegedReason at 1477 precedes the bound.
                        let result = prove_args(false, |args| {
                            args.privileged_reason = Some("abcd".to_string());
                            args.fields_to_reveal = names(100_001);
                        })
                        .await;
                        assert_argument_refusal(
                            "reason before item limit",
                            result,
                            &refusal("privilegedReason", "at least 5 length."),
                        );
                        // The bound precedes verifier at 1509.
                        let result = prove_args(false, |args| {
                            args.fields_to_reveal = names(100_001);
                            args.verifier = "abc".to_string();
                        })
                        .await;
                        assert_argument_refusal("item limit before verifier", result, &limit);
                        // 100000 items pass the bound and meet the count at 1513.
                        let result = prove_args(false, |args| {
                            args.fields_to_reveal = names(100_000);
                        })
                        .await;
                        assert_argument_refusal(
                            "100000 items pass the bound",
                            result,
                            &refusal("fieldsToReveal", "at most 100 fields"),
                        );
                    }
                }

                #[tokio::test]
                async fn test_prove_certificate_stored_certifier_matches_args() {
                    // The reference never parses the stored certifier: it passes it
                    // to decrypt as stored (MasterCertificate.ts:383-392,592-597).
                    // SQLite matches it byte for byte against the normalized
                    // argument, so a corrupt stored certifier is never returned.
                    for reveal in [&["name"][..], &[]] {
                        let result = prove(Some(&"zz".repeat(33)), &key(5), &key(6), reveal).await;
                        assert_argument_refusal("corrupt stored certifier", result, NOT_FOUND);
                        let upper = key(5).to_uppercase();
                        let result = prove(Some(&upper), &key(5), &key(6), reveal).await;
                        assert_argument_refusal(
                            "stored certifier in another case",
                            result,
                            NOT_FOUND,
                        );
                    }
                }

                async fn assert_normalized_proof(certifier: &str, verifier: &str) {
                    use bsv_rs::wallet::DecryptArgs;

                    let request = Request::valid();
                    let result = request
                        .prove_with(Some(&key(31)), certifier, verifier)
                        .await
                        .unwrap();
                    assert_eq!(result.keyring_for_verifier.len(), 1);
                    let verifier_wallet = ProtoWallet::new(Some(
                        PrivateKey::from_hex(&format!("{:064x}", 6)).unwrap(),
                    ));
                    let recovered = verifier_wallet
                        .decrypt(DecryptArgs {
                            ciphertext: BASE64
                                .decode(&result.keyring_for_verifier["name"])
                                .unwrap(),
                            protocol_id: Protocol::new(
                                SecurityLevel::Counterparty,
                                CERTIFICATE_FIELD_ENCRYPTION_PROTOCOL,
                            ),
                            key_id: format!("{} name", request.serial),
                            counterparty: Some(Counterparty::Other(
                                PublicKey::from_hex(&key(31)).unwrap(),
                            )),
                            ..Default::default()
                        })
                        .unwrap();
                    assert_eq!(recovered.plaintext, [34; 32]);
                }

                #[tokio::test]
                async fn test_prove_certificate_uppercase_certifier_resolves_lowercase_row() {
                    assert_normalized_proof(&key(31).to_uppercase(), &key(6)).await;
                }

                #[tokio::test]
                async fn test_prove_certificate_space_padded_certifier_resolves_lowercase_row() {
                    assert_normalized_proof(&format!(" {} ", key(31)), &key(6)).await;
                }

                #[tokio::test]
                async fn test_prove_certificate_uppercase_verifier_uses_normalized_key() {
                    assert_normalized_proof(&key(31), &key(6).to_uppercase()).await;
                }

                #[tokio::test]
                async fn test_prove_certificate_space_padded_verifier_uses_normalized_key() {
                    assert_normalized_proof(&key(31), &format!(" {} ", key(6))).await;
                }

                #[tokio::test]
                async fn test_prove_certificate_ecmascript_trim_accepts_feff() {
                    assert_normalized_proof(&format!("\u{feff}{}\u{feff}", key(31)), &key(6)).await;
                    assert_normalized_proof(&key(31), &format!("\u{feff}{}\u{feff}", key(6))).await;
                }

                #[tokio::test]
                async fn test_prove_certificate_ecmascript_trim_rejects_0085() {
                    for parameter in ["certificate.certifier", "verifier"] {
                        let certifier = key(31);
                        let verifier = key(6);
                        let (certifier_arg, verifier_arg) = if parameter == "certificate.certifier"
                        {
                            (format!("\u{0085}{certifier}\u{0085}"), verifier)
                        } else {
                            (certifier.clone(), format!("\u{0085}{verifier}\u{0085}"))
                        };
                        let result = Request::valid()
                            .prove_with(Some(&certifier), &certifier_arg, &verifier_arg)
                            .await;
                        assert_argument_refusal(
                            parameter,
                            result,
                            &refusal(parameter, "hexadecimal string."),
                        );
                    }
                }
            }
        }

        #[test]
        fn test_create_keyring_rejects_non_utf8_field() {
            use bsv_rs::primitives::SymmetricKey;
            use bsv_rs::wallet::EncryptArgs;

            let subject = PrivateKey::from_hex(&format!("{:064x}", 4)).unwrap();
            let certifier = PrivateKey::from_hex(&format!("{:064x}", 5)).unwrap();
            let verifier = PrivateKey::from_hex(&format!("{:064x}", 6)).unwrap();
            let wallet = ProtoWallet::new(Some(subject));
            let field_key = SymmetricKey::from_bytes(&[7; 32]).unwrap();
            let field_ciphertext = field_key.encrypt(&[0xff, 0xfe]).unwrap();
            let wrapped_key = wallet
                .encrypt(EncryptArgs {
                    plaintext: field_key.as_bytes().to_vec(),
                    protocol_id: Protocol::new(
                        SecurityLevel::Counterparty,
                        CERTIFICATE_FIELD_ENCRYPTION_PROTOCOL,
                    ),
                    key_id: "name".to_string(),
                    counterparty: Some(Counterparty::Other(certifier.public_key())),
                    ..Default::default()
                })
                .unwrap();

            // AES authentication succeeds, but MasterCertificate.ts:619-622
            // also requires the recovered plaintext to be valid UTF-8.
            assert_eq!(field_key.decrypt(&field_ciphertext).unwrap(), [0xff, 0xfe]);
            let result = create_keyring_for_verifier(
                &wallet,
                &certifier.public_key(),
                &verifier.public_key(),
                &IndexMap::from([("name".to_string(), BASE64.encode(field_ciphertext))]),
                &["name".to_string()],
                &IndexMap::from([("name".to_string(), BASE64.encode(wrapped_key.ciphertext))]),
                &BASE64.encode([8; 32]),
                Some("certificate.test"),
            );
            assert_field_recovery_error("non-UTF-8 field plaintext", result);
        }

        #[test]
        fn test_certificate_field_encryption_protocol_constant() {
            assert_eq!(
                CERTIFICATE_FIELD_ENCRYPTION_PROTOCOL,
                "certificate field encryption"
            );
        }

        /// End-to-end test for keyring creation that verifies the complete encryption flow:
        /// 1. Create a master keyring by encrypting symmetric keys from subject to certifier
        /// 2. Create fields encrypted with those symmetric keys
        /// 3. Call create_keyring_for_verifier to re-encrypt for verifier
        /// 4. Verify the verifier can decrypt the field using the new keyring
        #[test]
        fn test_create_keyring_end_to_end() {
            use bsv_rs::primitives::{PrivateKey, SymmetricKey};
            use bsv_rs::wallet::{
                DecryptArgs as ProtoDecryptArgs, EncryptArgs as ProtoEncryptArgs,
            };

            // Setup keys for subject, certifier, and verifier
            let subject_key = PrivateKey::random();
            let certifier_key = PrivateKey::random();
            let verifier_key = PrivateKey::random();

            let subject_wallet = ProtoWallet::new(Some(subject_key.clone()));
            let certifier_wallet = ProtoWallet::new(Some(certifier_key.clone()));
            let verifier_wallet = ProtoWallet::new(Some(verifier_key.clone()));

            // Create protocol for certificate field encryption
            let protocol = Protocol::new(
                SecurityLevel::Counterparty,
                CERTIFICATE_FIELD_ENCRYPTION_PROTOCOL,
            );

            // Serial number for the certificate (base64 encoded 32 bytes)
            let serial_bytes = [42u8; 32];
            let serial_number = BASE64.encode(serial_bytes);

            // Step 1: Create a symmetric key for the field "name"
            let field_name = "name";
            let field_plaintext = "Alice Smith";
            let symmetric_key = SymmetricKey::random();

            // Step 2: Encrypt the field value using the symmetric key
            let encrypted_field_value = symmetric_key.encrypt(field_plaintext.as_bytes()).unwrap();
            let encrypted_field_base64 = BASE64.encode(&encrypted_field_value);

            // Step 3: Create the master keyring by encrypting the symmetric key
            // The certifier encrypts the symmetric key for the subject
            let master_key_encrypted = certifier_wallet
                .encrypt(ProtoEncryptArgs {
                    plaintext: symmetric_key.as_bytes().to_vec(),
                    protocol_id: protocol.clone(),
                    key_id: field_name.to_string(),
                    counterparty: Some(Counterparty::Other(subject_key.public_key())),
                    ..Default::default()
                })
                .unwrap();
            let master_key_base64 = BASE64.encode(&master_key_encrypted.ciphertext);

            // Build the structures
            let fields: IndexMap<String, String> =
                IndexMap::from([(field_name.to_string(), encrypted_field_base64.clone())]);
            let master_keyring: IndexMap<String, String> =
                IndexMap::from([(field_name.to_string(), master_key_base64)]);
            let fields_to_reveal = vec![field_name.to_string()];

            // Step 4: Call create_keyring_for_verifier
            // This should decrypt the master key and re-encrypt for the verifier
            let keyring_for_verifier = create_keyring_for_verifier(
                &subject_wallet,
                &certifier_key.public_key(),
                &verifier_key.public_key(),
                &fields,
                &fields_to_reveal,
                &master_keyring,
                &serial_number,
                Some("test.app.com"),
            )
            .expect("create_keyring_for_verifier should succeed");

            // Verify we got a keyring for the field
            assert_eq!(keyring_for_verifier.len(), 1);
            assert!(keyring_for_verifier.contains_key(field_name));

            // Step 5: Verify the verifier can use the keyring to decrypt the field
            let verifier_encrypted_key = keyring_for_verifier.get(field_name).unwrap();
            let verifier_encrypted_key_bytes = BASE64.decode(verifier_encrypted_key).unwrap();

            // Verifier decrypts the symmetric key using their wallet
            let verifiable_key_id = format!("{} {}", serial_number, field_name);
            let decrypted_key_result = verifier_wallet
                .decrypt(ProtoDecryptArgs {
                    ciphertext: verifier_encrypted_key_bytes,
                    protocol_id: protocol.clone(),
                    key_id: verifiable_key_id,
                    counterparty: Some(Counterparty::Other(subject_key.public_key())),
                    ..Default::default()
                })
                .expect("Verifier should be able to decrypt the symmetric key");

            // Reconstruct the symmetric key
            let key_bytes: [u8; 32] = decrypted_key_result
                .plaintext
                .as_slice()
                .try_into()
                .expect("Key should be 32 bytes");
            let recovered_symmetric_key = SymmetricKey::from_bytes(&key_bytes)
                .expect("Should be able to reconstruct symmetric key");

            // Use the symmetric key to decrypt the field value
            let encrypted_field_bytes = BASE64.decode(&encrypted_field_base64).unwrap();
            let decrypted_field = recovered_symmetric_key
                .decrypt(&encrypted_field_bytes)
                .expect("Field decryption should succeed");

            // Verify we got back the original plaintext
            let decrypted_str = String::from_utf8(decrypted_field).unwrap();
            assert_eq!(decrypted_str, field_plaintext);
        }

        #[test]
        fn test_create_keyring_pads_legacy_field_key_for_verifier() {
            use bsv_rs::primitives::SymmetricKey;
            use bsv_rs::wallet::{DecryptArgs, EncryptArgs};

            let protocol = Protocol::new(
                SecurityLevel::Counterparty,
                CERTIFICATE_FIELD_ENCRYPTION_PROTOCOL,
            );
            let subject_key = PrivateKey::from_hex(&format!("{:064x}", 1)).unwrap();
            let certifier_key = PrivateKey::from_hex(&format!("{:064x}", 2)).unwrap();
            let verifier_key = PrivateKey::from_hex(&format!("{:064x}", 3)).unwrap();
            let subject_wallet = ProtoWallet::new(Some(subject_key.clone()));
            let certifier_wallet = ProtoWallet::new(Some(certifier_key.clone()));
            let verifier_wallet = ProtoWallet::new(Some(verifier_key.clone()));
            let serial_number = BASE64.encode([42; 32]);
            let legacy_key = vec![0x42; 31];
            let mut expected_key = vec![0];
            expected_key.extend_from_slice(&legacy_key);
            let field_ciphertext = SymmetricKey::from_bytes(&expected_key)
                .unwrap()
                .encrypt(b"legacy certificate field")
                .unwrap();
            let master_entry = certifier_wallet
                .encrypt(EncryptArgs {
                    plaintext: legacy_key,
                    protocol_id: protocol.clone(),
                    key_id: "name".to_string(),
                    counterparty: Some(Counterparty::Other(subject_key.public_key())),
                    ..Default::default()
                })
                .unwrap();
            let fields = IndexMap::from([("name".to_string(), BASE64.encode(&field_ciphertext))]);
            let master_keyring =
                IndexMap::from([("name".to_string(), BASE64.encode(master_entry.ciphertext))]);

            let keyring = create_keyring_for_verifier(
                &subject_wallet,
                &certifier_key.public_key(),
                &verifier_key.public_key(),
                &fields,
                &["name".to_string()],
                &master_keyring,
                &serial_number,
                Some("certificate.test"),
            )
            .unwrap();
            let recovered = verifier_wallet
                .decrypt(DecryptArgs {
                    ciphertext: BASE64.decode(&keyring["name"]).unwrap(),
                    protocol_id: protocol,
                    key_id: format!("{serial_number} name"),
                    counterparty: Some(Counterparty::Other(subject_key.public_key())),
                    ..Default::default()
                })
                .unwrap()
                .plaintext;

            // MasterCertificate.ts:606-619 returns the restored 32-byte key;
            // VerifiableCertificate.ts:203 requires that exact length.
            assert_eq!(recovered.len(), 32, "verifier requires a 32-byte key");
            assert_eq!(recovered, expected_key);
            assert_eq!(
                SymmetricKey::from_bytes(&recovered)
                    .unwrap()
                    .decrypt(&field_ciphertext)
                    .unwrap(),
                b"legacy certificate field"
            );
        }

        /// Test that multiple fields can be revealed correctly
        #[test]
        fn test_create_keyring_multiple_fields() {
            use bsv_rs::primitives::{PrivateKey, SymmetricKey};
            use bsv_rs::wallet::EncryptArgs as ProtoEncryptArgs;

            let subject_key = PrivateKey::random();
            let certifier_key = PrivateKey::random();
            let verifier_key = PrivateKey::random();

            let subject_wallet = ProtoWallet::new(Some(subject_key.clone()));
            let certifier_wallet = ProtoWallet::new(Some(certifier_key.clone()));

            let protocol = Protocol::new(
                SecurityLevel::Counterparty,
                CERTIFICATE_FIELD_ENCRYPTION_PROTOCOL,
            );

            let serial_number = BASE64.encode([1u8; 32]);

            // Create multiple fields
            let field_names = ["name", "email", "organization"];
            let mut fields: IndexMap<String, String> = IndexMap::new();
            let mut master_keyring: IndexMap<String, String> = IndexMap::new();

            for field_name in &field_names {
                let symmetric_key = SymmetricKey::random();
                let encrypted_value = symmetric_key.encrypt(b"test value").unwrap();
                fields.insert(field_name.to_string(), BASE64.encode(&encrypted_value));

                let encrypted_key = certifier_wallet
                    .encrypt(ProtoEncryptArgs {
                        plaintext: symmetric_key.as_bytes().to_vec(),
                        protocol_id: protocol.clone(),
                        key_id: field_name.to_string(),
                        counterparty: Some(Counterparty::Other(subject_key.public_key())),
                        ..Default::default()
                    })
                    .unwrap();
                master_keyring.insert(
                    field_name.to_string(),
                    BASE64.encode(&encrypted_key.ciphertext),
                );
            }

            // Only reveal name and email, not organization
            let fields_to_reveal = vec!["name".to_string(), "email".to_string()];

            let keyring = create_keyring_for_verifier(
                &subject_wallet,
                &certifier_key.public_key(),
                &verifier_key.public_key(),
                &fields,
                &fields_to_reveal,
                &master_keyring,
                &serial_number,
                Some("test.app.com"),
            )
            .expect("Should succeed");

            // Verify only the requested fields are in the keyring
            assert_eq!(keyring.len(), 2);
            assert!(keyring.contains_key("name"));
            assert!(keyring.contains_key("email"));
            assert!(!keyring.contains_key("organization"));
        }
    }

    // =========================================================================
    // Balance and Sweep tests
    // =========================================================================

    #[test]
    fn test_wallet_balance_struct() {
        let balance = WalletBalance {
            total: 100_000,
            utxos: vec![
                UtxoInfo {
                    satoshis: 60_000,
                    outpoint: "abc123.0".to_string(),
                },
                UtxoInfo {
                    satoshis: 40_000,
                    outpoint: "def456.1".to_string(),
                },
            ],
        };
        assert_eq!(balance.total, 100_000);
        assert_eq!(balance.utxos.len(), 2);
        assert_eq!(balance.utxos[0].satoshis, 60_000);
        assert_eq!(balance.utxos[1].outpoint, "def456.1");
    }

    #[test]
    fn test_utxo_info_struct() {
        let utxo = UtxoInfo {
            satoshis: 50_000,
            outpoint: "aabb.0".to_string(),
        };
        assert_eq!(utxo.satoshis, 50_000);
        assert_eq!(utxo.outpoint, "aabb.0");
    }

    #[test]
    fn test_wallet_balance_empty() {
        let balance = WalletBalance {
            total: 0,
            utxos: Vec::new(),
        };
        assert_eq!(balance.total, 0);
        assert!(balance.utxos.is_empty());
    }

    #[test]
    fn test_wallet_balance_serialization() {
        let balance = WalletBalance {
            total: 12345,
            utxos: vec![UtxoInfo {
                satoshis: 12345,
                outpoint: "txid.0".to_string(),
            }],
        };
        let json = serde_json::to_string(&balance).expect("serialize");
        assert!(json.contains("\"total\":12345"));
        assert!(json.contains("\"satoshis\":12345"));
        assert!(json.contains("\"outpoint\":\"txid.0\""));
    }

    #[test]
    fn test_address_to_p2pkh_script_mainnet() {
        let script =
            address_to_p2pkh_script("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa").expect("valid address");
        assert_eq!(script.len(), 25);
        assert_eq!(script[0], 0x76); // OP_DUP
        assert_eq!(script[1], 0xa9); // OP_HASH160
        assert_eq!(script[2], 0x14); // PUSH 20 bytes
        assert_eq!(script[23], 0x88); // OP_EQUALVERIFY
        assert_eq!(script[24], 0xac); // OP_CHECKSIG
    }

    #[test]
    fn test_address_to_p2pkh_script_invalid() {
        assert!(address_to_p2pkh_script("0OIl").is_err());
        assert!(address_to_p2pkh_script("1").is_err());
    }

    // =========================================================================
    // Direct certificate acquisition conversion tests
    // =========================================================================

    #[test]
    fn test_direct_certificate_table_conversion() {
        // Verify that a WalletCertificate can be correctly mapped to TableCertificate
        // and TableCertificateField entries (the conversion pattern used in acquire_certificate)

        let identity_key = "02".to_string() + &"cc".repeat(32);
        let user_id = 42i64;

        let certificate = WalletCertificate {
            certificate_type: "dGVzdA==".to_string(),
            serial_number: "c2VyaWFs".to_string(),
            subject: identity_key.clone(),
            certifier: "02".to_string() + &"ab".repeat(32),
            revocation_outpoint: "txid.0".to_string(),
            signature: "deadbeef".to_string(),
            fields: IndexMap::from_iter([
                ("name".to_string(), "enc_name".to_string()),
                ("email".to_string(), "enc_email".to_string()),
            ]),
        };

        let keyring: IndexMap<String, String> = IndexMap::from([
            ("name".to_string(), "master_key_name".to_string()),
            ("email".to_string(), "master_key_email".to_string()),
        ]);

        let now = chrono::Utc::now();

        // Build table cert (same pattern as acquire_certificate direct path)
        let table_cert = TableCertificate {
            certificate_id: 0,
            user_id,
            cert_type: certificate.certificate_type.clone(),
            serial_number: certificate.serial_number.clone(),
            certifier: certificate.certifier.clone(),
            subject: certificate.subject.clone(),
            verifier: Some(certificate.certifier.clone()),
            revocation_outpoint: certificate.revocation_outpoint.clone(),
            signature: certificate.signature.clone(),
            created_at: now,
            updated_at: now,
        };

        assert_eq!(table_cert.cert_type, "dGVzdA==");
        assert_eq!(table_cert.serial_number, "c2VyaWFs");
        assert_eq!(table_cert.subject, identity_key);
        assert_eq!(table_cert.user_id, 42);

        // Build table fields (same pattern as acquire_certificate direct path)
        let cert_id = 99i64;
        let mut table_fields: Vec<TableCertificateField> = Vec::new();
        for (field_name, field_value) in &certificate.fields {
            let master_key = Some(&keyring)
                .and_then(|kr| kr.get(field_name))
                .cloned()
                .unwrap_or_default();
            table_fields.push(TableCertificateField {
                certificate_field_id: 0,
                certificate_id: cert_id,
                user_id,
                field_name: field_name.clone(),
                field_value: field_value.clone(),
                master_key,
                created_at: now,
                updated_at: now,
            });
        }

        assert_eq!(table_fields.len(), 2);
        for f in &table_fields {
            assert_eq!(f.certificate_id, 99);
            assert_eq!(f.user_id, 42);
            assert!(!f.master_key.is_empty());
            if f.field_name == "name" {
                assert_eq!(f.field_value, "enc_name");
                assert_eq!(f.master_key, "master_key_name");
            } else if f.field_name == "email" {
                assert_eq!(f.field_value, "enc_email");
                assert_eq!(f.master_key, "master_key_email");
            }
        }
    }

    #[test]
    fn test_direct_certificate_field_without_keyring() {
        // When no keyring_for_subject is provided, master_key should be empty string

        let now = chrono::Utc::now();
        let keyring: Option<&IndexMap<String, String>> = None;

        let master_key = keyring
            .and_then(|kr| kr.get("name"))
            .cloned()
            .unwrap_or_default();

        let field = TableCertificateField {
            certificate_field_id: 0,
            certificate_id: 1,
            user_id: 1,
            field_name: "name".to_string(),
            field_value: "enc_value".to_string(),
            master_key,
            created_at: now,
            updated_at: now,
        };

        assert_eq!(field.master_key, "");
    }

    // =========================================================================
    // Spend lock tests
    // =========================================================================

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn post_door_does_not_take_spend_lock() {
        use crate::storage::WalletStorageWriter;
        let storage = crate::StorageSqlx::in_memory().await.unwrap();
        storage.migrate("post-lock-test", "fixture").await.unwrap();
        storage.make_available().await.unwrap();
        let wallet = Wallet::new(
            None,
            storage,
            crate::services::mock::MockWalletServices::new(),
        )
        .await
        .unwrap();
        let _held = wallet.spend_lock.lock().await;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            wallet.process_action(
                StorageProcessActionArgs {
                    is_new_tx: false,
                    is_send_with: true,
                    is_no_send: false,
                    is_delayed: false,
                    reference: None,
                    txid: None,
                    raw_tx: None,
                    send_with: vec!["not-built".into()],
                },
                Some("fixture.local"),
            ),
        )
        .await
        .expect("the post door must not wait for the spend lock")
        .unwrap();
        assert_eq!(result.send_with_results.unwrap()[0].status, "failed");
    }

    #[tokio::test]
    async fn test_spend_lock_is_fifo() {
        // Verify that the spend lock serializes access in FIFO order.
        // tokio::sync::Mutex is fair — waiters acquire in the order they called lock().
        let lock = Arc::new(Mutex::new(()));
        let order = Arc::new(std::sync::Mutex::new(Vec::<u32>::new()));

        let mut handles = Vec::new();
        // Acquire the lock first so all spawned tasks queue up
        let guard = lock.lock().await;

        for i in 0..5u32 {
            let lock = Arc::clone(&lock);
            let order = Arc::clone(&order);
            handles.push(tokio::spawn(async move {
                let _g = lock.lock().await;
                order.lock().unwrap().push(i);
            }));
            // Small yield to ensure tasks queue in order
            tokio::task::yield_now().await;
        }

        // Release the initial lock — tasks should proceed in FIFO order
        drop(guard);

        for h in handles {
            h.await.unwrap();
        }

        let result = order.lock().unwrap().clone();
        assert_eq!(result, vec![0, 1, 2, 3, 4], "spend lock must be FIFO");
    }

    #[tokio::test]
    async fn test_spend_lock_serializes_not_deadlocks() {
        // Verify the lock doesn't deadlock when acquired sequentially on same task.
        let lock = Arc::new(Mutex::new(()));
        for _ in 0..10 {
            let _g = lock.lock().await;
            // Lock acquired and released each iteration — no deadlock.
        }
    }

    #[tokio::test]
    async fn test_spend_lock_released_on_drop() {
        // Verify the lock is released when the guard is dropped (e.g., on error return).
        let lock = Arc::new(Mutex::new(()));

        {
            let _g = lock.lock().await;
            // Simulate early return — guard dropped here
        }

        // Lock should be available immediately
        let result = lock.try_lock();
        assert!(result.is_ok(), "lock must be released after guard drop");
    }

    #[tokio::test]
    async fn test_spend_lock_concurrent_exclusion() {
        // Verify that two concurrent holders never overlap.
        let lock = Arc::new(Mutex::new(()));
        let active = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let max_active = Arc::new(std::sync::atomic::AtomicU32::new(0));

        let mut handles = Vec::new();
        for _ in 0..10 {
            let lock = Arc::clone(&lock);
            let active = Arc::clone(&active);
            let max_active = Arc::clone(&max_active);
            handles.push(tokio::spawn(async move {
                let _g = lock.lock().await;
                let prev = active.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                // Update max if this is a new high
                max_active.fetch_max(prev + 1, std::sync::atomic::Ordering::SeqCst);
                // Simulate work
                tokio::task::yield_now().await;
                active.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            }));
        }

        for h in handles {
            h.await.unwrap();
        }

        assert_eq!(
            max_active.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "at most one task should hold the spend lock at a time"
        );
    }

    #[test]
    fn signable_transaction_tx_is_atomic_beef() {
        // Pin the canonical TS `WalletPermissionsManager.createAction`
        // contract: it parses `signableTransaction.tx` via
        // `Transaction.fromAtomicBEEF`. The parser throws
        // "Serialized BEEF must start with 4022206465 or 4022206466
        // but starts with 1" on raw transaction bytes (raw tx version
        // is little-endian `0x01000000` = 1). The Rust toolbox must
        // therefore wrap the unsigned tx in AtomicBEEF before returning.
        //
        // This test exercises the builder block introduced at the
        // deferred-signing return path in `create_action`. The block
        // is small and self-contained, so the test reproduces it
        // standalone with synthetic bytes rather than driving a full
        // wallet flow.

        // Bitcoin block-0 coinbase serialization — a real, parseable
        // transaction that doubles as a stable fixture.
        let unsigned_tx = hex::decode(
            "01000000010000000000000000000000000000000000000000000000000000000000000000\
             ffffffff0704ffff001d0104ffffffff0100f2052a0100000043410496b538e853519c726a\
             2c91e61ec11600ae1390813a627c66fb8be7947be63c52da7589379515d4e0a604f8141781\
             e62294721166bf621e73a82cbf2342c858eeac00000000",
        )
        .unwrap();

        let input_beef: Option<&[u8]> = None;
        let mut beef = match input_beef {
            Some(ib) if !ib.is_empty() => bsv_rs::transaction::Beef::from_binary(ib).unwrap(),
            _ => bsv_rs::transaction::Beef::new(),
        };
        beef.merge_raw_tx(unsigned_tx.clone(), None).unwrap();
        let unsigned_txid = compute_txid(&unsigned_tx);
        let atomic_beef = beef.to_binary_atomic(crate::tid(&unsigned_txid)).expect(
            "builder must produce AtomicBEEF from input_beef + unsigned_tx + tentative txid",
        );

        // The canonical TS parser does `Beef::from_binary(...)`
        // internally and expects `atomic_txid` to be populated. If it
        // isn't, `Transaction.fromAtomicBEEF` rejects the input.
        let parsed = bsv_rs::transaction::Beef::from_binary(&atomic_beef)
            .expect("signableTransaction.tx must parse as valid BEEF/AtomicBEEF");
        assert!(
            parsed.atomic_txid.is_some(),
            "signableTransaction.tx must carry the AtomicBEEF atomic_txid prefix"
        );
        assert_eq!(
            parsed.atomic_txid.map(|t| t.to_string()),
            Some(unsigned_txid.clone()),
            "atomic_txid must equal the tentative unsigned-tx txid the builder anchored at"
        );

        // AtomicBEEF magic prefix is `0x01010101` (four 0x01 bytes).
        // Pre-fix the field carried raw tx bytes, which begin with
        // `0x01000000` (raw tx version, LE = 1). Both start with the
        // same first byte; the discriminator is bytes 1..4. Asserting
        // the prefix at the byte level keeps the regression visible
        // even if a higher-level BEEF parser stops surfacing
        // `atomic_txid`.
        assert_eq!(
            &atomic_beef[0..4],
            &[0x01, 0x01, 0x01, 0x01],
            "AtomicBEEF must start with the magic prefix 0x01010101; \
             a raw-tx return regression would start with 0x01000000"
        );
    }

    // ── GHSA-36f9-7rg5-cpf8 guard (CVE-2026-56744) ──────────────────────────
    // A malicious storage operator must not be able to substitute, inject,
    // or drop outputs in the createAction echo (ts-stack wallet-toolbox
    // 2.4.0 buildSignableTransaction guards; ours takes no storage fee unless
    // the host sets a limit for it).

    fn ghsa_result(
        outputs: Vec<crate::storage::StorageCreateTransactionOutput>,
    ) -> crate::storage::StorageCreateActionResult {
        crate::storage::StorageCreateActionResult {
            outputs,
            version: 1,
            ..Default::default()
        }
    }

    fn ghsa_storage_output(
        vout: u32,
        sats: u64,
        script_hex: &str,
    ) -> crate::storage::StorageCreateTransactionOutput {
        crate::storage::StorageCreateTransactionOutput {
            vout,
            satoshis: sats,
            locking_script: script_hex.to_string(),
            ..Default::default()
        }
    }

    fn ghsa_requested(sats: u64, script: &[u8]) -> bsv_rs::wallet::CreateActionOutput {
        bsv_rs::wallet::CreateActionOutput {
            locking_script: script.to_vec(),
            satoshis: sats,
            output_description: "t".to_string(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }
    }

    /// The draft built for a request of these outputs, over one coin that
    /// pays for them.
    fn ghsa_build(
        result: &crate::storage::StorageCreateActionResult,
        requested: &[bsv_rs::wallet::CreateActionOutput],
    ) -> Result<Vec<u8>> {
        let mut result = result.clone();
        result.inputs = super::draft_tests::coins(&[requested.iter().map(|o| o.satoshis).sum()]);
        let request = CreateActionArgs {
            description: "outputs".to_string(),
            input_beef: None,
            inputs: None,
            outputs: Some(requested.to_vec()),
            lock_time: None,
            version: None,
            labels: None,
            options: None,
        };
        build_unsigned_transaction(&result, None, &request, &WalletOptions::default())
            .map(|built| built.raw_tx)
    }

    #[test]
    fn ghsa_exact_echo_accepted() {
        let requested = vec![ghsa_requested(1000, &[0xaa, 0xbb])];
        let result = ghsa_result(vec![ghsa_storage_output(0, 1000, "aabb")]);
        assert!(ghsa_build(&result, &requested).is_ok());
    }

    #[test]
    fn ghsa_substituted_script_rejected() {
        let requested = vec![ghsa_requested(1000, &[0xaa, 0xbb])];
        // storage swapped the script (attacker address)
        let result = ghsa_result(vec![ghsa_storage_output(0, 1000, "ccdd")]);
        let err = ghsa_build(&result, &requested).unwrap_err();
        assert!(
            err.to_string()
                .contains("output 0 of 1000 satoshis is not the request's"),
            "{err}"
        );
    }

    #[test]
    fn ghsa_substituted_satoshis_rejected() {
        let requested = vec![ghsa_requested(1000, &[0xaa, 0xbb])];
        let result = ghsa_result(vec![ghsa_storage_output(0, 999_999, "aabb")]);
        let err = ghsa_build(&result, &requested).unwrap_err();
        assert!(
            err.to_string()
                .contains("output 0 of 999999 satoshis is not the request's"),
            "{err}"
        );
    }

    #[test]
    fn ghsa_injected_output_rejected() {
        let requested = vec![ghsa_requested(1000, &[0xaa, 0xbb])];
        let result = ghsa_result(vec![
            ghsa_storage_output(0, 1000, "aabb"),
            // injected non-derivable output (would-be theft)
            ghsa_storage_output(1, 500_000, "76a914deadbeef88ac"),
        ]);
        let err = ghsa_build(&result, &requested).unwrap_err();
        assert!(
            err.to_string()
                .contains("output 1 of 500000 satoshis is not the request's"),
            "{err}"
        );
    }

    #[test]
    fn ghsa_dropped_output_rejected() {
        let requested = vec![
            ghsa_requested(1000, &[0xaa, 0xbb]),
            ghsa_requested(2000, &[0xcc, 0xdd]),
        ];
        // storage silently dropped the second requested output
        let result = ghsa_result(vec![ghsa_storage_output(0, 1000, "aabb")]);
        let err = ghsa_build(&result, &requested).unwrap_err();
        assert!(
            err.to_string()
                .contains("1 of the request's 2 outputs are not in it"),
            "{err}"
        );
    }

    #[test]
    fn ghsa_no_outputs_requested_injection_rejected() {
        // Consolidation-style action: nothing requested; storage injects a
        // non-derivable output. Must be refused.
        let result = ghsa_result(vec![ghsa_storage_output(0, 42_000, "76a914deadbeef88ac")]);
        let err = ghsa_build(&result, &[]).unwrap_err();
        assert!(
            err.to_string()
                .contains("output 0 of 42000 satoshis is not the request's"),
            "{err}"
        );
    }

    // ── is_sign_action (BRC-100, ts-sdk validationHelpers.ts) ────────────────

    fn covenant_input(unlocking_script: Option<Vec<u8>>) -> bsv_rs::wallet::CreateActionInput {
        bsv_rs::wallet::CreateActionInput {
            outpoint: bsv_rs::wallet::Outpoint {
                txid: bsv_rs::Txid::from_display_bytes([0u8; 32]),
                vout: 0,
            },
            input_description: "pf head".to_string(),
            unlocking_script,
            unlocking_script_length: Some(2000),
            sequence_number: None,
        }
    }

    /// The defect this pins (found live, zanaadu#283 follow-up): a two-phase
    /// covenant spend declares its head input with only a script LENGTH, and
    /// create_action must return a signable transaction for it — not try to
    /// sign it itself and abort with "requires signing but has no
    /// derivation_prefix". The TS stack has always deferred here; this port
    /// checked only sign_and_process and broke every CLI-wallet covenant buy.
    #[test]
    fn a_scriptless_caller_input_forces_deferred_signing() {
        assert!(is_sign_action(true, &[covenant_input(None)]));
    }

    #[test]
    fn sign_and_process_false_defers_even_with_full_scripts() {
        assert!(is_sign_action(false, &[covenant_input(Some(vec![0x51]))]));
        assert!(is_sign_action(false, &[]));
    }

    #[test]
    fn fully_scripted_inputs_with_sign_and_process_sign_inline() {
        assert!(!is_sign_action(true, &[covenant_input(Some(vec![0x51]))]));
        // the everyday payment: no caller inputs at all, wallet funds it
        assert!(!is_sign_action(true, &[]));
    }

    #[test]
    fn one_scriptless_input_among_scripted_ones_still_defers() {
        assert!(is_sign_action(
            true,
            &[covenant_input(Some(vec![0x51])), covenant_input(None)]
        ));
    }
}

#[cfg(all(test, feature = "sqlite"))]
#[path = "busy_door_tests.rs"]
mod busy_door_tests;

#[cfg(all(test, feature = "sqlite"))]
mod reference_tests {
    use super::*;
    use crate::services::mock::MockWalletServices;
    use crate::storage::WalletStorageWriter;
    use crate::StorageSqlx;
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use bsv_rs::wallet::wire::{WalletWire, WalletWireTransceiver, WireWriter};
    use bsv_rs::wallet::{CreateActionOptions, CreateActionOutput};

    const ORIGINATOR: &str = "reference.test";

    fn root() -> PrivateKey {
        PrivateKey::from_bytes(&[7; 32]).unwrap()
    }

    fn deferred_action() -> CreateActionArgs {
        let options = CreateActionOptions {
            no_send: Some(true),
            sign_and_process: Some(false),
            randomize_outputs: Some(false),
            ..Default::default()
        };
        CreateActionArgs {
            description: "reference round trip".into(),
            input_beef: None,
            inputs: None,
            lock_time: None,
            version: None,
            labels: None,
            outputs: Some(vec![CreateActionOutput {
                locking_script: vec![0x51],
                satoshis: 1_000,
                output_description: "reference test payment".into(),
                basket: None,
                custom_instructions: None,
                tags: None,
            }]),
            options: Some(options),
        }
    }

    fn sign_request(reference: String) -> SignActionArgs {
        SignActionArgs {
            reference,
            spends: HashMap::new(),
            options: None,
        }
    }

    async fn funded_wallet() -> Wallet<StorageSqlx, MockWalletServices> {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage.migrate("reference-test", "fixture").await.unwrap();
        storage.make_available().await.unwrap();
        let wallet = Wallet::new(Some(root()), storage, MockWalletServices::new())
            .await
            .unwrap();
        busy_door_tests::fund_tagged(&wallet, &busy_door_tests::own_lock(&wallet), 0).await;
        wallet
    }

    #[tokio::test]
    async fn reference_round_trip_in_process() {
        let wallet = funded_wallet().await;
        let created = wallet
            .create_action(deferred_action(), Some(ORIGINATOR))
            .await
            .unwrap();
        let reference = STANDARD.encode(created.signable_transaction.unwrap().reference);
        let signed = wallet
            .sign_action(sign_request(reference.clone()), Some(ORIGINATOR))
            .await
            .expect("the answered reference must identify the pending action");
        let stored: (String, String) =
            sqlx::query_as("SELECT reference, status FROM transactions WHERE txid = ?")
                .bind(signed.txid.unwrap().to_string())
                .fetch_one(wallet.storage().pool())
                .await
                .unwrap();
        assert_eq!(stored, (reference, "nosend".into()));
        assert_eq!(wallet.services().call_count("post_beef"), 0);
    }

    struct ReferenceFrame(Vec<u8>);

    #[async_trait]
    impl WalletWire for ReferenceFrame {
        async fn transmit_to_wallet(&self, _message: &[u8]) -> bsv_rs::Result<Vec<u8>> {
            Ok(self.0.clone())
        }
    }

    #[tokio::test]
    async fn reference_bytes_match_storage_json_and_binary_decoding() {
        let wallet = funded_wallet().await;
        let created = wallet
            .create_action(deferred_action(), Some(ORIGINATOR))
            .await
            .unwrap();
        let stored: String =
            sqlx::query_scalar("SELECT reference FROM transactions WHERE status = 'unsigned'")
                .fetch_one(wallet.storage().pool())
                .await
                .unwrap();
        let expected = STANDARD.decode(&stored).unwrap();
        assert_eq!(expected.len(), 12);

        // ts-stack@edf6e03 WalletWireProcessor.ts:634-643 writes a
        // signable transaction followed by the decoded reference bytes.
        let signable = created.signable_transaction.as_ref().unwrap();
        let mut frame = WireWriter::new();
        frame.write_u8(0).write_i8(0).write_i8(0);
        frame.write_var_int(u64::MAX);
        frame.write_send_with_result_array(None);
        frame.write_i8(1);
        frame.write_var_int(signable.tx.len() as u64);
        frame.write_bytes(&signable.tx);
        frame.write_var_int(expected.len() as u64);
        frame.write_bytes(&expected);
        let wire = WalletWireTransceiver::new(ReferenceFrame(frame.into_bytes()));
        let decoded = wire
            .create_action(deferred_action(), Some(ORIGINATOR))
            .await
            .unwrap()
            .signable_transaction
            .unwrap();
        assert_eq!(signable.reference, decoded.reference);
        assert_eq!(STANDARD.encode(&decoded.reference), stored);

        // beta.2's serde is base64 (bsv-rs edfc535), the reference's JSON
        // text: the stored reference itself, byte for byte.
        let json = serde_json::to_value(&created).unwrap();
        assert_eq!(json["signableTransaction"]["reference"], stored.as_str());
        let json_bytes = STANDARD
            .decode(json["signableTransaction"]["reference"].as_str().unwrap())
            .unwrap();
        assert_eq!(json_bytes, expected);
        let decoded_json: CreateActionResult = serde_json::from_value(json).unwrap();
        assert_eq!(
            decoded_json.signable_transaction.unwrap().reference,
            expected
        );
    }

    #[cfg(feature = "remote")]
    #[tokio::test]
    async fn reference_round_trip_through_storage_wire() {
        use crate::storage::client::StorageClient;
        use mockito::Matcher;
        use serde_json::json;

        let local = funded_wallet().await;
        let plan = local
            .storage()
            .create_action(&local.auth(), deferred_action())
            .await
            .unwrap();
        let (user, _) = local
            .storage()
            .find_or_insert_user(local.identity_key())
            .await
            .unwrap();
        let mut result = serde_json::to_value(&plan).unwrap();
        for input in result["inputs"].as_array_mut().unwrap() {
            input["type"] = input.as_object_mut().unwrap().remove("inputType").unwrap();
        }
        let mut server = mockito::Server::new_async().await;
        let user_call = server
            .mock("POST", "/")
            .match_body(Matcher::PartialJson(json!({"method": "findOrInsertUser"})))
            .with_body(
                json!({"jsonrpc": "2.0", "id": 1,
                "result": {"user": user, "isNew": false}})
                .to_string(),
            )
            .create_async()
            .await;
        let create_call = server
            .mock("POST", "/")
            .match_body(Matcher::PartialJson(json!({"method": "createAction"})))
            .with_body(json!({"jsonrpc": "2.0", "id": 2, "result": result}).to_string())
            .create_async()
            .await;
        let process_call = server
            .mock("POST", "/")
            .match_body(Matcher::PartialJson(json!({"method": "processAction",
                "params": [{"userId": user.user_id},
                    {"reference": plan.reference, "isNoSend": true}]})))
            .with_body(json!({"jsonrpc": "2.0", "id": 3, "result": {}}).to_string())
            .create_async()
            .await;
        let client =
            StorageClient::new_unauthenticated(ProtoWallet::new(Some(root())), server.url());
        let wallet = Wallet::new(Some(root()), client, MockWalletServices::new())
            .await
            .unwrap();
        let created = wallet
            .create_action(deferred_action(), Some(ORIGINATOR))
            .await
            .unwrap();
        let reference = STANDARD.encode(created.signable_transaction.unwrap().reference);
        wallet
            .sign_action(sign_request(reference), Some(ORIGINATOR))
            .await
            .expect("the reference must survive both directions of the storage wire");
        user_call.assert_async().await;
        create_call.assert_async().await;
        process_call.assert_async().await;
        assert_eq!(wallet.services().call_count("post_beef"), 0);
    }
}
