//! BSV Wallet Toolbox
//!
//! Rust implementation of `@bsv/wallet-toolbox`, providing storage and services
//! for BSV wallets. Built on top of `bsv-sdk` which provides cryptographic
//! primitives, transaction building, and the `WalletInterface` trait.
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────┐
//! │                    bsv-wallet-toolbox                           │
//! ├─────────────────────────────────────────────────────────────────┤
//! │  Wallet (implements WalletInterface with full storage/services) │
//! ├───────────────┬──────────────────────┬──────────────────────────┤
//! │  WalletSigner │ WalletStorageManager │ Services │ Monitor       │
//! ├───────────────┴──────────────────────┴──────────┴───────────────┤
//! │  Storage: StorageSqlx (SQLite/MySQL) | StorageClient (Remote)   │
//! └─────────────────────────────────────────────────────────────────┘
//!                                 │
//!                                 ▼
//! ┌─────────────────────────────────────────────────────────────────┐
//! │                        bsv-sdk                                   │
//! │  primitives | script | transaction | wallet (ProtoWallet)       │
//! └─────────────────────────────────────────────────────────────────┘
//! ```
//!
//! # Features
//!
//! - `sqlite` (default) - SQLite storage backend
//! - `mysql` - implies `sqlite` and enables sqlx's MySQL driver; no MySQL store exists yet (#684)
//! - `remote` - Remote storage via StorageClient (storage.babbage.systems)
//! - `full` - All features enabled
//!
//! # Example
//!
//! ```rust,ignore
//! use bsv_wallet_toolbox_rs::{Chain, Wallet, StorageSqlx, Services, ServicesOptions};
//! use bsv_rs::wallet::WalletInterface;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Open local SQLite storage
//!     let storage = StorageSqlx::open("wallet.db").await?;
//!
//!     // Configure mainnet services: Arcade, the default mode, needs its
//!     // endpoint named (#317); and a header service
//!     let options = ServicesOptions::mainnet()
//!         .with_arcade(arcade_url, None)
//!         .with_chaintracks_url("https://mainnet-chaintracks.babbage.systems");
//!     let services = Services::with_options(Chain::Main, options)?;
//!
//!     // Wire its chain tracker into storage: without one the storage stores
//!     // no merkle proof (ProofIngestOutcome::TrackerUnavailable).
//!     if let Some(ref ct) = services.chaintracks {
//!         storage.set_chain_tracker(ct.clone()).await;
//!     }
//!
//!     // Create wallet with root key
//!     let wallet = Wallet::new(Some(root_key), storage, services).await?;
//!
//!     // Use WalletInterface methods
//!     let outputs = wallet.list_outputs(args, "app.example.com").await?;
//!
//!     Ok(())
//! }
//! ```

mod confiscation;
pub mod error;
pub mod lock_utils;
pub mod managers;
pub mod monitor;
mod proof_leaf;
mod rng;
mod seeded;
pub mod services;
pub mod storage;
pub mod tsc_proof;
mod txid_text;
#[cfg(test)]
pub(crate) use txid_text::tid;
pub mod wallet;

#[path = "storage/beef_verification/spend_verifier.rs"]
mod spend_verifier;
pub use spend_verifier::{SpendRequest, SpendVerificationContext, SpendVerifier};

// Unstable access for the offline performance harness, outside the wallet API.
#[doc(hidden)]
#[cfg(feature = "bench-support")]
pub mod benchmark_support;

#[cfg(test)]
mod architecture_tests;

pub use error::{Error, Result, StoreBusyReason};

// Re-export storage types
pub use storage::{
    AuthId, HeardKind, HeardWord, MonitorStorage, ProofIngestOutcome, ReceivedAnswer, ReceivedEnd,
    ReceivedPayment, ReceivedSpend, ReceivedStanding, ReceivedState, ReceivedTake, ReceivedWait,
    ReceivedWord, SentBecause, SentEnd, SentEndCause, SentMay, SentStanding, SentState,
    ServiceSaid, WaitingChange, WalletStorageProvider, WalletStorageReader, WalletStorageSync,
    WalletStorageWriter,
};

// Broadcast classification is feature-independent
pub use storage::{classify_broadcast_results, BroadcastOutcome};

// Re-export StorageSqlx when sqlite or mysql feature is enabled
#[cfg(any(feature = "sqlite", feature = "mysql"))]
pub use storage::{
    chain_knowledge, locked_input_backoff_minutes, utxo_verdict, ChainKnowledge,
    InternalizedPhantom, LeftTx, LockedInputCheck, LockedInputReport, LockedInputVerdict,
    PoisonOutcome, PoisonReport, PoisonedTx, RetireOutcome, SqlxBroadcastMemory, StorageSqlx,
    UtxoVerdict, WriteOne, DEFAULT_ABSENCE_MINUTES,
};

// Re-export StorageClient when remote feature is enabled
#[cfg(feature = "remote")]
pub use storage::StorageClient;

// Re-export commonly used bsv-sdk types
pub use bsv_rs::wallet::{
    AbortActionArgs, AbortActionResult, CreateActionArgs, CreateActionResult,
    InternalizeActionArgs, InternalizeActionResult, ListActionsArgs, ListActionsResult,
    ListCertificatesArgs, ListCertificatesResult, ListOutputsArgs, ListOutputsResult,
    RelinquishCertificateArgs, RelinquishOutputArgs, WalletInterface,
};

// Re-export Services types
pub use services::{
    arcade_status_rank, beef_to_ef_batch, is_fatal_status, AdaptiveTimeoutConfig, Arc, ArcConfig,
    Arcade, ArcadeConfig, ArcadeSseClient, ArcadeStatusEvent, ArcadeTxInfo, BananaBlocks,
    BhsConfig, Bitails, BitailsConfig, BlockHeader, BlockHeaderService, BsvExchangeRate,
    ByIdAnswer, Chain, FallbackChainTracker, FiatCurrency, FiatExchangeRates, GetMerklePathResult,
    GetRawTxResult, GetScriptHashHistoryResult, GetStatusForTxidsResult, GetUtxoStatusOutputFormat,
    GetUtxoStatusResult, Heard, Holding, NLockTimeInput, PostAnswer, PostAnswers, PostBeefResult,
    PostInstance, PostInstanceKind, PostTxResultForTxid, Said, ScriptHistoryItem,
    ServiceCallHistory, ServiceCollection, Services, ServicesOptions, StatusWord, TakenBy,
    TxAnswer, TxStatusDetail, UtxoDetail, UtxoLead, UtxoLeads, WalletServices, WhatsOnChain,
    WhatsOnChainConfig, ARCADE_V2_MAINNET, TX_STATUS_ORPHAN,
};

// Broadcast acceptance memory (reduced sends + sticky provider order)
pub use services::{
    apply_sticky_provider_order, beef_to_ef_batch_skipping, is_global_provider, ladder_step,
    missing_parent_hint, oldest_stale_ancestor, seen_set_from_records, unproven_ancestors_in_beef,
    BroadcastMemory, BroadcastSeenRecord, BroadcastStatus, EfBatch, EfBatchEntry,
    InMemoryBroadcastMemory, LadderStep, PostBeefDelivery, BROADCAST_PROVIDER_CHAIN,
    BROADCAST_PROVIDER_NETWORK, BROADCAST_SEEN_STALE_SECS, BROADCAST_STATUS_ACCEPTED,
    BROADCAST_STATUS_DOUBLE_SPEND, BROADCAST_STATUS_HANDED, BROADCAST_STATUS_MINED,
    BROADCAST_STATUS_REJECTED, BROADCAST_STATUS_SEEN, BROADCAST_STATUS_UNKNOWN,
    PREF_LAST_ACCEPTED_PROVIDER, PROVIDER_ARCADE_V2, PROVIDER_BITAILS, PROVIDER_GORILLAPOOL_ARC,
    PROVIDER_TAAL_ARC, PROVIDER_WHATSONCHAIN,
};

// Re-export Wallet types
pub use wallet::{
    DraftRefusal, HttpLookupResolver, OutputMark, OverlayCertificate, OverlayLookupResolver,
    ScriptType, SignerInput, UnlockingScriptTemplate, UtxoInfo, Wallet, WalletBalance,
    WalletOptions, WalletSigner,
};

// Re-export Monitor types
pub use monitor::{
    ArcadeMonitorConfig, Monitor, MonitorOptions, MonitorTask, TaskConfig, TaskResult,
    TransactionStatusUpdate,
};

// Re-export Managers types
pub use managers::{
    setup_wallet,
    // Permissions manager
    BasketUsageType,
    // CWI-style wallet manager
    CWIStyleWalletManager,
    CWIStyleWalletManagerConfig,
    CertificateUsageType,
    // Settings manager
    Certifier,
    GroupedPermissions,
    KdfAlgorithm,
    // Storage manager
    ManagedStorage,
    PasswordKdf,
    PermissionRequest,
    PermissionRequestHandler,
    PermissionToken,
    PermissionUsageType,
    PermissionsModule,
    Profile,
    // Setup helpers
    SetupWalletOptions,
    // Simple wallet manager
    SimpleWalletManager,
    TrustSettings,
    UmpToken,
    // Authentication manager
    WalletAuthenticationManager,
    WalletLogEntry,
    // Logger
    WalletLogger,
    WalletPermissionsManager,
    WalletPermissionsManagerConfig,
    WalletSettings,
    WalletSettingsManager,
    WalletSettingsManagerConfig,
    WalletSnapshot,
    WalletStorageManager,
    WalletTheme,
    DEFAULT_SETTINGS,
    TESTNET_DEFAULT_SETTINGS,
};
