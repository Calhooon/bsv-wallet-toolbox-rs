//! Storage provider traits.
//!
//! These traits mirror the TypeScript `WalletStorageProvider` interface hierarchy
//! from `@bsv/wallet-toolbox`.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bsv_rs::wallet::{
    AbortActionArgs, AbortActionResult, InternalizeActionArgs, InternalizeActionResult,
    ListActionsArgs, ListActionsResult, ListCertificatesArgs, ListCertificatesResult,
    ListOutputsArgs, ListOutputsResult, RelinquishCertificateArgs, RelinquishOutputArgs,
};

use crate::error::{Error, Result};
use crate::services::post_answer::{Pushed, Said};
use crate::services::WalletServices;
use crate::storage::entities::*;

// =============================================================================
// Transaction Token
// =============================================================================

/// Global counter for TrxToken ID generation.
static NEXT_TRX_ID: AtomicU64 = AtomicU64::new(1);

/// Opaque transaction scope token.
///
/// When provided to storage operations, they execute within the same database
/// transaction. Mirrors the TypeScript `TrxToken` interface from
/// `WalletStorage.interfaces.ts`.
///
/// Callers obtain a token via [`WalletStorageWriter::begin_transaction`],
/// and must eventually call [`WalletStorageWriter::commit_transaction`] or
/// [`WalletStorageWriter::rollback_transaction`] to close the scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TrxToken {
    id: u64,
}

impl TrxToken {
    /// Create a new unique TrxToken.
    pub(crate) fn new() -> Self {
        Self {
            id: NEXT_TRX_ID.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// Get the unique ID of this token.
    pub fn id(&self) -> u64 {
        self.id
    }
}

// =============================================================================
// Authentication
// =============================================================================

/// Authentication identifier for storage operations.
///
/// Every storage operation is performed in the context of an authenticated user.
/// It is the pair one store gave: a store numbers its own users, so a number is
/// that store's alone. `StorageSqlx` refuses (`Error::AuthenticationRequired`)
/// a number whose `users` row does not carry the identity key.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthId {
    /// The identity public key (hex) of the authenticated user.
    pub identity_key: String,
    /// The user's number in this storage, from its own `find_or_insert_user`.
    pub user_id: Option<i64>,
    /// Whether this user is the active user for the storage.
    pub is_active: Option<bool>,
}

impl AuthId {
    /// Create a new AuthId with just the identity key.
    pub fn new(identity_key: impl Into<String>) -> Self {
        Self {
            identity_key: identity_key.into(),
            user_id: None,
            is_active: None,
        }
    }

    /// Create an AuthId with user_id already known.
    pub fn with_user_id(identity_key: impl Into<String>, user_id: i64) -> Self {
        Self {
            identity_key: identity_key.into(),
            user_id: Some(user_id),
            is_active: None,
        }
    }
}

// =============================================================================
// Query Arguments
// =============================================================================

/// Pagination parameters.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Paged {
    /// Number of items to skip.
    pub offset: Option<u32>,
    /// Maximum number of items to return.
    pub limit: Option<u32>,
}

/// Base arguments for paginated queries with optional since filter.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FindSincePagedArgs {
    /// Only return items updated after this time.
    pub since: Option<DateTime<Utc>>,
    /// Pagination parameters.
    pub paged: Option<Paged>,
    /// Order results descending by updated_at.
    pub order_descending: Option<bool>,
}

/// Arguments for finding certificates.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FindCertificatesArgs {
    /// Base query parameters.
    #[serde(flatten)]
    pub base: FindSincePagedArgs,
    /// Filter by user ID.
    pub user_id: Option<i64>,
    /// Filter by certifier identity keys.
    pub certifiers: Option<Vec<String>>,
    /// Filter by certificate types.
    pub types: Option<Vec<String>>,
    /// Include certificate field values.
    pub include_fields: Option<bool>,
}

/// Arguments for finding output baskets.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FindOutputBasketsArgs {
    #[serde(flatten)]
    pub base: FindSincePagedArgs,
    pub user_id: Option<i64>,
    pub name: Option<String>,
}

/// Arguments for finding outputs.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FindOutputsArgs {
    #[serde(flatten)]
    pub base: FindSincePagedArgs,
    pub user_id: Option<i64>,
    pub basket_id: Option<i64>,
    pub txid: Option<String>,
    pub vout: Option<u32>,
    /// Exclude locking script from results (for efficiency).
    pub no_script: Option<bool>,
    /// Filter by transaction status.
    pub tx_status: Option<Vec<TransactionStatus>>,
}

/// Arguments for finding proven transaction requests.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FindProvenTxReqsArgs {
    #[serde(flatten)]
    pub base: FindSincePagedArgs,
    pub status: Option<Vec<ProvenTxReqStatus>>,
    pub txids: Option<Vec<String>>,
}

/// Arguments for finding transactions.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FindTransactionsArgs {
    #[serde(flatten)]
    pub base: FindSincePagedArgs,
    pub status: Option<Vec<TransactionStatus>>,
    pub no_raw_tx: Option<bool>,
}

// =============================================================================
// Storage Results
// =============================================================================

/// Result from createAction storage operation.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct StorageCreateActionResult {
    /// BEEF data for inputs (if needed).
    pub input_beef: Option<Vec<u8>>,
    /// Input details for the transaction.
    #[serde(default)]
    pub inputs: Vec<StorageCreateTransactionInput>,
    /// Output details for the transaction.
    #[serde(default)]
    pub outputs: Vec<StorageCreateTransactionOutput>,
    /// Change output vouts for noSend transactions.
    pub no_send_change_output_vouts: Option<Vec<u32>>,
    /// Derivation prefix for key derivation.
    #[serde(default)]
    pub derivation_prefix: String,
    /// Transaction version.
    #[serde(default = "default_version")]
    pub version: u32,
    /// Transaction locktime.
    #[serde(default)]
    pub lock_time: u32,
    /// Unique reference for this action.
    #[serde(default)]
    pub reference: String,
}

fn default_version() -> u32 {
    1
}

/// Input details from storage for transaction creation.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct StorageCreateTransactionInput {
    pub vin: u32,
    pub source_txid: String,
    pub source_vout: u32,
    pub source_satoshis: u64,
    pub source_locking_script: String,
    pub source_transaction: Option<Vec<u8>>,
    pub unlocking_script_length: u32,
    #[serde(default)]
    pub provided_by: StorageProvidedBy,
    #[serde(default)]
    pub input_type: String,
    pub spending_description: Option<String>,
    pub derivation_prefix: Option<String>,
    pub derivation_suffix: Option<String>,
    pub sender_identity_key: Option<String>,
}

/// Output details from storage for transaction creation.
#[derive(Default, Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageCreateTransactionOutput {
    pub vout: u32,
    pub satoshis: u64,
    pub locking_script: String,
    pub provided_by: StorageProvidedBy,
    pub purpose: Option<String>,
    pub derivation_suffix: Option<String>,
    pub basket: Option<String>,
    pub tags: Vec<String>,
    pub output_description: Option<String>,
    pub custom_instructions: Option<String>,
}

/// Indicates who provided the input/output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum StorageProvidedBy {
    #[default]
    You,
    Storage,
    YouAndStorage,
}

/// Arguments for processAction.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageProcessActionArgs {
    pub is_new_tx: bool,
    pub is_send_with: bool,
    pub is_no_send: bool,
    pub is_delayed: bool,
    pub reference: Option<String>,
    pub txid: Option<String>,
    /// Raw transaction bytes - serializes as JSON array of numbers (not hex string)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_tx: Option<Vec<u8>>,
    pub send_with: Vec<String>,
}

impl StorageProcessActionArgs {
    /// The txid of a new action the store keeps and nobody sends: its caller
    /// alone is given the signed bytes.
    #[cfg(feature = "sqlite")]
    pub(crate) fn returned_unsent(&self) -> Option<&str> {
        let kept = self.is_new_tx && self.is_no_send && !self.is_send_with;
        self.txid.as_deref().filter(|_| kept)
    }
}

/// Results from processAction.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageProcessActionResults {
    pub send_with_results: Option<Vec<SendWithResult>>,
    pub not_delayed_results: Option<Vec<ReviewActionResult>>,
    pub log: Option<String>,
    /// The bundle of the action just signed, where the store cut the one it was
    /// made with at a proof that came since: what is handed on and posted in
    /// its place. `None`: that one stands. Never on the wire, so a remote store
    /// says nothing of it.
    #[serde(skip)]
    pub input_beef: Option<Vec<u8>>,
}

/// The signer `createAction` runs inside its one write transaction
/// (bsv-wallet-cli #44): the unsigned template in, the signed raw transaction
/// out. Local CPU only: it awaits nothing and reaches no network.
pub type DoorSigner<'a> = dyn Fn(&StorageCreateActionResult) -> Result<Vec<u8>> + Send + Sync + 'a;

/// Sign and process within `createAction`'s door.
pub struct SignAndProcess<'a> {
    /// Signs the template.
    pub sign: &'a DoorSigner<'a>,
    /// processAction's flags (`is_no_send`, `is_delayed`, `is_send_with`,
    /// `send_with`); the door sets `is_new_tx`, `reference`, `txid` and
    /// `raw_tx`.
    pub process: StorageProcessActionArgs,
}

/// What `createAction`'s door does beyond the create step.
#[derive(Default)]
pub struct CreateActionDoor<'a> {
    /// The change coins (output ids) the host offers: the allocation picks
    /// from these only, and a shortfall among them refuses
    /// `InsufficientFunds`. `None`: every change coin of the default basket.
    pub offer: Option<&'a [i64]>,
    /// The change coins (output ids) the action must spend (#353): each is
    /// allocated ahead of the pick and counts toward the target, or the
    /// call refuses it by name (outside the offer, named twice, not this
    /// user's, not wallet-managed change, spent or reserved, or a received
    /// coin the store's `ReceivedTake` does not give this action). Empty: the
    /// pick alone, as before.
    pub must_spend: &'a [i64],
    /// Sign and process in the create step's own write transaction: one
    /// commit, then the caller broadcasts. `None`, or a template with no
    /// inputs: the create step only (the template for a later `signAction`).
    pub sign_and_process: Option<SignAndProcess<'a>>,
}

/// The signed transaction the door processed.
#[derive(Debug, Clone)]
pub struct DoorProcessed {
    pub txid: String,
    pub raw_tx: Vec<u8>,
    pub results: StorageProcessActionResults,
}

/// What `createAction`'s door committed.
#[derive(Debug, Clone)]
pub struct CreateActionDone {
    pub created: StorageCreateActionResult,
    /// `Some` when the door signed and processed.
    pub processed: Option<DoorProcessed>,
}

/// A refusal of `createAction`'s door, by the step that refused.
#[derive(Debug)]
pub enum DoorRefusal {
    /// The create step (the pre-check, the allocation, the BEEF) or the
    /// door's begin or commit.
    Create(Error),
    /// The signer.
    Sign(Error),
    /// processAction's writes.
    Process(Error),
}

impl DoorRefusal {
    /// The refusal's error, whichever step refused.
    pub fn into_error(self) -> Error {
        match self {
            DoorRefusal::Create(e) | DoorRefusal::Sign(e) | DoorRefusal::Process(e) => e,
        }
    }
}

impl From<Error> for DoorRefusal {
    fn from(e: Error) -> Self {
        DoorRefusal::Create(e)
    }
}

/// A busy answer from a step after another step committed (or after a post
/// to a third party) is not the "nothing written, repeat it" `StoreBusy`
/// promises: it becomes a `StorageError`.
pub(crate) fn not_busy(e: Error) -> Error {
    match e {
        e @ Error::StoreBusy { .. } => Error::StorageError(e.to_string()),
        e => e,
    }
}

/// Result of sending a transaction.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendWithResult {
    pub txid: String,
    pub status: String,
}

/// Result of reviewing an action (non-delayed broadcast).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewActionResult {
    pub txid: String,
    pub status: ReviewActionResultStatus,
    /// The transactions that spend the same coin, by txid.
    pub competing_txs: Option<Vec<String>>,
    /// A BEEF of the competing transaction. `createAction`'s review of a coin
    /// another action of the wallet spends carries its bytes where they have
    /// left the wallet, and otherwise its txid alone.
    pub competing_beef: Option<Vec<u8>>,
}

/// Status of a reviewed action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReviewActionResultStatus {
    Success,
    DoubleSpend,
    ServiceError,
    InvalidTx,
}

/// Result from internalizeAction with storage-specific details. Whether the
/// payment was taken, is held or failed is [`Self::answer`]'s to say.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageInternalizeActionResult {
    /// The SDK's result. `accepted` is the wire's constant, `true` for every
    /// presentation the store answered, a held or a failed one too, and never
    /// the verdict: the verdict is [`Self::answer`].
    #[serde(flatten)]
    pub base: InternalizeActionResult,
    /// True if internalizing outputs on an existing transaction.
    pub is_merge: bool,
    /// TXID of the transaction being internalized.
    pub txid: String,
    /// The presentation's amount: what it adds to the user's balance once the
    /// payment is taken, and counted in no balance until then.
    pub satoshis: i64,
    /// One result of the payment where it was not taken: `sending`, held, or
    /// `failed`. Read by [`Self::answer`].
    pub send_with_results: Option<Vec<SendWithResult>>,
    /// The review of such a payment: why it was not taken, and the
    /// competitors named. Read by [`Self::answer`].
    pub not_delayed_results: Option<Vec<ReviewActionResult>>,
}

// =============================================================================
// Sync Types
// =============================================================================

/// Arguments for requesting a sync chunk.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestSyncChunkArgs {
    /// Storage identity key of the source.
    pub from_storage_identity_key: String,
    /// Storage identity key of the destination.
    pub to_storage_identity_key: String,
    /// Identity key of the user being synced.
    pub identity_key: String,
    /// Only include items updated after this time.
    pub since: Option<DateTime<Utc>>,
    /// Rough size limit for the response.
    pub max_rough_size: u32,
    /// Maximum number of items to return.
    pub max_items: u32,
    /// Offsets for each entity type.
    pub offsets: Vec<SyncOffset>,
}

/// Offset for a specific entity type during sync.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncOffset {
    pub name: String,
    pub offset: u32,
}

/// A chunk of data for synchronization.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncChunk {
    pub from_storage_identity_key: String,
    pub to_storage_identity_key: String,
    pub user_identity_key: String,

    pub user: Option<TableUser>,
    pub proven_txs: Option<Vec<TableProvenTx>>,
    pub proven_tx_reqs: Option<Vec<TableProvenTxReq>>,
    pub output_baskets: Option<Vec<TableOutputBasket>>,
    pub tx_labels: Option<Vec<TableTxLabel>>,
    pub output_tags: Option<Vec<TableOutputTag>>,
    pub transactions: Option<Vec<TableTransaction>>,
    pub tx_label_maps: Option<Vec<TableTxLabelMap>>,
    pub commissions: Option<Vec<TableCommission>>,
    pub outputs: Option<Vec<TableOutput>>,
    pub output_tag_maps: Option<Vec<TableOutputTagMap>>,
    pub certificates: Option<Vec<TableCertificate>>,
    pub certificate_fields: Option<Vec<TableCertificateField>>,
}

/// Result of processing a sync chunk.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessSyncChunkResult {
    /// Whether sync is complete.
    pub done: bool,
    /// Maximum updated_at time seen.
    pub max_updated_at: Option<DateTime<Utc>>,
    /// Number of records updated.
    pub updates: u32,
    /// Number of records inserted.
    pub inserts: u32,
    /// Error if any occurred.
    pub error: Option<String>,
}

// =============================================================================
// Storage Operation Types
// =============================================================================

/// Parameters for purging old data.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PurgeParams {
    pub max_age_days: u32,
    pub purge_completed: bool,
    pub purge_failed: bool,
}

/// Results from a purge operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PurgeResults {
    pub count: u32,
    pub log: String,
}

/// What a store knows of the posts of one transaction of its wallet (#945):
/// whether its bytes were ever written as leaving for a broadcaster, and what
/// each broadcaster said of them. Three states: never posted
/// (`written_as_leaving` false), posted and not known (`unanswered`), posted
/// and answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PostRecord {
    /// The transaction's txid; empty for an action that has none yet.
    pub txid: String,
    /// The store wrote, ahead of a post, that the bytes were leaving. `false`
    /// is "no record", not "never posted": a version from before the record
    /// posts and writes none.
    pub written_as_leaving: bool,
    /// What a broadcaster holds of it is not known: a post of it is in
    /// flight in this process, no post of it that was out alone has
    /// reported its words since one was last written as leaving (the call
    /// failed, the process ended first, another post of it or one that
    /// carried it was out too), no broadcaster is on record, or one on
    /// record is kept as silent.
    pub unanswered: bool,
    /// A post of it is in flight in this process now: its words are still to
    /// come, and a host that waits for them reads again. `unanswered` with
    /// this `false` is a post that ended, or was cut off, with something not
    /// known: only a later post settles it. The process that asks knows its
    /// own posts alone.
    #[serde(default)]
    pub in_flight: bool,
    /// A post of it, or one that carried it, was written as leaving and no
    /// post of it that was out alone has reported since: `answers` may be
    /// older than that post, and say nothing of it. `false` beside
    /// `unanswered`: the words are those of the last post, one of them silent
    /// (or none named a broadcaster).
    #[serde(default)]
    pub unreported: bool,
    /// When the last post of it, or that carried it, was written as leaving;
    /// a word whose `recorded_at` is before it is of an earlier post. `None`
    /// where none is on record, or an earlier version wrote it. For a reader:
    /// no rule of the store reads a time.
    #[serde(default)]
    pub last_started_at: Option<DateTime<Utc>>,
    /// Each broadcaster on record, once, by its name, with the word kept of
    /// it: one that does not keep nothing stands until the broadcaster
    /// refuses a post of the transaction that is out alone.
    pub answers: Vec<PostAnswer>,
}

/// One broadcaster's recorded word about a transaction it was posted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PostAnswer {
    /// The broadcaster's one name: the one its results carry.
    pub broadcaster: String,
    /// What it said of the transaction: its status for it (`success`, a
    /// rejection code, `rejected`), `doubleSpend`, `orphanMempool` or
    /// `serviceError`. `None` where it was silent: its call erred, or its
    /// answer had no entry for the transaction.
    pub answer: Option<String>,
    /// The broadcaster holds none of the transaction after its answer, as
    /// its provider says (`PostTxResultForTxid::holding`, #1021), apart from
    /// the word in `answer`: an explorer's node that refuses a
    /// `doubleSpend` keeps nothing of it, where ARC and Arcade keep one
    /// contending. A take, "already known", an answer that is no word about
    /// the transaction and silence are not.
    pub keeps_nothing: bool,
    /// When this word was recorded, by the clock of the process that recorded
    /// it: a word that stands against a later refusal keeps its own time.
    /// `None` where an earlier version wrote it. For a reader, as
    /// [`PostRecord::last_started_at`].
    #[serde(default)]
    pub recorded_at: Option<DateTime<Utc>>,
}

impl PostRecord {
    /// Why the bytes may still be with a broadcaster, or `None`: no post is
    /// in flight and nothing was written as leaving, or none is in flight,
    /// the last post was out alone and reported, and every broadcaster on
    /// record (there is one) keeps nothing. `abortAction` refuses on a
    /// `Some`.
    pub fn left(&self) -> Option<String> {
        if self.unanswered {
            return Some("handed to a broadcaster, with no answer on record".to_string());
        }
        if !self.written_as_leaving {
            return None;
        }
        let held = self.answers.iter().find(|answer| !answer.keeps_nothing)?;
        Some(format!(
            "handed to {}, which answered '{}'",
            held.broadcaster,
            held.answer.as_deref().unwrap_or_default()
        ))
    }

    /// Whether [`Self::left`] names a reason.
    pub fn may_have_left(&self) -> bool {
        self.left().is_some()
    }
}

/// Result from reviewing storage status.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewStatusResult {
    pub log: String,
}

/// Result from admin statistics query.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminStatsResult {
    pub users: u32,
    pub transactions: u32,
    pub outputs: u32,
    pub certificates: u32,
    pub proven_txs: u32,
    pub proven_tx_reqs: u32,
}

// =============================================================================
// Wallet Storage Reader
// =============================================================================

/// Read-only storage operations.
///
/// This trait provides all read operations for wallet storage.
#[async_trait]
pub trait WalletStorageReader: Send + Sync {
    /// Check if storage is available and ready.
    fn is_available(&self) -> bool;

    /// Get current settings: an owned copy, so no caller holds a reference
    /// into a cache another handle may replace (review 4 G7 of
    /// bsv-wallet-cli #44).
    fn get_settings(&self) -> TableSettings;

    /// Get the wallet services instance.
    ///
    /// Returns an error if services have not been set via `set_services`.
    /// This is required for operations that need blockchain access:
    /// - BEEF verification via ChainTracker
    /// - Transaction broadcasting via postBeef
    /// - UTXO validation via isUtxo
    /// - Block header lookups
    fn get_services(&self) -> Result<Arc<dyn WalletServices>>;

    /// Find certificates matching criteria.
    async fn find_certificates(
        &self,
        auth: &AuthId,
        args: FindCertificatesArgs,
    ) -> Result<Vec<TableCertificate>>;

    /// Find output baskets matching criteria.
    async fn find_output_baskets(
        &self,
        auth: &AuthId,
        args: FindOutputBasketsArgs,
    ) -> Result<Vec<TableOutputBasket>>;

    /// Find outputs matching criteria.
    async fn find_outputs(&self, auth: &AuthId, args: FindOutputsArgs) -> Result<Vec<TableOutput>>;

    /// Find proven transaction requests.
    async fn find_proven_tx_reqs(
        &self,
        args: FindProvenTxReqsArgs,
    ) -> Result<Vec<TableProvenTxReq>>;

    /// The post record of one transaction of the wallet's, named by its txid
    /// or its reference (#945): whether its bytes were written as leaving and
    /// what each broadcaster answered. It reads only and asks no service. A
    /// storage that keeps no such record answers `InvalidOperation`, and so
    /// does a remote store (`StorageClient`): the storage wire has no method
    /// for it, and none is sent.
    async fn post_record(&self, auth: &AuthId, of: &str) -> Result<PostRecord> {
        let _ = (auth, of);
        Err(crate::Error::InvalidOperation(
            "this storage does not answer the post record of a transaction".to_string(),
        ))
    }

    /// Where the received payment `txid` stands (#1010): held, taken or
    /// ended, the strongest word it stands on, and whether an action may
    /// spend its coin, from which word, and why not (#1102). `None` for a txid the
    /// wallet holds no received payment of. It reads only and asks no
    /// service. A storage that keeps no such record answers
    /// `InvalidOperation`, and so does a remote store (`StorageClient`): the
    /// storage wire has no method for it, and none is sent.
    async fn received_standing(
        &self,
        auth: &AuthId,
        txid: &str,
    ) -> Result<Option<crate::storage::ReceivedStanding>> {
        let _ = (auth, txid);
        Err(crate::Error::InvalidOperation(
            "this storage does not answer where a received payment stands".to_string(),
        ))
    }

    /// Where the payment `of`, an action's reference or its txid, stands
    /// (#1094): its state, what its person may do and why no more, and what
    /// each service said of it. It is of the row that `abortAction` finds by
    /// `of`: where a store holds two rows of one txid the first of them, named
    /// by the answer's reference. `None` where that is no payment the wallet
    /// made, a received one among them. ONLY [`crate::storage::SentMay::PayAgain`]
    /// says that a second payment is safe, and only a checked proof of another
    /// transaction, as deep as the store asks, that spends a coin of the
    /// payment or of one it is built on has it answered. It reads only, asks
    /// no service and decides nothing: where it answers that the abort is open, `abortAction`
    /// asks again in its own write. A storage that keeps no such record
    /// answers `InvalidOperation`, and so does a remote store
    /// (`StorageClient`): the storage wire has no method for it, and none is
    /// sent.
    async fn sent_standing(
        &self,
        auth: &AuthId,
        of: &str,
    ) -> Result<Option<crate::storage::SentStanding>> {
        let _ = (auth, of);
        Err(crate::Error::InvalidOperation(
            "this storage does not answer where a sent payment stands".to_string(),
        ))
    }

    /// Every received payment of the wallet that stands (#1102), the oldest
    /// first: held or taken, not ended, the mined ones among them. Of each,
    /// its txid, the amount of its coins that `listOutputs` counts once it is
    /// taken, what [`Self::received_standing`] answers of it (which are
    /// counted, which an action may spend, and why the others wait), and the
    /// wallet's own change that waits for it. It reads only and asks no
    /// service. A storage that keeps no such record answers
    /// `InvalidOperation`, and so does a remote store (`StorageClient`).
    async fn received_payments(
        &self,
        auth: &AuthId,
    ) -> Result<Vec<crate::storage::ReceivedPayment>> {
        let _ = auth;
        Err(crate::Error::InvalidOperation(
            "this storage does not answer where a received payment stands".to_string(),
        ))
    }

    /// Find transactions matching criteria.
    async fn find_transactions(&self, args: FindTransactionsArgs) -> Result<Vec<TableTransaction>>;

    /// List actions (transactions) for the user.
    async fn list_actions(&self, auth: &AuthId, args: ListActionsArgs)
        -> Result<ListActionsResult>;

    /// List certificates for the user.
    async fn list_certificates(
        &self,
        auth: &AuthId,
        args: ListCertificatesArgs,
    ) -> Result<ListCertificatesResult>;

    /// List outputs for the user.
    async fn list_outputs(&self, auth: &AuthId, args: ListOutputsArgs)
        -> Result<ListOutputsResult>;
}

// =============================================================================
// Wallet Storage Writer
// =============================================================================

/// Write operations for wallet storage.
///
/// Extends `WalletStorageReader` with write capabilities.
#[async_trait]
pub trait WalletStorageWriter: WalletStorageReader {
    /// Initialize storage and return settings.
    async fn make_available(&self) -> Result<TableSettings>;

    /// Run database migrations.
    async fn migrate(&self, storage_name: &str, storage_identity_key: &str) -> Result<String>;

    /// Destroy the storage (delete all data), whoever's it is: the call names
    /// nobody, so it is for the one who owns the storage itself. A wallet, or
    /// whoever acts for an identity, calls [`destroy_for`](Self::destroy_for).
    async fn destroy(&self) -> Result<()>;

    /// Destroy the storage for `identity_key`: refused
    /// (`Error::SharedStore`), nothing deleted, where another user holds a
    /// wallet in it.
    ///
    /// `StorageSqlx` asks in the write that deletes, so nobody comes to hold
    /// one in between. The default, for a host's own storage type, asks by
    /// `find_or_insert_user` and then destroys; one that forwards to a store
    /// forwards this call too. A remote store (`StorageClient`) sends its
    /// `destroy` alone: whose the store is, is its server's to ask.
    async fn destroy_for(&self, identity_key: &str) -> Result<()> {
        self.find_or_insert_user(identity_key).await?;
        self.destroy().await
    }

    /// Find or create a user by identity key.
    async fn find_or_insert_user(&self, identity_key: &str) -> Result<(TableUser, bool)>;

    /// Abort an in-progress action.
    async fn abort_action(&self, auth: &AuthId, args: AbortActionArgs)
        -> Result<AbortActionResult>;

    /// Create a new action (transaction).
    async fn create_action(
        &self,
        auth: &AuthId,
        args: bsv_rs::wallet::CreateActionArgs,
    ) -> Result<StorageCreateActionResult>;

    /// Process an action after signing.
    async fn process_action(
        &self,
        auth: &AuthId,
        args: StorageProcessActionArgs,
    ) -> Result<StorageProcessActionResults>;

    /// `createAction`'s door: the create step and, with `sign_and_process`,
    /// the signing and processAction's writes. A storage that can (the
    /// SQL storage) does it all in one write transaction, so a refusal
    /// leaves nothing written. This default runs `create_action`, the signer
    /// and `process_action` as separate steps, aborting the action when the
    /// signer refuses or the process step refuses the signed transaction
    /// itself (`Error::TransactionRefused`); any other process error ends
    /// nothing, the action left as the store holds it (#980; a busy there is
    /// a `StorageError`: the create step wrote). It asks for the bytes of
    /// every input's source, which the signer checks: `create_action` is
    /// called without `returnTXIDOnly` and `knownTxids`, and what it created
    /// is answered whole, for the caller of this door to trim. It refuses an
    /// `offer` and a
    /// `must_spend` list, which it cannot enforce.
    async fn create_action_at_door(
        &self,
        auth: &AuthId,
        args: bsv_rs::wallet::CreateActionArgs,
        door: CreateActionDoor<'_>,
    ) -> std::result::Result<CreateActionDone, DoorRefusal> {
        if door.offer.is_some() {
            return Err(DoorRefusal::Create(Error::InvalidOperation(
                "this storage cannot restrict createAction to an offer".to_string(),
            )));
        }
        if !door.must_spend.is_empty() {
            return Err(DoorRefusal::Create(Error::InvalidOperation(
                "this storage cannot allocate a must-spend list".to_string(),
            )));
        }
        let named = super::draft_sources::Named::of(&args);
        let args = super::draft_sources::asking_them_whole(args);
        let mut created = self.create_action(auth, args).await?;
        named.complete(self, &mut created).await;
        // A template with no inputs is not signed (the caller signs it).
        let Some(then) = door.sign_and_process.filter(|_| !created.inputs.is_empty()) else {
            return Ok(CreateActionDone {
                created,
                processed: None,
            });
        };
        let abort = |why: &Error| {
            tracing::error!(reference = %created.reference, error = %why, "createAction's sign or process step refused; aborting the action to release its coins");
            self.abort_action(
                auth,
                AbortActionArgs {
                    reference: created.reference.clone(),
                },
            )
        };
        let raw_tx = match (then.sign)(&created) {
            Ok(raw_tx) => raw_tx,
            Err(e) => {
                let e = match abort(&e).await {
                    Ok(answer) if answer.aborted => e.released(),
                    Ok(_) => {
                        tracing::error!(reference = %created.reference, "The abort after a signing error answered that it aborted nothing");
                        e
                    }
                    Err(abort_err) => {
                        tracing::error!(reference = %created.reference, error = %abort_err, "Failed to abort transaction after signing error");
                        e
                    }
                };
                return Err(DoorRefusal::Sign(not_busy(e)));
            }
        };
        let txid = {
            let mut hash = bsv_rs::primitives::sha256d(&raw_tx);
            hash.reverse();
            hex::encode(hash)
        };
        let process = StorageProcessActionArgs {
            is_new_tx: true,
            reference: Some(created.reference.clone()),
            txid: Some(txid.clone()),
            raw_tx: Some(raw_tx.clone()),
            ..then.process
        };
        match self.process_action(auth, process).await {
            Ok(results) => Ok(CreateActionDone {
                created,
                processed: Some(DoorProcessed {
                    txid,
                    raw_tx,
                    results,
                }),
            }),
            Err(e) => {
                if !matches!(e, Error::TransactionRefused(_)) {
                    tracing::warn!(reference = %created.reference, error = %e, "createAction's process step was not answered with a refusal of the transaction; the action is left as the store holds it");
                } else if let Err(abort_err) = abort(&e).await {
                    tracing::error!(reference = %created.reference, error = %abort_err, "Failed to abort transaction after process error");
                }
                Err(DoorRefusal::Process(not_busy(e)))
            }
        }
    }

    /// Internalize an external action.
    async fn internalize_action(
        &self,
        auth: &AuthId,
        args: InternalizeActionArgs,
    ) -> Result<StorageInternalizeActionResult>;

    /// Mark an internalized transaction as failed after broadcast failure.
    ///
    /// Sets tx status to 'failed', marks created outputs as unspendable,
    /// and sets proven_tx_req to 'invalid'. This prevents ghost UTXOs from
    /// poisoning subsequent transactions.
    async fn mark_internalized_tx_failed(&self, txid: &str) -> Result<()>;

    /// Insert a certificate.
    async fn insert_certificate(&self, auth: &AuthId, certificate: TableCertificate)
        -> Result<i64>;

    /// Insert a certificate field.
    async fn insert_certificate_field(
        &self,
        auth: &AuthId,
        field: TableCertificateField,
    ) -> Result<i64>;

    /// Insert a certificate and its fields, all or nothing (the reference's
    /// `insertCertificateAuth` with a `TableCertificateX`): every field's
    /// `certificate_id` is the new certificate's. Returns the certificate's
    /// id. A busy here wrote nothing (bsv-wallet-cli #44 review 4 G1: a
    /// certificate row committed without its fields could never be
    /// acquired again).
    async fn insert_certificate_with_fields(
        &self,
        auth: &AuthId,
        certificate: TableCertificate,
        fields: Vec<TableCertificateField>,
    ) -> Result<i64>;

    /// Relinquish (release) a certificate.
    async fn relinquish_certificate(
        &self,
        auth: &AuthId,
        args: RelinquishCertificateArgs,
    ) -> Result<i64>;

    /// Relinquish (release) an output.
    async fn relinquish_output(&self, auth: &AuthId, args: RelinquishOutputArgs) -> Result<i64>;

    /// Update transaction status after broadcast attempt.
    ///
    /// This method is called by the wallet layer after attempting to broadcast a transaction.
    /// It updates the transaction and proven_tx_req statuses based on the classified outcome.
    ///
    /// - Success: tx→'unproven', req→'unmined'
    /// - Every other outcome (ServiceError, OrphanMempool, InvalidTx, DoubleSpend): a
    ///   broadcaster's word is a hint (bsv-stack-lean #66). The tx stays 'sending' with its
    ///   inputs locked and its change kept, the req is left 'unsent' for the re-ask on the
    ///   send-waiting cadence with the word on its history, and a competitor the word names
    ///   is queued for a proof ask. A status source holding the tx promotes it as a success.
    ///   No word is written: a proof, a competitor's checked proof or the host's explicit
    ///   retire ends it.
    ///
    /// # Arguments
    /// * `txid` - The transaction ID
    /// * `outcome` - The classified broadcast result
    async fn update_transaction_status_after_broadcast(
        &self,
        txid: &str,
        outcome: &crate::storage::broadcast::BroadcastOutcome,
    ) -> Result<()>;

    /// Update the statuses after a post from the wallet, the one-call
    /// composition's (createAction with signAndProcess) or `sign_action`'s
    /// (#330), with the broadcasters' per-instance results
    /// (`WalletServices::post_beef`'s answer) or the post's own fault when no
    /// broadcaster answered (#187, the owner's ruling 18.5 (a)). A storage
    /// keeping request histories writes the `processActionPost` note the
    /// door's post path writes, as every post in the reference writes its
    /// notes through `shareReqsWithWorld`; then the statuses move as
    /// [`update_transaction_status_after_broadcast`](Self::update_transaction_status_after_broadcast).
    /// The default writes no note and only moves the statuses.
    async fn update_transaction_status_after_post(
        &self,
        txid: &str,
        outcome: &crate::storage::broadcast::BroadcastOutcome,
        words: &[crate::services::PostBeefResult],
        service_error: Option<&str>,
    ) -> Result<()> {
        let _ = (words, service_error);
        self.update_transaction_status_after_broadcast(txid, outcome)
            .await
    }

    /// Review storage status and clean up aged items.
    ///
    /// Checks for proven_tx_reqs and transactions that may need attention,
    /// and returns a log of what was found/processed.
    ///
    /// # Arguments
    /// * `auth` - The authenticated user
    /// * `aged_limit` - Items older than this are considered aged
    async fn review_status(
        &self,
        auth: &AuthId,
        aged_limit: DateTime<Utc>,
    ) -> Result<ReviewStatusResult>;

    /// Purge old data from storage.
    ///
    /// Removes completed and/or failed records older than the specified age.
    ///
    /// # Arguments
    /// * `auth` - The authenticated user
    /// * `params` - Parameters controlling what to purge
    async fn purge_data(&self, auth: &AuthId, params: PurgeParams) -> Result<PurgeResults>;

    /// Begin a new storage transaction scope.
    ///
    /// Returns a [`TrxToken`] that can be passed to subsequent storage operations
    /// to group them into a single atomic unit of work. The caller must eventually
    /// call [`commit_transaction`](Self::commit_transaction) or
    /// [`rollback_transaction`](Self::rollback_transaction) to close the scope.
    ///
    /// Mirrors TypeScript `beginStorageTransaction()`.
    async fn begin_transaction(&self) -> Result<TrxToken>;

    /// Commit a previously begun transaction scope.
    ///
    /// All operations performed under this [`TrxToken`] are made permanent.
    /// Returns an error if the token is unknown (already committed/rolled back
    /// or never created).
    async fn commit_transaction(&self, trx: TrxToken) -> Result<()>;

    /// Roll back a previously begun transaction scope.
    ///
    /// All operations performed under this [`TrxToken`] are discarded.
    /// Returns an error if the token is unknown (already committed/rolled back
    /// or never created).
    async fn rollback_transaction(&self, trx: TrxToken) -> Result<()>;
}

// =============================================================================
// Wallet Storage Sync
// =============================================================================

/// Synchronization operations between storages.
///
/// Extends `WalletStorageWriter` with sync capabilities.
#[async_trait]
pub trait WalletStorageSync: WalletStorageWriter {
    /// Find or create a sync state record.
    async fn find_or_insert_sync_state(
        &self,
        auth: &AuthId,
        storage_identity_key: &str,
        storage_name: &str,
    ) -> Result<(TableSyncState, bool)>;

    /// Set the active storage for a user.
    async fn set_active(&self, auth: &AuthId, new_active_storage_identity_key: &str)
        -> Result<i64>;

    /// Get a chunk of data for synchronization.
    async fn get_sync_chunk(&self, args: RequestSyncChunkArgs) -> Result<SyncChunk>;

    /// Process a received sync chunk, whole or not at all. The chunk's user
    /// must exist: call `find_or_insert_user` on this store first.
    async fn process_sync_chunk(
        &self,
        args: RequestSyncChunkArgs,
        chunk: SyncChunk,
    ) -> Result<ProcessSyncChunkResult>;

    /// Like [`process_sync_chunk`](Self::process_sync_chunk) but threads a
    /// persistent per-entity foreign→local id map across chunks, so child→parent
    /// references (output→transaction, output→basket, tx-label-maps, …) resolve
    /// even when parent and child land in different sync chunks.
    ///
    /// The default impl ignores the map and falls back to the per-chunk
    /// `process_sync_chunk` — correct for single-chunk syncs and for stores that
    /// don't apply locally (e.g. a client that forwards the chunk to a server
    /// that does its own mapping). Stores that apply chunks locally (e.g.
    /// `StorageSqlx`) override this to use the threaded map.
    async fn process_sync_chunk_mapped(
        &self,
        args: RequestSyncChunkArgs,
        chunk: SyncChunk,
        _sync_map: &mut SyncMap,
    ) -> Result<ProcessSyncChunkResult> {
        self.process_sync_chunk(args, chunk).await
    }
}

/// Persistent foreign→local id translation maps threaded across sync chunks.
/// Each map keys a source store's row id to the destination's local row id for
/// one entity type. Threading them across chunks (rather than rebuilding per
/// chunk) is what lets a child row resolve a parent that arrived in an earlier
/// chunk.
#[derive(Debug, Default, Clone)]
pub struct SyncMap {
    /// outputBasket: foreign basket_id → local basket_id.
    pub basket: HashMap<i64, i64>,
    /// txLabel: foreign label_id → local label_id.
    pub label: HashMap<i64, i64>,
    /// outputTag: foreign tag_id → local tag_id.
    pub tag: HashMap<i64, i64>,
    /// transaction: foreign transaction_id → local transaction_id.
    pub transaction: HashMap<i64, i64>,
    /// output: foreign output_id → local output_id.
    pub output: HashMap<i64, i64>,
    /// certificate: foreign certificate_id → local certificate_id.
    pub certificate: HashMap<i64, i64>,
}

// =============================================================================
// Wallet Storage Provider
// =============================================================================

/// Full storage provider interface.
///
/// This is the complete interface that storage implementations must provide.
/// It combines all read, write, and sync operations.
#[async_trait]
pub trait WalletStorageProvider: WalletStorageSync {
    /// Returns true if this can be extended to the full StorageProvider interface.
    fn is_storage_provider(&self) -> bool {
        true
    }

    /// Whether this storage's own `internalize_action` checks a received
    /// AtomicBEEF (its bytes, its structure, every transaction whole, every
    /// merkle root against a chain tracker and every unproven input's
    /// script) in the wallet's own process, before anything is stored. The
    /// wallet's `internalizeAction` checks the BEEF itself, with its
    /// services' chain tracker, before it calls a storage that answers
    /// false.
    ///
    /// The default is false: the wallet checks. `StorageSqlx` answers true;
    /// a storage client's door is a server's and takes the default;
    /// `WalletStorageManager` answers for its active store. A host's own
    /// storage type answers true only when its `internalize_action` runs
    /// that check, as a `StorageSqlx` it forwards to does.
    async fn checks_received_beef_in_process(&self) -> bool {
        false
    }

    /// A post of `txids`, the transactions its bundle carries whole, is
    /// about to be made by the caller and not by this storage (the wallet's
    /// own post, #945): the guard that says so. The caller takes it, over
    /// the payment it posts, before it asks the storage to write that post's
    /// start (`process_action`, the create door), holds it across the post
    /// and the report of its words, and drops it; it makes the calls that
    /// write the start and the words inside [`PostInFlight::present`](crate::storage::PostInFlight::present), by
    /// which the storage knows whose post they are. The storage's write of the
    /// start extends it to every transaction the bundle carries whole;
    /// [`PostInFlight::cover`](crate::storage::PostInFlight::cover) adds any other. While it lives a `StorageSqlx` refuses the abort
    /// of each and reads its post record `unanswered`. A post that
    /// presents no guard is not known to have been the only one out: no
    /// refusal of it makes the payment abortable, and its start leaves no
    /// other post in flight alone. It waits for nothing
    /// and writes nothing. The default holds nothing: a storage that knows
    /// nothing of posts in flight, and a remote store (`StorageClient`),
    /// which keeps its own record; `WalletStorageManager` asks its active
    /// store.
    async fn post_in_flight(&self, txids: &[String]) -> crate::storage::PostInFlight {
        let _ = txids;
        crate::storage::PostInFlight::inert()
    }

    /// Keep the least word a received payment is taken on, for this store
    /// and every handle on it, from the next take on. A call that changes
    /// what the store keeps says so in one warning (marker
    /// `received_take_changed`). The default storage,
    /// and a remote store, whose wire has no method for it, answer the
    /// default ([`ReceivedTake::Node`](crate::storage::ReceivedTake::Node))
    /// and refuse the others by name; nothing is sent.
    async fn set_received_take(&self, least: crate::storage::ReceivedTake) -> Result<()> {
        match least {
            crate::storage::ReceivedTake::Node => Ok(()),
            crate::storage::ReceivedTake::NodeCounted
            | crate::storage::ReceivedTake::CheckedProof => Err(crate::Error::InvalidOperation(
                "this storage does not keep the least word a received payment is taken on"
                    .to_string(),
            )),
        }
    }

    /// The least word this store takes a received payment on now, for every
    /// handle and process on it: what
    /// [`set_received_take`](Self::set_received_take) last kept, by whichever
    /// host. A store never given one answers the default
    /// ([`ReceivedTake::Node`](crate::storage::ReceivedTake::Node)), and so
    /// does a storage that keeps none, a remote store among them; nothing is
    /// sent.
    async fn received_take(&self) -> Result<crate::storage::ReceivedTake> {
        Ok(crate::storage::ReceivedTake::Node)
    }

    /// The start of a host's own post (#1020): `beef` is about to be handed
    /// to `post_beef` by the host itself, for `txids`. The storage takes the
    /// post's guard, reads from the bytes what the bundle carries whole, and
    /// writes the start as for a post of its own; the host posts the same
    /// bytes and txids only once this answers, and gives the answer to
    /// [`HostPost::report`](crate::storage::HostPost::report).
    ///
    /// `Error::FailedAncestor` names a payment of the wallet's that the post
    /// names or carries whole and that has ended (its txid is the named one
    /// where the payment itself was aborted): nothing is marked, and the host
    /// sends nothing. So for every other error: `Error::ValidationError` names
    /// one of `txids` whose bytes `beef` does not carry and of which the store
    /// holds anything (an action, a request, a proof). A txid the store holds
    /// nothing of, and a carried transaction that is not the wallet's, are no
    /// error and mark nothing: the post is about the payments held now, and
    /// its report writes about no other, whatever enters the store meanwhile.
    ///
    /// The default, and a remote store (`StorageClient`), refuse it with
    /// `Error::InvalidOperation` and write nothing: they keep no record a
    /// host's post could join. `WalletStorageManager` asks its active store.
    async fn host_post(
        &self,
        beef: &[u8],
        txids: &[String],
    ) -> Result<crate::storage::HostPost<'_>> {
        let _ = (beef, txids);
        Err(crate::Error::InvalidOperation(
            "this storage does not take a host's own post".to_string(),
        ))
    }

    /// The report of a host's own post, which
    /// [`HostPost::report`](crate::storage::HostPost::report) makes as that
    /// post's own; a host calls that. `named` are the transactions held at
    /// the start that the post was made for, `carried` the others the start
    /// marked, and `words` what `post_beef` answered. Of each of them every
    /// broadcaster's word is recorded, its own entry or silent, and of each
    /// of `named` the note and the statuses are written as after the store's
    /// own post. An error is a store's fault, and leaves none of them freer
    /// than before.
    ///
    /// The storages that refuse [`host_post`](Self::host_post) refuse this.
    async fn report_host_post(
        &self,
        named: &[String],
        carried: &[String],
        words: &[crate::services::PostBeefResult],
    ) -> Result<()> {
        let _ = (named, carried, words);
        Err(crate::Error::InvalidOperation(
            "this storage does not take a host's own post".to_string(),
        ))
    }

    /// Get the storage identity key (owned, as `get_settings`).
    fn storage_identity_key(&self) -> String;

    /// Get the storage name (owned, as `get_settings`).
    fn storage_name(&self) -> String;

    /// Set the wallet services instance.
    ///
    /// This must be called before any operations that require blockchain access:
    /// - createAction (BEEF verification)
    /// - processAction (BEEF verification, nLockTime checks)
    /// - internalizeAction (BEEF verification, header lookups)
    /// - Network broadcasting
    ///
    /// # Arguments
    /// * `services` - The wallet services to use for blockchain operations
    fn set_services(&self, services: Arc<dyn WalletServices>);

    /// The storage's persisted broadcast acceptance memory, if it keeps one
    /// (`StorageSqlx` does: the `broadcast_seen` / `broadcast_prefs`
    /// tables). The wallet and the monitor hand it to the services so
    /// broadcasts send each provider only what it has not already seen.
    fn broadcast_memory(
        &self,
    ) -> Option<Arc<dyn crate::services::broadcast_memory::BroadcastMemory>> {
        None
    }
}

// =============================================================================
// Storage Info
// =============================================================================

/// Information about a configured storage provider.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletStorageInfo {
    pub is_active: bool,
    pub is_enabled: bool,
    pub is_backup: bool,
    pub is_conflicting: bool,
    pub user_id: i64,
    pub storage_identity_key: String,
    pub storage_name: String,
    pub storage_class: String,
    pub endpoint_url: Option<String>,
}

// =============================================================================
// BEEF Verification
// =============================================================================

/// Mode for BEEF merkle proof verification.
///
/// Controls how BEEF (Background Evaluation Extended Format) transactions
/// are verified against the blockchain when internalizing or creating actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum BeefVerificationMode {
    /// Verify all BEEF merkle proofs against the chain.
    /// Returns error if any proof is invalid.
    #[default]
    Strict,

    /// Skip verification for transactions already known to this wallet.
    /// Only verify merkle proofs for new/unknown txids.
    TrustKnown,

    /// Disable BEEF verification entirely.
    /// Use when no ChainTracker is available or verification is handled elsewhere.
    Disabled,
}

// =============================================================================
// Monitor Storage
// =============================================================================

use std::time::Duration;

/// Status result for a synchronized transaction.
///
/// Returned by `synchronize_transaction_statuses` to report the outcome
/// for each transaction that was checked.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TxSynchronizedStatus {
    /// Transaction ID.
    pub txid: String,
    /// New status after synchronization.
    pub status: ProvenTxReqStatus,
    /// Block height if mined.
    pub block_height: Option<u32>,
    /// Block hash if mined.
    pub block_hash: Option<String>,
    /// Merkle root if mined.
    pub merkle_root: Option<String>,
    /// Encoded merkle path if mined.
    pub merkle_path: Option<Vec<u8>>,
}

/// Outcome of attempting to ingest a merkle proof for a transaction.
///
/// Returned by `StorageSqlx::ingest_merkle_proof`, which is the single
/// convergence point for every proof-delivery path (polling sync, Arcade
/// webhook, SSE-MINED-triggered fetch, relay drain).
#[derive(Debug, Clone)]
pub enum ProofIngestOutcome {
    /// Proof validated against the ChainTracker and stored; the
    /// proven_tx_req and transaction records were completed.
    Ingested(TxSynchronizedStatus),
    /// The BUMP parsed but its computed merkle root was rejected by the
    /// ChainTracker for the claimed block height. Do NOT store.
    InvalidMerkleRoot {
        /// The root computed from the supplied BUMP.
        computed_root: String,
    },
    /// The block is newer than the last header the monitor watched stay the
    /// chain tip for a full cycle (the proof LAG, ts-stack's
    /// `TaskCheckForProofs.maxAcceptableHeight`), or no header has been
    /// processed yet (`processed_height` 0: the gate is CLOSED). Not stored
    /// and never an attempt: the fetch path re-presents it once the header
    /// has aged. This is what keeps an orphan's proof out of `proven_txs`
    /// (2026-09-07: a 34 MB block at 965771 lost to a 58-tx block within
    /// seconds).
    DeferredAboveProcessedHeight {
        /// The block the proof claims.
        block_height: u32,
        /// The highest height whose proofs may be stored right now.
        processed_height: u32,
    },
    /// The supplied merkle path could not be parsed, or the root could not
    /// be computed for this txid.
    InvalidProof(String),
    /// The ChainTracker errored (transient) — retry later.
    TrackerError(String),
    /// No ChainTracker is wired into the storage, so the root cannot be
    /// checked against the active chain: nothing is stored and no attempt
    /// is counted. The reference has no unchecked path either: its
    /// `getChainTracker` throws when none is configured and
    /// `validateCanonicalMerklePathResult` keeps a path only when
    /// `isValidRootForHeight` answers true (ts-stack@fb1b2da
    /// packages/wallet/wallet-toolbox/src/services/Services.ts:267-275,
    /// services/getCanonicalMerklePath.ts:39). Before this variant such a
    /// proof was stored as proven with a debug log (bsv-stack-lean #35, P0-1).
    TrackerUnavailable,
}

/// One stored proof's anchor: the block a `proven_txs` row claims (M19 R1).
///
/// `block_hash` is empty for rows written by `internalize_action` before
/// 0.3.65 (the validated bump carried no hash) and for rows written since
/// when the header at that height could not be read; compare by
/// `merkle_root` when the hash is empty, by both otherwise. The review task
/// backfills an empty hash once the row's root is canonical.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvenTxAnchor {
    pub txid: String,
    pub height: u32,
    pub block_hash: String,
    pub merkle_root: String,
}

/// The header task's persisted state (the reference's `TaskNewHeader`
/// fields plus the ring of recent tips): the last observed tip, the header
/// waiting to survive one cycle, and the last few `(height, hash)` tips in
/// observation order. Persisted by `StorageSqlx` in `monitor_state`
/// (migration 004) so a one-shot process conforms across runs.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HeaderTrackerState {
    /// The most recent chain tip observed, `(height, hash)`.
    pub last: Option<(u32, String)>,
    /// The header queued to be processed once it has stayed the tip for a
    /// full cycle.
    pub queued: Option<(u32, String)>,
    /// The ring of recent tips, oldest first.
    pub ring: Vec<(u32, String)>,
}

/// Whether a monitor task whose last run the store keeps runs now, as
/// [`MonitorStorage::claim_task_run`] answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskTurn {
    /// The store keeps no last run: the task's host has its own schedule alone.
    NotKept,
    /// It runs now, and when it is due after that is on record.
    Taken,
    /// It ran less than its interval ago, and is due after this long.
    DueIn(Duration),
}

/// Storage operations used by the monitor daemon.
///
/// This trait provides dedicated methods for background monitoring tasks.
/// Each method encapsulates the full logic for a monitor operation:
/// querying the database, calling external services, and updating records.
///
/// The trait mirrors Go's `MonitoredStorage` interface.
#[async_trait]
pub trait MonitorStorage: WalletStorageProvider {
    /// The proof LAG gate (ts-stack `TaskCheckForProofs.maxAcceptableHeight`):
    /// the highest block height whose merkle proofs may be stored right now,
    /// set by the header task once a header has remained the chain tip for a
    /// full cycle. `0` is CLOSED: every proof is deferred, never stored and
    /// never an attempt, exactly as the reference processes nothing while its
    /// `maxAcceptableHeight` is undefined. `StorageSqlx` persists it as ONE
    /// row in `monitor_state` (migration 004) that every instance and every
    /// process opened on the same database reads. The default is for
    /// backends that never store proofs themselves.
    async fn max_acceptable_proof_height(&self) -> Result<u32> {
        Ok(0)
    }

    /// Set the proof LAG gate (see `max_acceptable_proof_height`).
    async fn set_max_acceptable_proof_height(&self, height: u32) -> Result<()> {
        let _ = height;
        Ok(())
    }

    /// The header task's persisted state, if the backend keeps one.
    async fn load_header_tracker_state(&self) -> Result<Option<HeaderTrackerState>> {
        Ok(None)
    }

    /// Persist the header task's state (see `load_header_tracker_state`).
    async fn save_header_tracker_state(&self, state: &HeaderTrackerState) -> Result<()> {
        let _ = state;
        Ok(())
    }

    /// Takes the next run of `task`, one that runs once in `every` however often
    /// its host restarts and however many hosts there are: where its last run is
    /// absent or that long ago, the write that reads it makes it due next after
    /// `again`. A run that did what it is for keeps its turn for all of `every`
    /// ([`Self::keep_task_run`]); one that was cut short, or that nobody
    /// answered, is due after `again`.
    async fn claim_task_run(
        &self,
        task: &str,
        every: Duration,
        again: Duration,
    ) -> Result<TaskTurn> {
        let _ = (task, every, again);
        Ok(TaskTurn::NotKept)
    }

    /// Now is written as the last run of `task` ([`Self::claim_task_run`]).
    async fn keep_task_run(&self, task: &str) -> Result<()> {
        let _ = task;
        Ok(())
    }

    /// Every stored proof anchored to `block_hash` (M19 R1: the reorg task's
    /// input for a deactivated header).
    async fn find_proven_txs_by_block_hash(&self, block_hash: &str) -> Result<Vec<ProvenTxAnchor>> {
        let _ = block_hash;
        Err(Error::StorageError(
            "find_proven_txs_by_block_hash is not supported by this storage".to_string(),
        ))
    }

    /// Every stored proof with `min_height <= height <= max_height` (M19 R1: the
    /// lagged audit's input).
    async fn find_proven_txs_in_heights(
        &self,
        min_height: u32,
        max_height: u32,
    ) -> Result<Vec<ProvenTxAnchor>> {
        let _ = (min_height, max_height);
        Err(Error::StorageError(
            "find_proven_txs_in_heights is not supported by this storage".to_string(),
        ))
    }

    /// Demote a stored proof whose root is gone from the wallet's headers:
    /// REVERT TO THE PRE-PROOF STATE with the bytes preserved, in one
    /// transaction. The `proven_tx_reqs` row goes back to `unmined` (attempts
    /// 0, no proof link; re-created with the proof row's raw bytes when the
    /// purge had deleted it), every linked transaction goes back to
    /// `unproven` (still spendable, still listed: "confirming"), the terminal
    /// `mined` broadcast memory is forgotten, and the `proven_txs` row is
    /// deleted last. No input is released and nothing is failed. Nothing is
    /// lost, only re-proved by `check_for_proofs`. Returns whether a row
    /// existed.
    ///
    /// The reference never demotes (a stale proof is retained and retried,
    /// and the transaction stays `completed`); ours demotes when the local
    /// header read finds the stored root gone (the stack's ruling 5 of
    /// 2026-10-20; `docs/REORG-DIVERGENCES.md`).
    async fn demote_stale_proof(&self, txid: &str) -> Result<bool> {
        let _ = txid;
        Err(Error::StorageError(
            "demote_stale_proof is not supported by this storage".to_string(),
        ))
    }

    /// Announce, once, a transaction whose proof was lost and which no
    /// broadcaster knows (the stack's ruling 7d of 2026-10-20). The BEEF is
    /// rebuilt from storage as for a broadcast and posted one time. No
    /// status moves on any answer: a refusal is written on the request's
    /// history and a competitor a double-spend word names is queued for the
    /// proof ask, so the action is failed only on that competitor's checked
    /// proof. The caller makes the one call per stale episode. A transaction
    /// with no row a broadcaster may have taken (`unproven`, `sending`,
    /// `completed`) is not posted: `InvalidOperation`.
    async fn announce_lost_proof(&self, txid: &str) -> Result<crate::storage::BroadcastOutcome> {
        let _ = txid;
        Err(Error::StorageError(
            "announce_lost_proof is not supported by this storage".to_string(),
        ))
    }

    /// Write a broadcaster's refusal of a transaction whose proof was lost
    /// on its request's history (ruling 7d). No status moves.
    async fn note_lost_proof_refusal(&self, txid: &str, verdict: &str) -> Result<()> {
        let _ = (txid, verdict);
        Err(Error::StorageError(
            "note_lost_proof_refusal is not supported by this storage".to_string(),
        ))
    }

    /// Fill an EMPTY stored `block_hash` for `txid`'s proof (a row written
    /// without a header in hand); the review task calls it once the row's
    /// merkle root equals the canonical root at its height. Returns whether
    /// a row was filled.
    async fn set_proven_tx_block_hash_if_empty(
        &self,
        txid: &str,
        block_hash: &str,
    ) -> Result<bool> {
        let _ = (txid, block_hash);
        Err(Error::StorageError(
            "set_proven_tx_block_hash_if_empty is not supported by this storage".to_string(),
        ))
    }

    /// Set the host's pace for offering a payment again
    /// (`Monitor::with_offer_pace`). Refused where
    /// [`crate::services::cadence::OfferPace::check`] refuses it, and by a
    /// store that paces nothing itself.
    fn set_offer_pace(&self, pace: crate::services::cadence::OfferPace) -> Result<()> {
        let _ = pace;
        Err(Error::InvalidOperation(
            "this storage takes no offer pace: the host that keeps the store sets it".to_string(),
        ))
    }

    /// Is a payment a broadcaster took due to be asked after again, with no
    /// new block? Answered from memory; the check-for-proofs task asks each
    /// minute.
    fn reask_is_due(&self) -> bool {
        false
    }

    /// A word pushed to this host says `txid` is in a block and brought no
    /// proof that could be stored: every pass asks for its proof from now on.
    async fn ask_for_proof_next(&self, txid: &str) -> Result<()> {
        let _ = txid;
        Ok(())
    }

    /// Synchronize transaction statuses by fetching merkle proofs.
    ///
    /// This method:
    /// 0. Adopts proof-less `transactions` rows that have NO proven_tx_req into
    ///    the req set (the SQLx backend's `adopt_unproven_transactions`; bounded
    ///    per pass) — otherwise such a row is invisible to every step below
    /// 1. Queries proven_tx_reqs with status: unmined, unknown, callback, sending, unconfirmed
    /// 2. For each transaction, fetches merkle path from services
    /// 3. On success with proof: updates proven_tx_req to completed, updates transaction status
    /// 4. On not found: increments attempts counter
    /// 5. Marks transactions as invalid after max attempts exceeded
    ///
    /// # Returns
    ///
    /// A list of transactions that were synchronized with their new statuses.
    async fn synchronize_transaction_statuses(&self) -> Result<Vec<TxSynchronizedStatus>>;

    /// Send transactions that are waiting to be broadcast.
    ///
    /// This method:
    /// 1. Queries proven_tx_reqs with status: unsent or sending
    /// 2. Groups transactions by batch_id
    /// 3. For each batch, builds BEEF and broadcasts via services
    /// 4. On success: updates status to unmined
    /// 5. On double-spend: marks as failed
    /// 6. On a transient word or a fault (a 5xx, a 429, ARC's 400 for a
    ///    request it could not read, an orphan-mempool hold, a transport
    ///    error): the request stays unsent with the words recorded on its
    ///    history, and the next offer waits for
    ///    [`crate::services::cadence::next_act`], which also ends the hold
    ///    of a received payment nobody took; when no broadcaster
    ///    answered, all of them wait for
    ///    [`crate::services::cadence::send_waiting_reask_minutes`]. No count
    ///    of them retires the transaction; the one retire is the host's
    ///    explicit act (`StorageSqlx::retire_undeliverable_txid`;
    ///    bsv-stack-lean #65)
    ///
    /// Only requests due by the cadence are posted.
    ///
    /// # Arguments
    ///
    /// * `min_transaction_age` - Only send transactions older than this duration
    ///
    /// # Returns
    ///
    /// Process action results for any transactions that were sent.
    async fn send_waiting_transactions(
        &self,
        min_transaction_age: Duration,
    ) -> Result<Option<StorageProcessActionResults>>;

    /// Abort transactions that have been abandoned.
    ///
    /// This method finds transactions in 'unsigned' or 'unprocessed' status
    /// that are older than the configured timeout and aborts them to release
    /// locked UTXOs.
    ///
    /// # Arguments
    ///
    /// * `timeout` - Transactions older than this are considered abandoned
    async fn abort_abandoned(&self, timeout: Duration) -> Result<()>;

    /// Attempt to recover transactions incorrectly marked as failed.
    ///
    /// Two phases:
    ///
    /// 1. **Auto-unfail canary (producer)**: every failed transaction whose
    ///    req sits in terminal 'invalid'/'doubleSpend' is periodically
    ///    re-verified against the chain (hourly backoff, daily after 24
    ///    checks, never abandoned). A tx the network reports known/mined is
    ///    a false-fail and is recovered: req → 'unmined' (attempts 0, so
    ///    `synchronize_transaction_statuses` completes it with a proof),
    ///    tx → 'unproven', outputs re-validated via is_utxo, consumed
    ///    inputs re-marked spent.
    /// 2. **Explicit 'unfail' requests (consumer)**: reqs set to 'unfail',
    ///    by hand or beside a refuted proof of a failed transaction, are
    ///    checked for a merkle path; found → same recovery;
    ///    positive no-proof answer → back to 'invalid' (the canary keeps
    ///    watching it); provider error → held at 'unfail' (an outage must
    ///    not terminalize a recovery request).
    /// 3. **Inputs a failed transaction still holds**: those due by their
    ///    back-off (1 to 64 minutes) are asked about, and one a provider
    ///    answers unspent, with no transaction the store holds that is not
    ///    failed spending it, is spendable again.
    async fn un_fail(&self) -> Result<()>;

    /// [`MonitorStorage::un_fail`] without its re-check of the inputs a
    /// failed transaction still holds (its third phase): none is read, asked
    /// about or given back. The rest of the pass runs unchanged.
    ///
    /// A storage that does not have it refuses, and runs nothing.
    async fn un_fail_without_recheck(&self) -> Result<()> {
        Err(Error::InvalidOperation(
            "this storage has no unfail pass without the re-check of locked inputs".to_string(),
        ))
    }

    /// Review and synchronize transaction statuses.
    ///
    /// This is the monitor-level review_status that operates across all users
    /// without requiring an AuthId. It checks for proven_tx_reqs and transactions
    /// that may need status corrections.
    async fn review_status(&self) -> Result<ReviewStatusResult>;

    /// [`MonitorStorage::review_status`] that gives no coin back: no explorer
    /// is asked about a coin, and those that what it ends held from outside
    /// stay locked, for the re-check of locked inputs. The rest of the review
    /// runs unchanged.
    ///
    /// A storage that does not have it refuses, and runs nothing.
    async fn review_status_without_give_back(&self) -> Result<ReviewStatusResult> {
        Err(Error::InvalidOperation(
            "this storage has no status review that gives no coin back".to_string(),
        ))
    }

    /// Purge old data from storage.
    ///
    /// This is the monitor-level purge that operates across all users
    /// without requiring an AuthId. It removes old completed and/or failed
    /// records based on the provided parameters.
    ///
    /// # Arguments
    ///
    /// * `params` - Parameters controlling what to purge
    async fn purge_data(&self, params: PurgeParams) -> Result<PurgeResults>;

    /// Compact stored input_beef blobs by upgrading unproven transactions
    /// with now-available merkle proofs and trimming unnecessary ancestors.
    ///
    /// This retroactively compacts input_beef blobs in `proven_tx_reqs` for
    /// completed transactions. Only processes completed proof requests to
    /// avoid interfering with pending broadcasts.
    ///
    /// # Returns
    ///
    /// The number of input_beef blobs that were compacted.
    async fn compact_input_beefs(&self) -> Result<u32> {
        // Default: no-op
        Ok(0)
    }

    /// Try to acquire a distributed lock for a monitor task.
    ///
    /// Used for multi-instance support: when multiple monitor daemons run
    /// against the same storage, only one should execute each task at a time.
    ///
    /// # Arguments
    ///
    /// * `task_name` - The name of the task to lock (e.g., "check_for_proofs")
    /// * `instance_id` - The unique ID of the monitor instance requesting the lock
    /// * `ttl` - Time-to-live for the lock; it auto-expires after this duration
    ///
    /// # Returns
    ///
    /// `Ok(true)` if the lock was acquired, `Ok(false)` if another instance holds it.
    async fn try_acquire_task_lock(
        &self,
        task_name: &str,
        instance_id: &str,
        ttl: Duration,
    ) -> Result<bool> {
        // Default: always acquire (single-instance mode)
        let _ = (task_name, instance_id, ttl);
        Ok(true)
    }

    /// Release a previously acquired task lock.
    ///
    /// # Arguments
    ///
    /// * `task_name` - The name of the task to unlock
    /// * `instance_id` - The unique ID of the monitor instance releasing the lock
    async fn release_task_lock(&self, task_name: &str, instance_id: &str) -> Result<()> {
        // Default: no-op (single-instance mode)
        let _ = (task_name, instance_id);
        Ok(())
    }

    /// Update the status of a proven transaction request.
    ///
    /// Used by the reorg task to demote a completed or other-status proven_tx_req
    /// back to a retriable status (e.g., `Unmined`) when a blockchain reorganization
    /// invalidates its proof. The `CheckForProofs` task will then re-fetch the proof
    /// on its next cycle.
    ///
    /// The default implementation logs a warning but performs no update. Storage
    /// backends that support direct status updates (e.g., `StorageSqlx`) should
    /// override this method.
    ///
    /// # Arguments
    ///
    /// * `proven_tx_req_id` - The ID of the proven_tx_req to update
    /// * `new_status` - The new status to set
    async fn update_proven_tx_req_status(
        &self,
        proven_tx_req_id: i64,
        new_status: ProvenTxReqStatus,
    ) -> Result<()> {
        // Default: log warning only. Concrete backends should override.
        tracing::warn!(
            proven_tx_req_id = proven_tx_req_id,
            new_status = ?new_status,
            "update_proven_tx_req_status called on storage that does not override this method"
        );
        Ok(())
    }

    /// Mark a broadcast transaction as seen on the network (spendability gate).
    ///
    /// Called by push-status paths (Arcade V2 SSE stream / ARC-style webhook)
    /// when a transaction reaches `SEEN_ON_NETWORK` or beyond. Maps to the
    /// existing status model exactly as a successful `post_beef` does:
    /// proven_tx_req → `unmined`, transaction → `unproven` (both spendable,
    /// awaiting a merkle proof).
    ///
    /// Returns `true` if any record was updated (i.e., the txid was known and
    /// in a pre-broadcast status).
    ///
    /// The default implementation is a no-op returning `false`; concrete
    /// backends (e.g., `StorageSqlx`) override it.
    async fn mark_transaction_seen_on_network(&self, txid: &str) -> Result<bool> {
        tracing::warn!(
            txid = txid,
            "mark_transaction_seen_on_network called on storage that does not override this method"
        );
        Ok(false)
    }

    /// [`MonitorStorage::mark_transaction_seen_on_network`] naming the plane
    /// that reported it: a postBeef provider name such as
    /// [`PROVIDER_ARCADE_V2`](crate::services::PROVIDER_ARCADE_V2), or
    /// [`BROADCAST_PROVIDER_NETWORK`](crate::services::BROADCAST_PROVIDER_NETWORK)
    /// when unknown, so the broadcast memory can credit that provider. The
    /// default ignores the provider.
    async fn mark_transaction_seen_on_network_by(
        &self,
        txid: &str,
        provider: &str,
    ) -> Result<bool> {
        let _ = provider;
        self.mark_transaction_seen_on_network(txid).await
    }

    /// Mark a broadcast transaction as rejected: the proven_tx_req to
    /// `doubleSpend` / `invalid` so it is never re-broadcast, the
    /// transaction `failed`; deeper reconciliation (input restoration, UTXO
    /// verification) stays with the existing review / cleanup machinery.
    ///
    /// A host's explicit act. Since 0.7.4 no path of this crate calls it on
    /// a broadcaster's word, which is a hint (bsv-stack-lean #66;
    /// [`MonitorStorage::mark_transaction_rejected_by`]).
    ///
    /// Returns `true` if any record was updated.
    ///
    /// The default implementation is a no-op returning `false`; concrete
    /// backends (e.g., `StorageSqlx`) override it.
    async fn mark_transaction_rejected(&self, txid: &str, double_spend: bool) -> Result<bool> {
        tracing::warn!(
            txid = txid,
            double_spend = double_spend,
            "mark_transaction_rejected called on storage that does not override this method"
        );
        Ok(false)
    }

    /// A refusal by ONE named broadcaster (`provider`, a broadcast-memory
    /// provider name): Arcade's pushed `REJECTED` or
    /// `DOUBLE_SPEND_ATTEMPTED`.
    ///
    /// A broadcaster's word is a hint (bsv-stack-lean #66; its tracker
    /// charter, section 2): `StorageSqlx` records the refusing broadcaster
    /// and the word on the request and writes no word for the
    /// transaction; a competitor the word names is queued with
    /// [`MonitorStorage::queue_competitor_proof_asks`], and only that
    /// competitor's proof, checked against our headers, writes the
    /// double-spend word. Until 0.7.4 the refusal was final when no other
    /// source held the transaction (Calgooon/zanaadu-v2#357). The default
    /// applies [`MonitorStorage::mark_transaction_rejected`] for a backend
    /// that does not override it.
    async fn mark_transaction_rejected_by(
        &self,
        txid: &str,
        provider: &str,
        double_spend: bool,
    ) -> Result<bool> {
        let _ = provider;
        self.mark_transaction_rejected(txid, double_spend).await
    }

    /// A status that `provider` (a broadcast-memory provider name) pushed of
    /// `txid`, whole: its word, its reason text, its code and the
    /// transactions it named (`ArcadeStatusEvent::said`). A host that feeds a
    /// stream or a webhook by itself passes every word, those that apply
    /// nothing too. Answers what the method it stands for answers.
    ///
    /// A word that the network holds the transaction is
    /// [`MonitorStorage::mark_transaction_seen_on_network_by`], a refusal
    /// [`MonitorStorage::mark_transaction_rejected_by`], and any other
    /// applies nothing: the default calls those two. `StorageSqlx` also
    /// keeps the word on the record of what each service said of the payment
    /// (#1094), where `provider` is on it.
    async fn hear_pushed_word(&self, txid: &str, provider: &str, said: &Said) -> Result<bool> {
        match said.pushed() {
            Pushed::Take => {
                self.mark_transaction_seen_on_network_by(txid, provider)
                    .await
            }
            Pushed::Refusal { conflict } => {
                self.mark_transaction_rejected_by(txid, provider, conflict)
                    .await
            }
            Pushed::Nothing => Ok(false),
        }
    }

    /// Queue `competitors`, the transactions a broadcaster's word names as
    /// spending the inputs of `txid`, for a proof ask on the proof path
    /// (`synchronize_transaction_statuses`). A competitor's bytes that spend
    /// one of our inputs, with a proof checked against our headers, are the
    /// one evidence that writes the double-spend word for `txid`
    /// (bsv-stack-lean #66).
    ///
    /// The default implementation queues nothing.
    async fn queue_competitor_proof_asks(&self, txid: &str, competitors: &[String]) -> Result<()> {
        let _ = (txid, competitors);
        Ok(())
    }

    /// Ingest a push-delivered merkle proof (Arcade ≥ v0.10.1 enriches MINED
    /// SSE frames and webhook callbacks with the BUMP).
    ///
    /// The proof is a HINT, never truth: implementations must run the same
    /// validation funnel as the webhook path (BUMP parse → compute root for
    /// txid → verify against the backend's own ChainTracker headers) before
    /// latching anything. `StorageSqlx` overrides this by delegating to
    /// `ingest_merkle_proof`.
    ///
    /// Returns `Ok(None)` when the backend does not support inline proof
    /// ingestion — the caller must fall back to its fetch-through-services
    /// path (the pre-v0.10.1 behavior). Returns `Ok(Some(outcome))` when the
    /// funnel ran; a non-`Ingested` outcome means the proof was rejected or
    /// deferred and the caller should also fall back to fetch.
    async fn ingest_push_proof(
        &self,
        txid: &str,
        merkle_path: &[u8],
        block_height: u32,
        block_hash: &str,
    ) -> Result<Option<ProofIngestOutcome>> {
        let _ = (txid, merkle_path, block_height, block_hash);
        Ok(None)
    }
}
