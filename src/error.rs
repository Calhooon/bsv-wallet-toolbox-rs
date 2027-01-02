//! Error types for the wallet toolbox.

#[cfg(feature = "remote")]
pub(crate) mod from_wire;

use crate::wallet::draft::{DraftRefusal, DRAFT_REFUSED};
use thiserror::Error;

/// Result type alias using the toolbox Error type.
pub type Result<T> = std::result::Result<T, Error>;

/// Wallet toolbox error types.
///
/// Errors are organized into categories: storage, authentication, service,
/// transaction, validation, sync, and wrapped errors from dependencies.
/// Use the [`Result`] type alias for convenient error propagation.
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum Error {
    // ===================
    // Storage errors
    // ===================
    /// The storage backend has not been initialized or is not yet available.
    #[error("Storage not available")]
    StorageNotAvailable,

    /// A general storage operation failed.
    #[error("Storage error: {0}")]
    StorageError(String),

    /// A database query or connection failed.
    #[error("Database error: {0}")]
    DatabaseError(String),

    /// The store is busy, a transient refusal: the action writes nothing,
    /// builds nothing and locks nothing; the pre-check's evidence records
    /// are idempotent and repeating is safe, so the caller may repeat it
    /// unchanged. `reason` says which busy it was (`StoreBusyReason`). The
    /// Display begins exactly `Store busy: `, then the reason's words;
    /// the boundary carries it as `WalletBusy`, classified by type.
    #[error("Store busy: {reason}")]
    StoreBusy {
        /// Which busy it was.
        reason: StoreBusyReason,
    },

    /// A database schema migration failed.
    #[error("Migration error: {0}")]
    MigrationError(String),

    /// The requested entity was not found in storage.
    #[error("Entity not found: {entity} with id {id}")]
    NotFound { entity: String, id: String },

    /// An entity with the same key already exists in storage.
    #[error("Duplicate entity: {entity} with id {id}")]
    Duplicate { entity: String, id: String },

    // ===================
    // Authentication errors
    // ===================
    /// The operation requires authentication but none was provided.
    #[error("Authentication required")]
    AuthenticationRequired,

    /// The provided identity key is malformed or invalid.
    #[error("Invalid identity key: {0}")]
    InvalidIdentityKey(String),

    /// No user was found matching the given identity.
    #[error("User not found: {0}")]
    UserNotFound(String),

    /// The authenticated user does not have permission for this operation.
    #[error("Access denied: {0}")]
    AccessDenied(String),

    // ===================
    // Service errors
    // ===================
    /// A blockchain service provider returned an error.
    #[error("Service error: {0}")]
    ServiceError(String),

    /// A network request to a service provider failed.
    #[error("Network error: {0}")]
    NetworkError(String),

    /// Transaction broadcasting failed across all configured providers.
    #[error("Broadcast failed: {0}")]
    BroadcastFailed(String),

    /// No service providers are configured for the requested operation.
    #[error("No services available")]
    NoServicesAvailable,

    /// A provider is rate limited: it answered 429 (or its own pace has no
    /// request left), so it was not asked, or its answer is not one. A
    /// fault ("could not look"), never an answer: the ladder moves to the
    /// next rung, and the provider is skipped without a request until
    /// `retry_after_secs` have passed.
    #[error("Rate limited: {provider}: retry after {retry_after_secs}s")]
    RateLimited {
        /// The provider that is rate limited.
        provider: String,
        /// Seconds until the provider may be asked again.
        retry_after_secs: u64,
    },

    /// No explorer answered a lead question (`get_utxo_leads`): every one
    /// asked faulted. "Could not look", never "no outputs". The Display
    /// begins exactly `Could not look: no explorer answered: `, then each
    /// explorer's fault.
    #[error(
        "Could not look: no explorer answered: {}",
        .faults.iter().map(|(explorer, fault)| format!("{explorer}: {fault}")).collect::<Vec<_>>().join("; ")
    )]
    NoExplorerAnswered {
        /// Each explorer asked and its fault, in the order asked.
        faults: Vec<(String, String)>,
    },

    // ===================
    // Transaction errors
    // ===================
    /// A transaction building, parsing, or processing error occurred.
    #[error("Transaction error: {0}")]
    TransactionError(String),

    /// Transaction signing failed (e.g., derived key does not match locking script).
    #[error("Signing error: {0}")]
    SigningError(String),

    /// The transaction has an invalid or unexpected status for the requested operation.
    #[error("Invalid transaction status: {0}")]
    InvalidTransactionStatus(String),

    /// The wallet does not have enough funds to cover the transaction.
    #[error("Insufficient funds: need {needed}, have {available}")]
    InsufficientFunds { needed: u64, available: u64 },

    /// `createAction`: a change coin the wallet holds cannot be spent,
    /// because its stored ancestry is incomplete (a reorg-demoted received
    /// coin whose parents were never stored), and no other set of the
    /// wallet's coins covers the action. The pre-check skipped the coin and
    /// picked again; the coins offered covered the action only with it, so
    /// this is not `InsufficientFunds`, and the caller passed no bad
    /// `inputBEEF`, so it is not a `ValidationError`. The action wrote
    /// nothing. Where the chain tracker's answer is all the coin lacks, the
    /// call answers the tracker's fault. The Display begins exactly
    /// `Unspendable coin: `, then the
    /// coin's outpoint and the ancestors not stored. The boundary carries
    /// `WalletRefusalClass::InvalidOperation`: the wallet's own state
    /// refuses a well-formed request, distinct from a funding shortfall or
    /// an invalid argument.
    #[error(
        "Unspendable coin: {outpoint}: its stored ancestry is incomplete, ancestor(s) not stored: [{}]; createAction fetches none, and the wallet's other coins do not cover the action",
        .missing.join(",")
    )]
    UnspendableCoin {
        /// The coin, `txid.vout`.
        outpoint: String,
        /// The ancestors the wallet does not store (the coin's own txid when
        /// its transaction's bytes are not stored).
        missing: Vec<String>,
    },

    /// A transaction this wallet retired (`failed`: a double spend's loser,
    /// a transaction the network refused or never held) is the creator of
    /// an explicit input or an ancestor the BEEF walk reaches: nothing built
    /// on it is assembled or broadcast (bsv-wallet-toolbox-rs #42 point 4).
    /// Refused before any post; the action wrote nothing. The Display begins
    /// exactly `Failed ancestor: `, then the failed transaction's txid.
    #[error(
        "Failed ancestor: {txid} is failed in this wallet; nothing built on it is assembled or broadcast"
    )]
    FailedAncestor {
        /// The failed transaction's txid.
        txid: String,
    },

    /// `createAction` named a coin of a received payment whose proof is not
    /// checked and that no node holds yet, or, the action not naming
    /// the rule for it (`underReceivedRule`), that arrived over a transaction with no proof.
    /// The payment is valid, and its coin can be spent once a node holds it, or
    /// once its proof is checked: ask again then. Nothing was written. The Display begins exactly `Payment held: `, then the
    /// payment's txid; the boundary carries `WalletRefusalClass::InvalidOperation`.
    #[error(
        "Payment held: {txid} is valid and held: {}. Its coin can be spent once {}",
        .word.said(),
        if *.word < crate::storage::ReceivedWord::Node { "a node holds it" } else { "its proof is checked" }
    )]
    PaymentHeld {
        /// The payment's txid.
        txid: String,
        /// The word it stands on: below a node's, or a node's where its proof
        /// is waited for: it arrived over a transaction with no proof and the
        /// action does not name the rule for it, the store holds the checked proof of another
        /// transaction that spends a coin it spends, or it is a confiscation
        /// transaction whose proof was taken back.
        word: crate::storage::ReceivedWord,
    },

    /// `StorageSqlx::retire_judged_chain`: the write that retires a chain
    /// found transactions built on `root` that the caller did not name, made
    /// since it judged the chain. Nothing is retired: list the chain again and
    /// judge it again. The boundary carries `WalletRefusalClass::InvalidOperation`.
    #[error("Chain not judged: {root} was not retired, for transactions built on it were not named: [{}]", .others.join(","))]
    ChainNotJudged {
        /// The root's txid.
        root: String,
        /// The transactions not named: a txid, or the row of an action not
        /// signed yet.
        others: Vec<String>,
    },

    /// A store asked whether a payment is alive and the question could not be
    /// settled: a status source or the header service did not answer, the
    /// store lacks the payment's bytes, or a node holds it as an orphan.
    /// Nothing is retired: ask again later. No fault of the store, whose own
    /// keep their variants. Answered by `StorageSqlx::retire_undeliverable_txid`,
    /// `retire_poisoned_chain`, `retire_poisoned_chain_from`,
    /// `retire_judged_chain` and `raise_if_held`. The boundary carries it as a
    /// fault of `WalletFaultFamily::Service`.
    #[error("Service error: {why}: nothing retired, ask again")]
    RetireUnsettled {
        /// The txid asked about: the payment's, or the root's of a chain.
        txid: String,
        /// Why it could not be settled, for a log.
        why: String,
    },

    /// `createAction`: the store's draft is not what the wallet can derive
    /// again from the request, or is above one of its limits
    /// (`WalletOptions::max_fee_rate`, `max_fee_extra`, `max_change_outputs`,
    /// `max_server_fee`).
    /// Nothing is signed. The Display begins exactly `Draft refused: `, then
    /// the check with its figures, then whether the action is released; the
    /// boundary carries it as `WalletRefusalClass::InvalidOperation`, and
    /// `DraftRefusal::from_message` reads the check back from it.
    #[error("{DRAFT_REFUSED}{why}; {}", held_text(.held.as_deref()))]
    DraftRefused {
        /// The check, its figure and its limit.
        why: DraftRefusal,
        /// The reference of the action the store still holds, its coins
        /// reserved; `None` once the store released it.
        held: Option<String>,
    },

    // ===================
    // Validation errors
    // ===================
    /// Input data failed validation (e.g., invalid format, out-of-range values).
    #[error("Validation error: {0}")]
    ValidationError(String),

    /// `processAction` refused the signed transaction itself: its bytes are
    /// not one whole transaction, not the txid's, or not the action the store
    /// holds. The one store refusal that ends an action (#980): every other
    /// leaves the action as the store holds it. A remote store's reads the
    /// same (`error::from_wire`).
    #[error("Validation error: {0}")]
    TransactionRefused(String),

    /// A BEEF's bytes are invalid: the offset of the byte bsv-rs's streaming
    /// reader names and the kind. Never a size or a count: a valid BEEF is
    /// never refused for those.
    #[error("Invalid BEEF at byte {offset}: {kind:?}")]
    InvalidBeef {
        /// The offset of the byte the refusal names.
        offset: u64,
        /// The kind, one of bsv-rs's kinds.
        kind: bsv_rs::transaction::Kind,
    },

    /// The BEEF's bytes are well formed and the verifier refused a spend inside it (#103).
    /// The offset, input and reason are the verifier's own words; the text is
    /// `spend refused at offset N, input I of <txid>: <why>`, the reason in
    /// bsv-rs's own `Display` (bsv-rs #213).
    #[error("spend refused at offset {offset}, input {} of {txid}: {why}", input_text(*.input))]
    SpendRefused {
        /// The byte offset within the submitted BEEF of the input the verifier
        /// refused (or of the transaction, for the value rules).
        offset: u64,
        /// The spending transaction, hexadecimal.
        txid: String,
        /// The input the verifier named, when one input is named.
        input: Option<u32>,
        /// The verifier's own reason.
        why: bsv_rs::transaction::beef_stream::SpendRefusal,
    },

    /// A function argument is invalid or out of range.
    #[error("Invalid argument: {0}")]
    InvalidArgument(String),

    /// The requested operation is not valid in the current state.
    #[error("Invalid operation: {0}")]
    InvalidOperation(String),

    /// The reference's `WERR_REVIEW_ACTIONS` (code 5) with its results
    /// (#264, the owner's ruling 18.4): an undelayed createAction whose
    /// result requires review, a double spend carrying the competing txid.
    /// The text is the reference's, `Undelayed createAction or signAction
    /// results require review.`; it reaches a `WalletInterface` caller as
    /// bsv-rs's `Error::WalletReviewActions` (bsv-rs #327, #339).
    #[error("{}", .0.message)]
    ReviewActions(Box<bsv_rs::wallet::ReviewActionsRefusal>),

    // ===================
    // Sync errors
    // ===================
    /// A multi-storage synchronization operation failed.
    #[error("Sync error: {0}")]
    SyncError(String),

    /// A sync conflict was detected between storage backends.
    #[error("Sync conflict: {0}")]
    SyncConflict(String),

    /// A store holds one wallet. The identity asked for is another than the
    /// one that holds it; or several of its users hold one, as versions before 0.14 let
    /// them, and it is not opened, its file as SQLite reads it; or another
    /// program wrote a second into it while it was open. A user that holds
    /// nothing is no wallet. Nothing is written. A host whose store holds
    /// several copies each wallet into a store of its own with the version
    /// that wrote it, `getSyncChunk` out of the one and `sync_to_writer` into
    /// the other, then opens the copies with this version. A
    /// `StorageClient` answers it for a server whose refusal holds this text,
    /// in a JSON-RPC error, a chunk's result or an HTTP error. The Display
    /// begins exactly `Shared store: `; at the boundary it is
    /// `WalletRefusalClass::InvalidOperation`.
    #[error("{SHARED_STORE}{store}{ONE_WALLET_A_STORE}")]
    SharedStore {
        /// The store refused: its name and its storage identity key, and for
        /// one not opened how many of its users hold a wallet, `"name" (key;
        /// 2 of its 3 users hold a wallet)`.
        store: String,
    },

    /// A lock could not be acquired within the timeout period.
    #[error("Lock acquisition timed out: {0}")]
    LockTimeout(String),

    // ===================
    // Wrapped errors
    // ===================
    /// An error from the underlying `bsv-sdk` crate.
    #[error("{}", sdk_error_display(.0))]
    SdkError(#[from] bsv_rs::Error),

    /// A JSON serialization or deserialization error.
    #[error("JSON error: {0}")]
    JsonError(#[from] serde_json::Error),

    /// A standard I/O error.
    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),

    /// A SQLx database driver error (only available with the `sqlite` feature).
    #[cfg(feature = "sqlite")]
    #[error("SQLx error: {0}")]
    SqlxError(String),

    /// An HTTP client error from `reqwest`.
    #[error("HTTP error: {0}")]
    HttpError(String),

    /// An unexpected internal error that does not fit other categories.
    #[error("Internal error: {0}")]
    Internal(String),
}

/// The words of [`Error::SharedStore`] about the store it names.
const SHARED_STORE: &str = "Shared store: ";
const ONE_WALLET_A_STORE: &str = " holds another wallet, and a store holds one: \
     give each wallet a store of its own. A store that holds several is not opened: with the \
     version that wrote it, copy each wallet into a fresh store (getSyncChunk out of the one, \
     sync_to_writer into the other), then open the copies with this version";

impl Error {
    /// The refusal of a shared store read back from a text that holds it,
    /// whatever was put around it.
    #[cfg(any(feature = "sqlite", feature = "remote"))]
    pub(crate) fn shared_store_from(text: &str) -> Option<Self> {
        let (_, refusal) = text.split_once(SHARED_STORE)?;
        let (store, _) = refusal.split_once(ONE_WALLET_A_STORE)?;
        Some(Error::SharedStore {
            store: store.to_string(),
        })
    }
}

fn sdk_error_display(error: &bsv_rs::Error) -> String {
    match error {
        bsv_rs::Error::WalletRefusal { message, .. } => message.clone(),
        // The record displays the guard's string, as `WalletRefusal` does.
        bsv_rs::Error::AbortAccepted(acceptance) => acceptance.message.clone(),
        _ => format!("SDK error: {error}"),
    }
}

// Both methods' callers are the SQL store's abort guards (`storage::sqlx`).
#[cfg(any(feature = "sqlite", feature = "mysql"))]
impl Error {
    /// An abort refused because acceptance is stored (bsv-rs #439): the
    /// guard's own `class` and its whole Display as the message, so the
    /// boundary class, text and wire frame are the guard's as before, the
    /// typed record beside them. Retirement guards never build it.
    pub(crate) fn abort_accepted(
        self,
        reference: &str,
        class: bsv_rs::WalletRefusalClass,
        txid: Option<&str>,
        status: Option<&str>,
        accepting_word: Option<&str>,
    ) -> Self {
        let mut record = bsv_rs::AbortAcceptance::new(reference, class, self.to_string());
        record.txid = txid.and_then(|t| bsv_rs::Txid::from_hex(t).ok());
        record.status = status.map(Into::into);
        record.accepting_word = accepting_word.map(Into::into);
        Self::SdkError(bsv_rs::Error::AbortAccepted(Box::new(record)))
    }

    /// Preserve the text when a site's reference class differs from the variant's default.
    pub(crate) fn into_invalid_parameter(self) -> Self {
        Self::SdkError(bsv_rs::Error::WalletRefusal {
            class: bsv_rs::WalletRefusalClass::InvalidParameter,
            message: self.to_string(),
        })
    }
}

/// Why the store answered `Error::StoreBusy` (bsv-wallet-cli #44).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StoreBusyReason {
    /// SQLite answered primary result code 5 (`SQLITE_BUSY`;
    /// `SQLITE_BUSY_SNAPSHOT`, 517, included), `code` the extended code it
    /// gave. Code 6 (`SQLITE_LOCKED`, a shared-cache or same-connection
    /// conflict) is a deterministic bug and is not busy. Display
    /// `sqlite code N`.
    SqliteBusy {
        /// The extended SQLite result code.
        code: i32,
    },
    /// The writer connection was not acquired within the store's ceiling
    /// (the writer pool's `acquire_timeout`, equal to `busy_timeout`,
    /// `STORE_BUSY_CEILING_MS`). A reader-pool timeout is not busy.
    WriterNotAcquired,
    /// `createAction`: the store moved between the pre-check and the write
    /// lock twice (a pre-checked coin taken, or a proof stored, by another
    /// writer each time), so the bounded retry ended with the action's
    /// latest pre-check covered and its locked step not.
    MovedUnderUs,
    /// `createAction`: the pre-check did not cover the action only because
    /// coins it would pick are reserved by other `createAction` calls of
    /// this process still in flight. Planned without those reservations the
    /// action is covered: not a shortfall. Answered at once, with no wait.
    InFlight,
}

impl std::fmt::Display for StoreBusyReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreBusyReason::SqliteBusy { code } => write!(f, "sqlite code {code}"),
            StoreBusyReason::WriterNotAcquired => {
                f.write_str("the writer was not acquired within the store's ceiling")
            }
            StoreBusyReason::MovedUnderUs => {
                f.write_str("the store moved between the pre-check and the write lock twice")
            }
            StoreBusyReason::InFlight => f.write_str("coins held by calls in flight"),
        }
    }
}

/// The `StoreBusy` code of a busy answer: the extended SQLite result code
/// when the primary code is 5 (`SQLITE_BUSY`, 517 included). `None` for
/// every other error, `SQLITE_LOCKED` (6) included, and for `PoolTimedOut`:
/// the conversion cannot tell the pools apart, so the writer's acquire sites
/// (`begin_immediate`, `acquire_writer`) make a writer timeout `StoreBusy`
/// themselves and a reader-pool timeout stays the plain SQLx error.
#[cfg(feature = "sqlite")]
pub(crate) fn sqlite_busy_code(err: &sqlx::Error) -> Option<i32> {
    let sqlx::Error::Database(db) = err else {
        return None;
    };
    let code: i32 = db.code()?.parse().ok()?;
    (code & 0xff == 5).then_some(code)
}

// Manual From impl for sqlx::Error to avoid trait bound issues
#[cfg(feature = "sqlite")]
impl From<sqlx::Error> for Error {
    fn from(err: sqlx::Error) -> Self {
        if let Some(code) = sqlite_busy_code(&err) {
            return Error::StoreBusy {
                reason: StoreBusyReason::SqliteBusy { code },
            };
        }
        // A read of a store of several wallets (`storage::sqlx::one_wallet`).
        let text = err.to_string();
        Error::shared_store_from(&text.replace('\u{a0}', " ")).unwrap_or(Error::SqlxError(text))
    }
}

/// How a refused draft's sentence ends.
fn held_text(held: Option<&str>) -> String {
    match held {
        None => "the action is released".to_string(),
        Some(reference) => format!(
            "the action {reference} is not released: abortAction on its reference releases its coins"
        ),
    }
}

impl Error {
    /// The same error, once the store has released the action it is about: a
    /// refused draft then says so. A store's `create_action_at_door` calls it
    /// where its write was rolled back or its abort succeeded.
    pub fn released(self) -> Self {
        match self {
            Error::DraftRefused { why, .. } => Error::DraftRefused { why, held: None },
            other => other,
        }
    }
}

/// The toolbox error at the `WalletInterface` boundary. A `StoreBusy` is
/// bsv-rs's `WalletBusy`: the store refused before acting and the action
/// writes nothing (the pre-check's evidence records are idempotent and
/// repeating is safe), so the caller may repeat it unchanged.
/// `retry_after_ms` is `None`: the store does not know the host's retry
/// policy, and the host sets its own. An `SdkError` passes its bsv-rs error
/// through, and `ReviewActions` becomes `WalletReviewActions` with its
/// results. Request refusals carry a `WalletRefusalClass` and the toolbox
/// Display as their message. Faults stay `WalletError`; a could-not-look
/// failure is never classified as a refusal by its text.
impl From<Error> for bsv_rs::Error {
    fn from(err: Error) -> Self {
        use bsv_rs::{WalletFaultFamily, WalletRefusalClass};

        let class = match err {
            Error::ValidationError(_)
            | Error::TransactionRefused(_)
            | Error::InvalidArgument(_)
            | Error::InvalidBeef { .. }
            | Error::SpendRefused { .. }
            | Error::NotFound { .. }
            | Error::UserNotFound(_) => WalletRefusalClass::InvalidParameter,
            Error::InvalidOperation(_)
            | Error::InvalidTransactionStatus(_)
            | Error::UnspendableCoin { .. }
            | Error::FailedAncestor { .. }
            | Error::PaymentHeld { .. }
            | Error::ChainNotJudged { .. }
            | Error::DraftRefused { .. }
            | Error::SharedStore { .. }
            | Error::Duplicate { .. } => WalletRefusalClass::InvalidOperation,
            Error::AccessDenied(_) | Error::AuthenticationRequired => {
                WalletRefusalClass::Unauthorized
            }
            Error::InvalidIdentityKey(_) => WalletRefusalClass::InvalidPublicKey,
            Error::InsufficientFunds { .. } => WalletRefusalClass::InsufficientFunds,
            Error::StorageNotAvailable => WalletRefusalClass::NotActive,
            Error::StoreBusy { .. } => {
                return bsv_rs::Error::WalletBusy {
                    detail: err.to_string(),
                    retry_after_ms: None,
                };
            }
            Error::SdkError(e) => return e,
            Error::ReviewActions(refusal) => return bsv_rs::Error::WalletReviewActions(refusal),
            Error::NetworkError(_) | Error::HttpError(_) => {
                return wallet_fault(WalletFaultFamily::Transport, &err)
            }
            Error::ServiceError(_)
            | Error::RetireUnsettled { .. }
            | Error::BroadcastFailed(_)
            | Error::NoServicesAvailable
            | Error::RateLimited { .. }
            | Error::NoExplorerAnswered { .. } => {
                return wallet_fault(WalletFaultFamily::Service, &err)
            }
            #[cfg(feature = "sqlite")]
            Error::SqlxError(_) => return wallet_fault(WalletFaultFamily::Storage, &err),
            Error::StorageError(_)
            | Error::DatabaseError(_)
            | Error::MigrationError(_)
            | Error::SyncError(_)
            | Error::SyncConflict(_)
            | Error::LockTimeout(_) => return wallet_fault(WalletFaultFamily::Storage, &err),
            Error::TransactionError(_)
            | Error::SigningError(_)
            | Error::JsonError(_)
            | Error::IoError(_)
            | Error::Internal(_) => return wallet_fault(WalletFaultFamily::Internal, &err),
        };
        bsv_rs::Error::WalletRefusal {
            class,
            message: err.to_string(),
        }
    }
}

/// A fault at the boundary (bsv-rs #439): its family typed, its message the
/// toolbox Display unchanged, displayed and framed exactly as the
/// `WalletError` of the same message (wire code 1).
fn wallet_fault(family: bsv_rs::WalletFaultFamily, err: &Error) -> bsv_rs::Error {
    bsv_rs::Error::WalletFault(bsv_rs::WalletFault::new(family, err.to_string()))
}

/// A direct fault the wallet raises itself, in `family`, `message` unchanged
/// (the former `bsv_rs::Error::WalletError(message)`).
pub(crate) fn direct_fault(
    family: bsv_rs::WalletFaultFamily,
    message: impl Into<String>,
) -> bsv_rs::Error {
    bsv_rs::Error::WalletFault(bsv_rs::WalletFault::new(family, message))
}

impl From<reqwest::Error> for Error {
    fn from(err: reqwest::Error) -> Self {
        Error::HttpError(err.to_string())
    }
}

/// The input an [`Error::SpendRefused`] names, or `none` when the verifier
/// judged the transaction as a whole (the value rules).
fn input_text(input: Option<u32>) -> String {
    match input {
        Some(index) => index.to_string(),
        None => "none".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // #264: the review refusal reaches a WalletInterface caller as bsv-rs's
    // WalletReviewActions with its results, in the reference's words.
    #[test]
    fn review_actions_is_wallet_review_actions_with_its_results() {
        let refusal =
            bsv_rs::wallet::ReviewActionsRefusal::new(vec![bsv_rs::wallet::ReviewActionResult {
                txid: Some(bsv_rs::Txid::from_display_bytes([0; 32])),
                status: bsv_rs::wallet::ReviewActionResultStatus::DoubleSpend,
                competing_txs: Some(vec![bsv_rs::Txid::from_display_bytes([7; 32])]),
                competing_beef: None,
            }]);
        let error = Error::ReviewActions(Box::new(refusal.clone()));
        assert_eq!(
            error.to_string(),
            "Undelayed createAction or signAction results require review."
        );
        match bsv_rs::Error::from(error) {
            bsv_rs::Error::WalletReviewActions(carried) => assert_eq!(*carried, refusal),
            other => panic!("expected WalletReviewActions, got {other:?}"),
        }
    }

    #[test]
    fn store_busy_is_wallet_busy_with_no_retry_policy() {
        match bsv_rs::Error::from(Error::StoreBusy {
            reason: StoreBusyReason::SqliteBusy { code: 517 },
        }) {
            bsv_rs::Error::WalletBusy {
                detail,
                retry_after_ms,
            } => {
                assert_eq!(detail, "Store busy: sqlite code 517");
                assert_eq!(retry_after_ms, None);
            }
            other => panic!("expected WalletBusy, got {other:?}"),
        }
    }

    /// Every reason keeps the `Store busy: ` prefix and is `WalletBusy`
    /// with its Display as the detail.
    #[test]
    fn every_store_busy_reason_is_wallet_busy_with_its_words() {
        for (reason, words) in [
            (StoreBusyReason::SqliteBusy { code: 5 }, "sqlite code 5"),
            (
                StoreBusyReason::WriterNotAcquired,
                "the writer was not acquired within the store's ceiling",
            ),
            (
                StoreBusyReason::MovedUnderUs,
                "the store moved between the pre-check and the write lock twice",
            ),
            (StoreBusyReason::InFlight, "coins held by calls in flight"),
        ] {
            let err = Error::StoreBusy { reason };
            assert_eq!(err.to_string(), format!("Store busy: {words}"));
            match bsv_rs::Error::from(err) {
                bsv_rs::Error::WalletBusy {
                    detail,
                    retry_after_ms,
                } => {
                    assert_eq!(detail, format!("Store busy: {words}"));
                    assert_eq!(retry_after_ms, None);
                }
                other => panic!("expected WalletBusy, got {other:?}"),
            }
        }
    }

    #[test]
    fn an_sdk_error_passes_through() {
        let sdk = bsv_rs::Error::WalletBusy {
            detail: "upstream".to_string(),
            retry_after_ms: Some(250),
        };
        match bsv_rs::Error::from(Error::SdkError(sdk)) {
            bsv_rs::Error::WalletBusy {
                detail,
                retry_after_ms,
            } => {
                assert_eq!(detail, "upstream");
                assert_eq!(retry_after_ms, Some(250));
            }
            other => panic!("expected the SDK error itself, got {other:?}"),
        }
    }

    /// bsv-rs #213: the reason is bsv-rs's own `Display`, the script arm the
    /// interpreter's sentence and every other arm bsv-rs's words for its rule.
    #[test]
    fn a_spend_refusal_prints_bsv_rs_words_for_its_reason() {
        use bsv_rs::transaction::beef_stream::SpendRefusal;
        let txid = "ab".repeat(32);
        for (input, why, words) in [
            (
                Some(0),
                SpendRefusal::Script("The top stack element must be truthy after script evaluation.".to_string()),
                "The top stack element must be truthy after script evaluation.",
            ),
            (
                None,
                SpendRefusal::NonFinal { lock_time: 900_000 },
                "the transaction is not final for mining in the next block under the supplied headers: lock_time 900000",
            ),
        ] {
            let err = Error::SpendRefused {
                offset: 156,
                txid: txid.clone(),
                input,
                why,
            };
            let input = input.map_or("none".to_string(), |i| i.to_string());
            assert_eq!(
                err.to_string(),
                format!("spend refused at offset 156, input {input} of {txid}: {words}")
            );
        }
    }
}

#[cfg(test)]
mod refusal_tests;
