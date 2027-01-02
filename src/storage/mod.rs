//! Storage layer for wallet state persistence.
//!
//! This module provides the storage abstractions and implementations for
//! persisting wallet state. It mirrors the TypeScript `@bsv/wallet-toolbox`
//! storage architecture.
//!
//! # Trait Hierarchy
//!
//! ```text
//! WalletStorageReader     - Read operations (findOutputs, listActions, etc.)
//!         ↑
//! WalletStorageWriter     - Write operations (createAction, insertCertificate, etc.)
//!         ↑
//! WalletStorageSync       - Sync operations (getSyncChunk, processSyncChunk)
//!         ↑
//! WalletStorageProvider   - Full provider interface
//! ```
//!
//! # Implementations
//!
//! - `StorageSqlx` - SQLite/MySQL storage using sqlx
//! - `StorageClient` - Remote storage via JSON-RPC to storage.babbage.systems
//! - `WalletStorageManager` - Orchestrates multiple providers with active/backup
//!
//! # Numbers
//!
//! What a row, a chunk or a payment holds may be any number: no cast that can
//! change one and no arithmetic that can overflow, outside the tests. A number
//! is read by `sqlx/stored_rows.rs` and `sqlx/amounts.rs`, and a site that
//! cannot go wrong says why.
#![cfg_attr(
    not(test),
    deny(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        clippy::cast_sign_loss,
        clippy::arithmetic_side_effects
    )
)]

pub(crate) mod draft_sources;
pub mod entities;
pub mod fees;
// The one door that waits so is a local store's.
#[cfg_attr(not(any(feature = "sqlite", feature = "mysql")), allow(dead_code))]
pub(crate) mod door_wait;
mod host_post;
mod in_flight;
mod received;
// Where a sent payment stands, and what a person may be shown of a service's
// word (#1094). The record of those words is the SQL store's.
#[cfg_attr(not(any(feature = "sqlite", feature = "mysql")), allow(dead_code))]
pub(crate) mod sent;
mod traits;

// Broadcast classification + BEEF validation (feature-independent)
pub mod broadcast;

// The received-BEEF check both `internalizeAction` doors call; the rest of
// it serves a local store alone.
#[cfg_attr(
    not(any(feature = "sqlite", feature = "mysql")),
    allow(dead_code, unused_imports)
)]
pub(crate) mod beef_verification;

// What a manager's drain says of the chunk it hands its writer. The drain
// opens it; the writer's proof preflight, its reader, comes with #839's
// proof door, hence the allow.
#[allow(dead_code)]
pub(crate) mod sync_scope;

// SQLx storage (SQLite/MySQL)
#[cfg(any(feature = "sqlite", feature = "mysql"))]
pub mod sqlx;

// Remote storage client
#[cfg(feature = "remote")]
pub mod client;

// Future implementations
// pub mod manager;

pub use host_post::HostPost;
pub use in_flight::PostInFlight;
#[cfg(any(feature = "sqlite", feature = "mysql"))]
pub(crate) use in_flight::{Own, PostsInFlight};
pub(crate) use received::Sends;
pub use received::{
    ReceivedAnswer, ReceivedEnd, ReceivedPayment, ReceivedSpend, ReceivedStanding, ReceivedState,
    ReceivedTake, ReceivedWait, ReceivedWord, WaitingChange,
};
pub use sent::{
    HeardKind, HeardWord, SentBecause, SentEnd, SentEndCause, SentMay, SentStanding, SentState,
    ServiceSaid,
};
pub use traits::*;

// Re-export storage implementations
pub use broadcast::{
    classify_broadcast_results, is_definitive_rejection, validate_beef_for_broadcast,
    BroadcastOutcome, STATUS_REJECTED,
};

#[cfg(any(feature = "sqlite", feature = "mysql"))]
pub use sqlx::{
    chain_knowledge, locked_input_backoff_minutes, utxo_verdict, ChainKnowledge,
    InternalizedPhantom, LeftTx, LockedInputCheck, LockedInputReport, LockedInputVerdict,
    PoisonOutcome, PoisonReport, PoisonedTx, RetireOutcome, SqlxBroadcastMemory, StorageSqlx,
    UtxoVerdict, WriteOne, DEFAULT_ABSENCE_MINUTES,
};

#[cfg(feature = "remote")]
pub use client::StorageClient;
