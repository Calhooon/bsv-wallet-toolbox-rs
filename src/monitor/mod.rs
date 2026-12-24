//! Monitor Module
//!
//! Background task scheduler for monitoring and managing BSV wallet transaction lifecycle.
//!
//! The monitor provides a daemon-based task scheduler for running recurring background
//! operations on wallet storage. It handles transaction lifecycle management including:
//! - Proof verification (checking for merkle proofs)
//! - Broadcasting pending transactions
//! - Marking abandoned transactions as failed
//! - Recovering incorrectly failed transactions
//! - Tracking clock/minute boundaries
//! - Polling for new block headers
//! - Handling blockchain reorganizations
//! - Checking nosend transaction proofs
//! - Reviewing and synchronizing transaction status
//! - Purging expired data
//! - Monitoring service call history

mod caught;
mod config;
mod daemon;
mod offer_pace;
pub mod reorg_ops;
pub mod tasks;

pub use config::{ArcadeMonitorConfig, MonitorOptions, TaskConfig, TransactionStatusUpdate};
pub use daemon::{Monitor, MonitorHealth, TaskHealth};
pub use reorg_ops::{
    reask_lost_proof, reprove_anchor, reprove_moved_anchor, CourierWord, HeaderTracker,
    LostProofReask, ReproveOutcome, ReproveTally, RootRead, REPROVES_PER_PASS,
};
pub use tasks::{ArcadeEventsTask, MonitorTask, TaskResult};
