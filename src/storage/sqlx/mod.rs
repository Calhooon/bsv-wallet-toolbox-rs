//! SQLx-based storage implementations.
//!
//! This module provides storage backends using SQLx for database access.
//! Currently supports SQLite, with MySQL support planned.
//!
//! # Features
//!
//! - `sqlite` (default) - SQLite storage backend
//! - `mysql` - MySQL storage backend (planned)
//!
//! # Example
//!
//! ```rust,ignore
//! use bsv_wallet_toolbox_rs::storage::sqlx::StorageSqlx;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Open file-based SQLite database
//!     let storage = StorageSqlx::open("wallet.db").await?;
//!
//!     // Or use in-memory for testing
//!     let test_storage = StorageSqlx::in_memory().await?;
//!
//!     // Run migrations
//!     storage.migrate("my-wallet", &storage_identity_key).await?;
//!
//!     // Make storage available
//!     let settings = storage.make_available().await?;
//!
//!     Ok(())
//! }
//! ```

mod abort_action;
mod abort_recovery;
#[cfg(test)]
mod alive_check_tests;
mod amounts;
#[cfg(test)]
mod amounts_tests;
mod arrivals;
#[cfg(test)]
pub(crate) use arrivals::read_bundle;
mod beaten;
mod broadcast_seen;
#[cfg(test)]
mod broadcaster_hint_tests;
mod brought_bytes;
#[cfg(test)]
mod change_tiebreak_tests;
#[cfg(test)]
mod checked_evidence_tests;
#[cfg(test)]
mod checked_mark_tests;
#[cfg(test)]
mod checked_spender_tests;
#[cfg(test)]
mod checked_walk_tests;
#[cfg(test)]
mod checked_word_ask_tests;
#[cfg(test)]
mod checked_word_route_tests;
mod competitor_proof;
mod contested_change;
#[cfg(test)]
mod contested_change_over_time_tests;
mod create_action;
mod end_record;
#[cfg(test)]
mod end_record_tests;
mod ended_line;
mod handed_pass;
mod heard;
mod held;
#[cfg(test)]
mod held_receipt_scope_tests;
mod held_receipts;
pub(in crate::storage) mod internalize_action;
mod internalize_answer;
#[cfg(test)]
mod stream_frame_writer_tests;
#[cfg(test)]
pub(crate) mod stream_take_tests;
use crate::storage::beef_verification;
use crate::wallet::label;
#[cfg(test)]
mod beef_site_bytes_tests;
pub(crate) mod kept_script;
mod left_out;
mod locked_inputs;
#[cfg(test)]
mod memory_decline;
mod migration_list;
mod monitor_state;
mod one_wallet;
mod over_failed;
mod poisoned_chain;
mod post_record;
mod process_action;
#[cfg(test)]
mod proof_attempt_backstop_tests;
mod proof_completion;
#[cfg(test)]
mod proof_completion_tests;
#[cfg(test)]
mod proof_copy_tests;
#[cfg(test)]
mod proof_fetch_tests;
#[cfg(test)]
mod proof_leaf_tests;
#[cfg(test)]
mod proof_leaf_walk_tests;
#[cfg(test)]
mod proof_pass_root_tests;
mod proof_root_checks;
#[cfg(test)]
mod proof_root_tests;
mod received_rule;
mod received_standing;
mod recovery_reads;
#[cfg(test)]
mod recovery_reads_tests;
mod recovery_records;
#[cfg(test)]
mod recovery_records_tests;
mod refuted_recovery;
#[cfg(test)]
mod reorg_below_the_user_tests;
#[cfg(test)]
mod reorg_tests;
mod repeat_asks;
#[cfg(test)]
mod replaced_block_tests;
mod request_words;
#[cfg(test)]
mod review_checked_tests;
mod sent_standing;
#[cfg(test)]
mod sequence_number_tests;
#[cfg(test)]
mod sibling_bump_tests;
mod spends;
#[cfg(test)]
mod standing_request_tests;
mod storage_sqlx;
#[cfg(test)]
mod stored_counter_tests;
#[cfg(test)]
mod stored_index_tests;
#[cfg(test)]
mod stored_pass_tests;
mod stored_rows;
mod stored_spenders;
mod sync;
mod sync_map;
mod unread_bytes;
mod unread_rows;
#[cfg(test)]
mod void_lineage_tests;
#[cfg(test)]
mod which_wait;
mod whole_index;
mod word_scope;
mod writer_floor;
#[cfg(test)]
mod writer_floor_tests;

#[cfg(feature = "bench-support")]
pub(crate) use create_action::benchmark_allocate_change_input;

pub use crate::storage::broadcast::{
    classify_broadcast_results, validate_beef_for_broadcast, BroadcastOutcome,
};
pub use beef_verification::{
    refuse_invalid_beef_bytes, verify_beef_merkle_proofs, verify_txid_merkle_proof,
};
pub use broadcast_seen::{
    SqlxBroadcastMemory, MIGRATION_002_BROADCAST_SEEN_NAME, MIGRATION_002_BROADCAST_SEEN_SQL,
};
/// The A8 differential's seam for the fuzz target `a8_beef_bytes` (#556).
#[cfg(feature = "a8-beef-bytes")]
#[doc(hidden)]
pub use internalize_action::a8_differential::differential as a8_beef_bytes_differential;
pub use locked_inputs::{
    locked_input_backoff_minutes, LockedInputCheck, LockedInputReport, LockedInputVerdict,
    LOCKED_INPUT_BACKOFF_CAP_MINUTES, LOCKED_VERDICT_SPENT_HINT, LOCKED_VERDICT_SPENT_PROVEN,
    LOCKED_VERDICT_UNKNOWN, MIGRATION_003_LOCKED_INPUT_CHECKS_NAME,
    MIGRATION_003_LOCKED_INPUT_CHECKS_SQL,
};
pub use monitor_state::{
    MIGRATION_004_MONITOR_STATE_NAME, MIGRATION_004_MONITOR_STATE_SQL,
    MONITOR_STATE_KEY_HEADER_TRACKER, MONITOR_STATE_KEY_PROOF_GATE,
};
pub use poisoned_chain::{
    chain_knowledge, utxo_verdict, ChainKnowledge, InternalizedPhantom, LeftTx, PoisonOutcome,
    PoisonReport, PoisonedTx, UtxoVerdict, DEFAULT_ABSENCE_MINUTES,
};
pub use proof_root_checks::{
    MIGRATION_005_PROOF_ROOT_CHECKS_NAME, MIGRATION_005_PROOF_ROOT_CHECKS_SQL,
};
pub use storage_sqlx::{
    RetireOutcome, StorageSqlx, StorageSqlxOptions, UnprovenAdoption, WriteOne,
    ADOPT_UNPROVEN_TX_LIMIT, DEFAULT_MAX_OUTPUT_SCRIPT, STORE_BUSY_CEILING_MS,
};
pub use sync::entity_names;
#[cfg(test)]
mod script_pin_tests;
