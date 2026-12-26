//! Abort Action Implementation
//!
//! This module contains the implementation of the `abort_action` method
//! for the `StorageSqlx` wallet storage backend.
//!
//! Abort action cancels a pending (unsigned) transaction and releases
//! any locked UTXOs back to their spendable state.
//!
//! # Abort stops at the accepting word (#165)
//!
//! The store's word decides: abort is honoured while the transaction is
//! `built`, and refused once any acceptance wrote `announced`. This follows
//! the stack's wallet charter section 5 (`wallet.md:97-98`), `tracker.md:25`,
//! and broadcaster B4 (d) and section 6 item 2. An `unproven` transaction
//! always records acceptance. A `sending` transaction is abortable only
//! where its bytes cannot be with a broadcaster (#945, `post_record.rs`): it
//! was never written as leaving, or a post of it that was out alone has
//! reported since the last one started, and every broadcaster on record
//! (there is one) keeps nothing of it. Nobody is asked, and no clock ends
//! the refusal.
//! One with no such record (an earlier version's) is answered by the words
//! below alone. Its label alone does not say whether the post was accepted.
//!
//! Acceptance is read from the transaction, its proof request (`unmined`,
//! `callback`, `unconfirmed`, `completed`, `unfail`, a proof link) and post
//! history, broadcast memory, stored proofs (whatever the request's label,
//! `failed` included), and the host's tracker word
//! (`announced`, `seen`, `mined`, `stale`). The check and the abort share the
//! write lock: the read of the posts in flight in this process and of the
//! record on disk (`post_record_on`) is INSIDE the abort's write
//! transaction. The start of a post is one write on the same writer that
//! reads the payment's standing and refuses the post of one that has
//! ended, and its guard is taken before that write (`post_record.rs`, the
//! rule at its head). So of an abort and a post of one payment one commits
//! first and the other reads it: no payment is both aborted and sent. The
//! chain is not consulted: no header-service or explorer
//! call is made anywhere on the abort path, whether refused or honoured.
//!
//! An honoured `sending` abort fails the transaction, releases its inputs,
//! invalidates its outputs, records `rejected` in broadcast memory, and
//! retires unproven descendants through `retire_poisoned_descendants`.
//! Descendants' outside inputs stay locked for the monitor's later check.
//! An input that another transaction of the wallet spends by its bytes, one
//! that stands (any status but `failed`), is not released: it is spent by
//! that one (`stored_spenders::close_if_spent_here`, the same rule at every
//! release and every opening of a transaction's own outputs).
//! A proven descendant refuses the abort too (`contested_change::shown_mined_on`). The monitor still uses
//! `chain_evidence_for`; that check is not the abort rule.

use crate::error::{Error, Result};
use crate::services::broadcast_memory::{BroadcastStatus, BROADCAST_PROVIDER_CHAIN};
use crate::storage::entities::TransactionStatus;
use chrono::Utc;
use sqlx::sqlite::SqliteConnection;
use sqlx::Row;

use bsv_rs::wallet::{AbortActionArgs, AbortActionResult};

use super::spends::{built_on_rows_of, Line};
use super::StorageSqlx;

// =============================================================================
// Constants
// =============================================================================

/// Length of a transaction ID in hex characters.
const TXID_HEX_LENGTH: usize = 64;

/// Transaction statuses that can be aborted before any broadcast.
const ABORTABLE_STATUSES: &[TransactionStatus] = &[
    TransactionStatus::Unsigned,
    TransactionStatus::Unprocessed,
    TransactionStatus::NoSend,
    TransactionStatus::NonFinal,
    TransactionStatus::Unfail,
];

/// A post may be pending or refused: the stored acceptance decides.
const BROADCAST_STATUSES: &[TransactionStatus] = &[TransactionStatus::Sending];

/// Transaction statuses that cannot be aborted.
const NON_ABORTABLE_STATUSES: &[TransactionStatus] =
    &[TransactionStatus::Completed, TransactionStatus::Failed];

// =============================================================================
// Internal Types
// =============================================================================

/// Transaction entity from database.
#[derive(Debug)]
pub(super) struct TransactionRecord {
    transaction_id: i64,
    status: String,
    is_outgoing: bool,
    pub(super) txid: Option<String>,
}

/// Which abort a transaction's status calls for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AbortKind {
    /// Never broadcast: release the inputs, fail the transaction.
    Pending,
    /// Sending: honoured only without an accepting word, and the
    /// descendants go with it.
    Broadcast,
}

// =============================================================================
// Main Implementation
// =============================================================================

/// Internal implementation of abort_action.
///
/// This function:
/// 1. Finds the transaction by reference (or txid if reference looks like a txid)
/// 2. Validates the transaction can be aborted
/// 3. Releases locked outputs back to spendable state
/// 4. Updates transaction status to 'failed'
///
/// For a `sending` transaction see the module docs: the stored acceptance
/// is checked under the write lock, the descendants are retired after.
///
/// The transaction's own mutations are wrapped in a SQL transaction so that
/// a crash mid-operation does not leave the database in an inconsistent
/// state. If any step fails (via `?`), sqlx automatically rolls back on
/// drop. The descendants of a broadcast abort are retired after the commit;
/// when that fails (a busy store, or the process dying in between) the
/// monitor's review-status pass retires them, and the call still answers
/// its success.
pub async fn abort_action_internal(
    storage: &StorageSqlx,
    user_id: i64,
    args: AbortActionArgs,
) -> Result<AbortActionResult> {
    abort_on(storage, user_id, args, AbortedBy::ItsUser).await
}

/// Who gives an action up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AbortedBy {
    /// Its user, by a call.
    ItsUser,
    /// The monitor's pass that ages out old actions.
    TheMonitor,
}

pub(crate) async fn abort_on(
    storage: &StorageSqlx,
    user_id: i64,
    args: AbortActionArgs,
    by: AbortedBy,
) -> Result<AbortActionResult> {
    let reference = &args.reference;

    // Read and decide under the same lock as the abort, so a concurrent
    // acceptance that committed before this lock cannot be missed.
    let mut db_tx = storage.write_tx().await?;
    let tx = find_transaction(&mut db_tx, user_id, reference).await?;

    let tx = tx.ok_or_else(|| Error::NotFound {
        entity: "transaction".to_string(),
        id: format!("reference or txid '{}'", reference),
    })?;

    // NAMED: the pass that ages out old actions leaves a transaction whose
    // request waits to be sent (#975), and its coins. A payment queued to be
    // sent is not abandoned: ended here, it would go out with its coins free.
    if by == AbortedBy::TheMonitor {
        let waits: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM proven_tx_reqs \
             WHERE txid = ? AND status IN ('unsent', 'sending'))",
        )
        .bind(tx.txid.as_deref())
        .fetch_one(&mut *db_tx)
        .await?;
        if waits {
            return Ok(AbortActionResult { aborted: false });
        }
    }

    // Step 2: Validate the transaction can be aborted
    let kind = validate_transaction_for_abort(&tx, reference)?;
    // What is built on it, read once for the guard and for the end.
    let line = built_on_rows_of(&mut db_tx, tx.transaction_id, tx.txid.as_deref()).await?;
    if let Some(txid) = tx.txid.as_deref() {
        // The shared guard's text and class (`InvalidOperation`), its
        // stored acceptance typed for the host (bsv-rs #439).
        let word = match stored_accepting_word(&mut db_tx, txid).await? {
            None => {
                let shown = line.shown();
                let rows = line
                    .members
                    .iter()
                    .filter(|(_, m)| m.txid.as_deref() == Some(txid));
                let mut rows = rows.map(|(id, _)| *id);
                rows.any(|id| line.shown_by_another(id, &shown))
                    .then(|| SHOWN_WORD.to_string())
            }
            word => word,
        };
        if let Some(word) = word {
            return Err(accepted("abort action", txid, &word).abort_accepted(
                reference,
                bsv_rs::WalletRefusalClass::InvalidOperation,
                Some(txid),
                Some(&tx.status),
                Some(&word),
            ));
        }
        // THE RULE OF A POST (#945, `post_record.rs`): a payment with a post
        // in flight in this process is not aborted, and bytes written as
        // leaving may still be with a broadcaster unless a post of them that
        // was out alone has reported since the last start and every
        // broadcaster on record keeps nothing. Read
        // from this store and its memory alone, under this write; nobody is
        // asked. A payment with no post in flight and no such record is
        // answered by its status, below.
        let record = storage.post_record_on(&mut db_tx, txid).await?;
        if let Some(word) = record.left() {
            return Err(Error::InvalidTransactionStatus(format!(
                "cannot abort action: transaction {txid} was {word}; only a transaction every broadcaster keeps nothing of can be aborted"
            ))
            .abort_accepted(
                reference,
                bsv_rs::WalletRefusalClass::InvalidOperation,
                Some(txid),
                Some(&tx.status),
                Some(&word),
            ));
        }
    }

    match kind {
        AbortKind::Pending => abort_pending(db_tx, &tx, &line, by).await,
        AbortKind::Broadcast => abort_broadcast(storage, db_tx, &tx, &line).await,
    }
}

/// The abort of a never-broadcast transaction.
async fn abort_pending(
    mut db_tx: sqlx::Transaction<'static, sqlx::Sqlite>,
    tx: &TransactionRecord,
    line: &Line,
    by: AbortedBy,
) -> Result<AbortActionResult> {
    // Step 3: Check that transaction outputs haven't been spent
    check_outputs_not_spent(&mut db_tx, tx.transaction_id).await?;

    // Step 4: Release locked outputs (make them spendable again)
    release_locked_outputs(&mut db_tx, line, tx.transaction_id).await?;

    // Step 5: Update transaction status to 'failed'
    update_transaction_status_to_failed(&mut db_tx, line, tx.transaction_id).await?;

    // The abort's mark, which a later take reads (`abort_recovery`). It
    // names the outputs left open here: the review-status pass closes them,
    // and one that no mark names would be opened by no take.
    if let Some(txid) = tx.txid.as_deref() {
        let open = open_outputs_of(&mut db_tx, tx.transaction_id).await?;
        super::abort_recovery::write_abort_mark(
            &mut db_tx,
            txid,
            tx.transaction_id,
            &open,
            Utc::now(),
        )
        .await?;
    }

    // A `noSend` transaction's request ends with its row, in this write, as
    // a broadcast abort's does: `invalid`, so no reader of the request alone
    // takes it for a transaction still to send. Left as it is while another
    // row of the txid that is not failed stands beside it.
    //
    // NAMED: an abort ends the request (#975). On its user's call a request
    // of any other word that is not over ends so too (`unsent` beside an
    // `unprocessed` row is a delayed broadcast a sync brought): nothing sends
    // what the call has given up.
    if let Some(txid) = tx.txid.as_deref().filter(|t| !t.is_empty()) {
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = 'invalid', updated_at = ? \
             WHERE txid = ? AND (status = 'nosend' OR (? AND status NOT IN \
             ('completed', 'invalid', 'doubleSpend', 'failed'))) AND NOT EXISTS \
             (SELECT 1 FROM transactions WHERE txid = ? AND transaction_id != ? \
              AND status != 'failed')",
        )
        .bind(Utc::now())
        .bind(txid)
        .bind(by == AbortedBy::ItsUser)
        .bind(txid)
        .bind(tx.transaction_id)
        .execute(&mut *db_tx)
        .await?;
    }

    // Commit the transaction to make all changes durable.
    super::storage_sqlx::commit(db_tx).await?;

    Ok(AbortActionResult { aborted: true })
}

/// The outputs of `transaction_id` that are open.
async fn open_outputs_of(
    conn: &mut sqlx::SqliteConnection,
    transaction_id: i64,
) -> Result<Vec<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT output_id FROM outputs WHERE transaction_id = ? AND spendable = 1 ORDER BY output_id",
    )
    .bind(transaction_id)
    .fetch_all(&mut *conn)
    .await?)
}

/// The abort of a broadcast transaction (see the module docs).
async fn abort_broadcast(
    storage: &StorageSqlx,
    mut db_tx: sqlx::Transaction<'static, sqlx::Sqlite>,
    tx: &TransactionRecord,
    line: &Line,
) -> Result<AbortActionResult> {
    let txid = tx.txid.as_deref().ok_or_else(|| {
        Error::InvalidTransactionStatus(format!(
            "cannot abort action: transaction with status '{}' has no txid, so its stored acceptance cannot be checked",
            tx.status
        ))
    })?;

    // Everything built on it goes with it, unless something is proven,
    // which means the transaction is on chain after all.
    let rows = line.members.iter();
    let roots: Vec<i64> = rows
        .filter(|(_, m)| m.txid.as_deref() == Some(txid))
        .map(|(id, _)| *id)
        .collect();
    let descendants = line.walk(&roots);
    let members = descendants.iter().map(|(id, _)| &line.members[id]);
    if let Some(proven) = members.into_iter().find(|m| m.status == "completed") {
        return Err(Error::InvalidTransactionStatus(format!(
            "cannot abort action: transaction {} has a proven descendant {}, so it is on chain",
            txid,
            proven.txid.as_deref().unwrap_or_default()
        )));
    }

    let now = Utc::now();

    // Its inputs come back: the caller vouches the transaction never mines.
    release_locked_outputs(&mut db_tx, line, tx.transaction_id).await?;

    // Its own outputs never fund anything again; the ones it closes are
    // named on the abort's mark, which a later take reads
    // (`abort_recovery`).
    let closed = open_outputs_of(&mut db_tx, tx.transaction_id).await?;
    sqlx::query("UPDATE outputs SET spendable = 0, updated_at = ? WHERE transaction_id = ?")
        .bind(now)
        .bind(tx.transaction_id)
        .execute(&mut *db_tx)
        .await?;

    update_transaction_status_to_failed(&mut db_tx, line, tx.transaction_id).await?;

    // The req is invalid: nothing re-sends it, the proof fetcher stops
    // asking for it.
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'invalid', attempts = attempts + 1, updated_at = ? \
         WHERE txid = ? AND status NOT IN ('completed')",
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *db_tx)
    .await?;
    super::abort_recovery::write_abort_mark(&mut db_tx, txid, tx.transaction_id, &closed, now)
        .await?;

    super::storage_sqlx::commit(db_tx).await?;

    // No provider ever skips it again, and the reconciler treats it as a
    // rejected root rather than a candidate.
    storage.mark_broadcast_rejected_quiet(txid).await;

    // Retire the descendants without a network call. Their outside inputs
    // stay locked and are scheduled for the monitor's later check.
    //
    // The abort is committed: from here no store fault is the call's error
    // (a `StoreBusy` would tell the host to repeat a call whose repeat
    // refuses, the root being `failed`). A failed retirement is logged with
    // the marker `post_commit_retire_failed` and left to the monitor's
    // review-status pass, which retires the unproven descendants of a
    // failed root with an `invalid` req and no chain evidence.
    let (restored, kept) = match storage
        .retire_poisoned_descendants(None, txid, tx.transaction_id, now)
        .await
    {
        Ok(counts) => counts,
        Err(e) => {
            post_commit_retire_failed(txid, &e);
            return Ok(AbortActionResult { aborted: true });
        }
    };

    tracing::warn!(
        txid = %txid,
        was = %tx.status,
        descendants = descendants.len(),
        descendant_inputs_restored = restored,
        descendant_inputs_kept = kept,
        "abort_action: sending transaction aborted before any acceptance; inputs released, descendants retired"
    );

    Ok(AbortActionResult { aborted: true })
}

/// Logs a store fault in a broadcast abort's descendants' retirement, after
/// the root's abort committed: the call still answers its success, and the
/// monitor's review-status pass retires the descendants.
pub(crate) fn post_commit_retire_failed(txid: &str, error: &Error) {
    tracing::warn!(
        marker = "post_commit_retire_failed",
        txid = %txid,
        error = %error,
        "abort_action: the abort is committed; retiring its descendants failed, left to the review-status pass"
    );
}

/// The host's abort and retire share the stored accepting word. Callers
/// performing an abort hold their write lock across this check and its writes.
pub(crate) async fn refuse_if_accepted(
    conn: &mut SqliteConnection,
    txid: &str,
    operation: &str,
) -> Result<()> {
    if let Some(word) = accepting_word_for(conn, txid).await? {
        return Err(accepted(operation, txid, &word));
    }
    Ok(())
}

/// The shared guard's refusal of `operation` on a transaction whose
/// acceptance is stored.
fn accepted(operation: &str, txid: &str, word: &str) -> Error {
    Error::InvalidTransactionStatus(format!(
        "cannot {operation}: transaction {txid} has a recorded acceptance ({word}); only a transaction never accepted can be retired"
    ))
}

/// The guard's word for a transaction a mined child shows in the chain.
const SHOWN_WORD: &str = "a transaction built on it is proven";

/// [`stored_accepting_word`], or a transaction built on it is proven: the
/// chain holds it.
async fn accepting_word_for(conn: &mut SqliteConnection, txid: &str) -> Result<Option<String>> {
    if let Some(word) = stored_accepting_word(conn, txid).await? {
        return Ok(Some(word));
    }
    let shown = super::contested_change::shown_mined_txid_on(conn, txid).await?;
    Ok(shown.then(|| SHOWN_WORD.to_string()))
}

/// Reads only stored words, including acceptance kept after a later refusal
/// replaced a provider's memory row. `sending` / `unsent` precede the post.
/// Each reader below asks one table, in the order written; the earliest
/// reader holding a word names the refusal.
async fn stored_accepting_word(conn: &mut SqliteConnection, txid: &str) -> Result<Option<String>> {
    if let Some(word) = transaction_accepting_word(conn, txid).await? {
        return Ok(Some(word));
    }
    if let Some(word) = request_accepting_word(conn, txid).await? {
        return Ok(Some(word));
    }
    if let Some(word) = memory_accepting_word(conn, txid).await? {
        return Ok(Some(word));
    }
    if let Some(word) = proof_accepting_word(conn, txid).await? {
        return Ok(Some(word));
    }
    tracker_accepting_word(conn, txid).await
}

/// The transaction's own status past the post, or a stored proof link.
async fn transaction_accepting_word(
    conn: &mut SqliteConnection,
    txid: &str,
) -> Result<Option<String>> {
    let status: Option<String> = sqlx::query_scalar(
        "SELECT status FROM transactions WHERE txid = ? \
         AND (status IN ('unproven', 'completed') OR proven_tx_id IS NOT NULL) LIMIT 1",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(status.map(|status| format!("transaction status '{status}' or a stored proof link")))
}

/// The proof request past the post, or an acceptance in its post history.
/// `unfail` is the unfail task finding a merkle path for a failed request:
/// the strongest word (the keeper, #165). A path stored as a proof is read
/// by `proof_accepting_word` whatever the request's label says.
async fn request_accepting_word(conn: &mut SqliteConnection, txid: &str) -> Result<Option<String>> {
    let req: Option<(String, String, Option<i64>)> =
        sqlx::query_as("SELECT status, history, proven_tx_id FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    let Some((status, history, proof)) = req else {
        return Ok(None);
    };
    if matches!(
        status.as_str(),
        "unmined" | "callback" | "unconfirmed" | "completed" | "unfail"
    ) || proof.is_some()
    {
        return Ok(Some(format!("proof request past the post ('{status}')")));
    }
    if serde_json::from_str::<serde_json::Value>(&history)
        .is_ok_and(|history| history_has_acceptance(&history, txid))
    {
        return Ok(Some("acceptance in the request's post history".to_string()));
    }
    Ok(None)
}

/// A broadcaster's memory row that accepted, saw or mined the transaction,
/// or that records it handed to a broadcaster in a post the broadcaster
/// took: the bytes left the wallet, so the abort is refused as it is for
/// an acceptance. The row is read here as "may have left", never as a take.
async fn memory_accepting_word(conn: &mut SqliteConnection, txid: &str) -> Result<Option<String>> {
    let memory: Option<(String, String)> = sqlx::query_as(
        "SELECT provider, status FROM broadcast_seen \
         WHERE txid = ? AND status IN ('accepted', 'handed', 'seen', 'mined') LIMIT 1",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(memory.map(|(provider, status)| format!("{provider} recorded '{status}'")))
}

/// A stored merkle proof for the transaction.
async fn proof_accepting_word(conn: &mut SqliteConnection, txid: &str) -> Result<Option<String>> {
    let proof: Option<i64> =
        sqlx::query_scalar("SELECT proven_tx_id FROM proven_txs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?;
    Ok(proof.map(|_| "a stored merkle proof".to_string()))
}

/// A tracker word past `built`, when the host keeps the tracker's table in
/// this store (the CLI does; a standalone toolbox store need not).
async fn tracker_accepting_word(conn: &mut SqliteConnection, txid: &str) -> Result<Option<String>> {
    let tracker_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'tracker_states')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !tracker_exists {
        return Ok(None);
    }
    let word: Option<String> = sqlx::query_scalar(
        "SELECT word FROM tracker_states WHERE txid = ? \
         AND word IN ('announced', 'seen', 'mined', 'stale') LIMIT 1",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(word.map(|word| format!("tracker word '{word}'")))
}

/// Read structured post results, never words quoted in a refusal's text.
pub(super) fn history_has_acceptance(value: &serde_json::Value, txid: &str) -> bool {
    match value {
        serde_json::Value::Array(values) => values.iter().any(|v| history_has_acceptance(v, txid)),
        serde_json::Value::Object(fields) => {
            if fields
                .get("txid")
                .and_then(|v| v.as_str())
                .is_some_and(|id| id != txid)
            {
                return false;
            }
            if fields
                .get("status")
                .and_then(|v| v.as_str())
                .is_some_and(|status| {
                    matches!(
                        status,
                        "success"
                            | "accepted"
                            | "announced"
                            | "seen"
                            | "mined"
                            | "stale"
                            | "unproven"
                            | "unmined"
                            | "callback"
                            | "unconfirmed"
                            | "completed"
                    )
                })
            {
                return true;
            }
            [
                "notes",
                "words",
                "sendWithResults",
                "txid_results",
                "txids",
                "results",
            ]
            .iter()
            .filter_map(|key| fields.get(*key))
            .any(|v| history_has_acceptance(v, txid))
        }
        _ => false,
    }
}

/// The chain evidence the wallet holds for `txid`, described, or `None`.
///
/// Chain evidence is a validated proof (`proven_txs`), a `mined` row from
/// any provider, or the chain pseudo-provider's `seen`. A broadcaster's
/// `accepted` / `seen` and the network pseudo-provider's `seen` are not,
/// however often they were refreshed. A proof row of a transaction of
/// exactly 64 bytes is none (BRC-237, `proof_leaf::path_can_prove`).
pub(crate) async fn chain_evidence_for(
    storage: &StorageSqlx,
    txid: &str,
) -> Result<Option<String>> {
    let proven: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT raw_tx FROM proven_txs WHERE txid = ?")
            .bind(txid)
            .fetch_optional(storage.pool())
            .await?;
    if proven.is_some_and(|raw| crate::proof_leaf::path_can_prove(&raw)) {
        return Ok(Some("a validated merkle proof".to_string()));
    }
    let records = storage
        .broadcast_records(None, std::slice::from_ref(&txid.to_string()))
        .await?;
    for record in &records {
        match record.ladder_status() {
            Some(BroadcastStatus::Mined) => {
                return Ok(Some(format!("{} reports it mined", record.provider)));
            }
            Some(BroadcastStatus::Seen) if record.provider == BROADCAST_PROVIDER_CHAIN => {
                return Ok(Some("the chain index has seen it".to_string()));
            }
            _ => {}
        }
    }
    Ok(None)
}

// =============================================================================
// Helper Functions
// =============================================================================

/// Find a transaction by reference or txid.
///
/// First searches by reference. If not found and the reference looks like
/// a txid (64 hex characters), also searches by txid.
pub(super) async fn find_transaction(
    conn: &mut SqliteConnection,
    user_id: i64,
    reference: &str,
) -> Result<Option<TransactionRecord>> {
    // First, try to find by reference
    let tx = find_transaction_by_reference(&mut *conn, user_id, reference).await?;

    if tx.is_some() {
        return Ok(tx);
    }

    // If not found and reference looks like a txid, try finding by txid
    if is_potential_txid(reference) {
        return find_transaction_by_txid(&mut *conn, user_id, reference).await;
    }

    Ok(None)
}

/// Find transaction by reference string.
async fn find_transaction_by_reference(
    conn: &mut SqliteConnection,
    user_id: i64,
    reference: &str,
) -> Result<Option<TransactionRecord>> {
    let row = sqlx::query(
        r#"
        SELECT transaction_id, status, is_outgoing, txid
        FROM transactions
        WHERE user_id = ? AND reference = ?
        "#,
    )
    .bind(user_id)
    .bind(reference)
    .fetch_optional(&mut *conn)
    .await?;

    match row {
        Some(row) => Ok(Some(TransactionRecord {
            transaction_id: row.get("transaction_id"),
            status: row.get("status"),
            is_outgoing: row.get::<i32, _>("is_outgoing") != 0,
            txid: row.get("txid"),
        })),
        None => Ok(None),
    }
}

/// Find transaction by txid.
async fn find_transaction_by_txid(
    conn: &mut SqliteConnection,
    user_id: i64,
    txid: &str,
) -> Result<Option<TransactionRecord>> {
    let row = sqlx::query(
        r#"
        SELECT transaction_id, status, is_outgoing, txid
        FROM transactions
        WHERE user_id = ? AND txid = ?
        "#,
    )
    .bind(user_id)
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;

    match row {
        Some(row) => Ok(Some(TransactionRecord {
            transaction_id: row.get("transaction_id"),
            status: row.get("status"),
            is_outgoing: row.get::<i32, _>("is_outgoing") != 0,
            txid: row.get("txid"),
        })),
        None => Ok(None),
    }
}

/// Check if a string could potentially be a transaction ID.
fn is_potential_txid(s: &str) -> bool {
    s.len() == TXID_HEX_LENGTH && s.chars().all(|c| c.is_ascii_hexdigit())
}

/// Parse transaction status from string.
fn parse_status(status: &str) -> Option<TransactionStatus> {
    match status.to_lowercase().as_str() {
        "completed" => Some(TransactionStatus::Completed),
        "unprocessed" => Some(TransactionStatus::Unprocessed),
        "sending" => Some(TransactionStatus::Sending),
        "unproven" => Some(TransactionStatus::Unproven),
        "unsigned" => Some(TransactionStatus::Unsigned),
        "nosend" => Some(TransactionStatus::NoSend),
        "nonfinal" => Some(TransactionStatus::NonFinal),
        "failed" => Some(TransactionStatus::Failed),
        "unfail" => Some(TransactionStatus::Unfail),
        _ => None,
    }
}

/// Validate that the transaction can be aborted, and how.
fn validate_transaction_for_abort(tx: &TransactionRecord, reference: &str) -> Result<AbortKind> {
    // ts-stack@edf6e03 StorageProvider.ts:716-720 classes these reference refusals.
    // Must be an outgoing transaction
    if !tx.is_outgoing {
        return Err(Error::InvalidTransactionStatus(
            "cannot abort action: must be an outgoing transaction".to_string(),
        )
        .into_invalid_parameter());
    }

    // Parse and validate status
    let status = parse_status(&tx.status).ok_or_else(|| {
        Error::InvalidTransactionStatus(format!("unknown transaction status: {}", tx.status))
    })?;

    // The status guard keeps its reference class, `InvalidParameter`; the
    // acceptance it reads is the status itself (bsv-rs #439).
    if status == TransactionStatus::Unproven {
        return Err(Error::InvalidTransactionStatus(format!(
            "cannot abort action: action with status '{}' records an acceptance and cannot be aborted",
            tx.status
        ))
        .abort_accepted(
            reference,
            bsv_rs::WalletRefusalClass::InvalidParameter,
            tx.txid.as_deref(),
            Some(&tx.status),
            None,
        ));
    }

    // Check if status is abortable
    if ABORTABLE_STATUSES.contains(&status) {
        return Ok(AbortKind::Pending);
    }

    // Sending: abortable without an accepting word (checked by the caller).
    if BROADCAST_STATUSES.contains(&status) {
        return Ok(AbortKind::Broadcast);
    }

    // Check if status is explicitly non-abortable
    if NON_ABORTABLE_STATUSES.contains(&status) {
        return Err(Error::InvalidTransactionStatus(format!(
            "cannot abort action: action with status '{}' cannot be aborted",
            tx.status
        ))
        .into_invalid_parameter());
    }

    // Unknown status - treat as non-abortable
    Err(Error::InvalidTransactionStatus(format!(
        "cannot abort action: unexpected transaction status '{}'",
        tx.status
    ))
    .into_invalid_parameter())
}

/// Check that the transaction's outputs have not been spent by another transaction.
async fn check_outputs_not_spent(conn: &mut SqliteConnection, transaction_id: i64) -> Result<()> {
    // Check if any outputs created by this transaction have been spent
    let row = sqlx::query(
        r#"
        SELECT COUNT(*) as count
        FROM outputs
        WHERE transaction_id = ? AND spent_by IS NOT NULL
        "#,
    )
    .bind(transaction_id)
    .fetch_one(&mut *conn)
    .await?;

    let count: i64 = row.get("count");

    if count > 0 {
        return Err(Error::InvalidTransactionStatus(
            "cannot abort action: transaction has outputs that have been spent".to_string(),
        ));
    }

    Ok(())
}

/// Release outputs that were locked (marked as spent) by this transaction.
///
/// This sets `spendable = true` and `spent_by = NULL` for outputs that
/// were being spent by this transaction, but for one that another
/// transaction still standing spends by its bytes, which is spent by that one.
async fn release_locked_outputs(
    conn: &mut SqliteConnection,
    line: &Line,
    transaction_id: i64,
) -> Result<()> {
    let now = Utc::now();

    // Find outputs that were being spent by this transaction and release them
    // These are change outputs from previous transactions that were reserved
    // for this (now aborted) transaction.
    let released: Vec<i64> = sqlx::query_scalar(
        r#"
        UPDATE outputs
        SET spendable = 1, spent_by = NULL, spending_description = NULL, updated_at = ?
        WHERE spent_by = ?
        RETURNING output_id
        "#,
    )
    .bind(now)
    .bind(transaction_id)
    .fetch_all(&mut *conn)
    .await?;
    super::stored_spenders::close_or_hold_on(conn, &released, Some(transaction_id), line).await?;

    Ok(())
}

/// Update transaction status to 'failed'.
async fn update_transaction_status_to_failed(
    conn: &mut SqliteConnection,
    line: &Line,
    transaction_id: i64,
) -> Result<()> {
    let now = Utc::now();

    sqlx::query(
        r#"
        UPDATE transactions
        SET status = 'failed', updated_at = ?
        WHERE transaction_id = ?
        "#,
    )
    .bind(now)
    .bind(transaction_id)
    .execute(&mut *conn)
    .await?;
    super::contested_change::record_ended_with(conn, line, transaction_id, now).await
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::broadcast_memory::{
        BROADCAST_PROVIDER_NETWORK, BROADCAST_STATUS_ACCEPTED, BROADCAST_STATUS_MINED,
        BROADCAST_STATUS_REJECTED, BROADCAST_STATUS_SEEN, PROVIDER_ARCADE_V2, PROVIDER_TAAL_ARC,
    };
    use crate::storage::traits::AuthId;
    use crate::storage::WalletStorageWriter;

    /// The message of an `InvalidParameter` refusal: a reference guard's
    /// `WalletRefusal`, or the unproven-status guard's typed acceptance
    /// (bsv-rs #439), which keeps the same class and text.
    fn invalid_parameter_message(error: Error) -> String {
        match error {
            Error::SdkError(bsv_rs::Error::WalletRefusal {
                class: bsv_rs::WalletRefusalClass::InvalidParameter,
                message,
            }) => message,
            Error::SdkError(bsv_rs::Error::AbortAccepted(acceptance))
                if acceptance.class == bsv_rs::WalletRefusalClass::InvalidParameter =>
            {
                assert_eq!(acceptance.status.as_deref(), Some("unproven"));
                acceptance.message
            }
            other => panic!("Expected InvalidParameter error, got: {other:?}"),
        }
    }

    /// Helper to create test storage
    async fn setup_test_storage() -> (StorageSqlx, i64, AuthId) {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"0".repeat(64))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66);
        let (user, _) = storage.find_or_insert_user(&identity_key).await.unwrap();
        let auth = AuthId::with_user_id(&identity_key, user.user_id);

        (storage, user.user_id, auth)
    }

    /// Helper to insert a test transaction
    async fn insert_test_transaction(
        storage: &StorageSqlx,
        user_id: i64,
        reference: &str,
        status: &str,
        is_outgoing: bool,
        txid: Option<&str>,
    ) -> i64 {
        let now = Utc::now();

        let result = sqlx::query(
            r#"
            INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, description, txid, version, lock_time, created_at, updated_at)
            VALUES (?, ?, ?, ?, 1000, 'Test transaction', ?, 1, 0, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(status)
        .bind(reference)
        .bind(if is_outgoing { 1 } else { 0 })
        .bind(txid)
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .unwrap();

        result.last_insert_rowid()
    }

    /// Helper to insert a test output
    async fn insert_test_output(
        storage: &StorageSqlx,
        user_id: i64,
        transaction_id: i64,
        vout: i32,
        spendable: bool,
        spent_by: Option<i64>,
    ) -> i64 {
        let now = Utc::now();
        let txid = "c".repeat(64);

        let result = sqlx::query(
            r#"
            INSERT INTO outputs (user_id, transaction_id, vout, satoshis, spendable, change, provided_by, purpose, type, txid, spent_by, created_at, updated_at)
            VALUES (?, ?, ?, 1000, ?, 1, 'storage', 'change', 'P2PKH', ?, ?, ?, ?)
            "#,
        )
        .bind(user_id)
        .bind(transaction_id)
        .bind(vout)
        .bind(if spendable { 1 } else { 0 })
        .bind(&txid)
        .bind(spent_by)
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .unwrap();

        result.last_insert_rowid()
    }

    /// Helper to get transaction status
    async fn get_transaction_status(storage: &StorageSqlx, transaction_id: i64) -> String {
        let row = sqlx::query("SELECT status FROM transactions WHERE transaction_id = ?")
            .bind(transaction_id)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        row.get("status")
    }

    /// Helper to check if output is spendable
    async fn is_output_spendable(storage: &StorageSqlx, output_id: i64) -> bool {
        let row = sqlx::query("SELECT spendable FROM outputs WHERE output_id = ?")
            .bind(output_id)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        let spendable: i32 = row.get("spendable");
        spendable != 0
    }

    /// Helper to check if output's spent_by is null
    async fn is_output_spent_by_null(storage: &StorageSqlx, output_id: i64) -> bool {
        let row = sqlx::query("SELECT spent_by FROM outputs WHERE output_id = ?")
            .bind(output_id)
            .fetch_one(storage.pool())
            .await
            .unwrap();
        let spent_by: Option<i64> = row.get("spent_by");
        spent_by.is_none()
    }

    // -------------------------------------------------------------------------
    // Test 1: Abort unsigned transaction - success
    // -------------------------------------------------------------------------

    /// Asks the door to abort `reference` and requires the accepting-word
    /// refusal (#165), with the site class and text containing `expected`.
    async fn abort_refused_as_accepted(
        storage: &StorageSqlx,
        user_id: i64,
        reference: &str,
        expected: &str,
        expected_class: bsv_rs::WalletRefusalClass,
    ) {
        let err = abort_action_internal(
            storage,
            user_id,
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await
        .unwrap_err();
        // The typed record (bsv-rs #439): the guard's class and text, the
        // caller's reference, and the accepting word when the shared guard
        // read one; its display is the guard's text.
        let sdk = bsv_rs::Error::from(err);
        let text = sdk.to_string();
        match sdk {
            bsv_rs::Error::AbortAccepted(acceptance) => {
                assert_eq!(acceptance.class, expected_class);
                assert!(
                    acceptance.message.contains(expected),
                    "{}",
                    acceptance.message
                );
                assert_eq!(text, acceptance.message);
                assert_eq!(acceptance.reference, reference);
                if expected_class == bsv_rs::WalletRefusalClass::InvalidOperation {
                    let word = acceptance.accepting_word.as_deref().unwrap();
                    assert!(acceptance.message.contains(word), "{}", acceptance.message);
                    assert!(acceptance.txid.is_some());
                }
            }
            other => panic!("Expected {expected_class:?}, got: {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_abort_unsigned_transaction_success() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create an unsigned outgoing transaction
        let reference = "test-abort-ref-1";
        let tx_id =
            insert_test_transaction(&storage, user_id, reference, "unsigned", true, None).await;

        // Create a previous transaction with outputs
        let prev_tx_id = insert_test_transaction(
            &storage,
            user_id,
            "prev-tx-ref",
            "completed",
            true,
            Some(&"b".repeat(64)),
        )
        .await;

        // Create an output from the previous transaction that is being spent by our unsigned tx
        let output_id =
            insert_test_output(&storage, user_id, prev_tx_id, 0, false, Some(tx_id)).await;

        // Verify initial state
        assert!(!is_output_spendable(&storage, output_id).await);
        assert!(!is_output_spent_by_null(&storage, output_id).await);

        // Abort the transaction
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await
        .unwrap();

        // Verify result
        assert!(result.aborted);

        // Verify transaction status changed to 'failed'
        assert_eq!(get_transaction_status(&storage, tx_id).await, "failed");

        // Verify output is now spendable and spent_by is null
        assert!(is_output_spendable(&storage, output_id).await);
        assert!(is_output_spent_by_null(&storage, output_id).await);
    }

    // -------------------------------------------------------------------------
    // Test 2: Abort signed/completed transaction - should fail
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_completed_transaction_fails() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create a completed outgoing transaction
        let reference = "test-abort-ref-2";
        let _tx_id = insert_test_transaction(
            &storage,
            user_id,
            reference,
            "completed",
            true,
            Some(&"d".repeat(64)),
        )
        .await;

        // Try to abort the transaction
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await;

        // The reference classes this status as an invalid parameter.
        assert!(result.is_err());
        let msg = invalid_parameter_message(result.unwrap_err());
        assert!(msg.contains("cannot be aborted"));
        assert!(msg.contains("completed"));
    }

    // -------------------------------------------------------------------------
    // Test 3: Abort non-existent reference - should fail
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_nonexistent_reference_fails() {
        let (storage, _user_id, auth) = setup_test_storage().await;

        // Try to abort a non-existent transaction
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: "nonexistent-reference".to_string(),
            },
        )
        .await;

        // Should fail with NotFound
        assert!(result.is_err());
        let err = result.unwrap_err();
        match err {
            Error::NotFound { entity, .. } => {
                assert_eq!(entity, "transaction");
            }
            _ => panic!("Expected NotFound error, got: {:?}", err),
        }
    }

    // -------------------------------------------------------------------------
    // Test 4: Abort under a user number the action does not carry - should fail
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_under_another_number_fails() {
        let (storage, user_id, _auth) = setup_test_storage().await;

        // Create an unsigned outgoing transaction for user 1
        let reference = "test-abort-ref-4";
        let _tx_id =
            insert_test_transaction(&storage, user_id, reference, "unsigned", true, None).await;

        // Try to abort the transaction under another number
        let result = abort_action_internal(
            &storage,
            user_id + 1,
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await;

        // Should fail with NotFound (the action is not that number's)
        assert!(result.is_err());
        let err = result.unwrap_err();
        match err {
            Error::NotFound { entity, .. } => {
                assert_eq!(entity, "transaction");
            }
            _ => panic!("Expected NotFound error, got: {:?}", err),
        }
    }

    // -------------------------------------------------------------------------
    // Test 5: Verify outputs released after abort
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_outputs_released_after_abort() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create an unsigned outgoing transaction
        let reference = "test-abort-ref-5";
        let tx_id =
            insert_test_transaction(&storage, user_id, reference, "unsigned", true, None).await;

        // Create a previous completed transaction
        let prev_tx_id = insert_test_transaction(
            &storage,
            user_id,
            "prev-tx-ref-5",
            "completed",
            true,
            Some(&"e".repeat(64)),
        )
        .await;

        // Create multiple outputs that are being spent by the unsigned tx
        let output1_id =
            insert_test_output(&storage, user_id, prev_tx_id, 0, false, Some(tx_id)).await;
        let output2_id =
            insert_test_output(&storage, user_id, prev_tx_id, 1, false, Some(tx_id)).await;
        let output3_id =
            insert_test_output(&storage, user_id, prev_tx_id, 2, false, Some(tx_id)).await;

        // Also create an output that is NOT being spent (should remain unchanged)
        let output4_id = insert_test_output(&storage, user_id, prev_tx_id, 3, true, None).await;

        // Verify initial state
        assert!(!is_output_spendable(&storage, output1_id).await);
        assert!(!is_output_spendable(&storage, output2_id).await);
        assert!(!is_output_spendable(&storage, output3_id).await);
        assert!(is_output_spendable(&storage, output4_id).await);

        // Abort the transaction
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await
        .unwrap();

        assert!(result.aborted);

        // Verify all locked outputs are now released
        assert!(is_output_spendable(&storage, output1_id).await);
        assert!(is_output_spendable(&storage, output2_id).await);
        assert!(is_output_spendable(&storage, output3_id).await);
        assert!(is_output_spent_by_null(&storage, output1_id).await);
        assert!(is_output_spent_by_null(&storage, output2_id).await);
        assert!(is_output_spent_by_null(&storage, output3_id).await);

        // Verify the unrelated output is still unchanged
        assert!(is_output_spendable(&storage, output4_id).await);
        assert!(is_output_spent_by_null(&storage, output4_id).await);
    }

    // -------------------------------------------------------------------------
    // Test 6: Abort unprocessed transaction - should succeed
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_unprocessed_transaction_success() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create an unprocessed outgoing transaction
        let reference = "test-abort-ref-6";
        let tx_id =
            insert_test_transaction(&storage, user_id, reference, "unprocessed", true, None).await;

        // Abort the transaction
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await
        .unwrap();

        assert!(result.aborted);
        assert_eq!(get_transaction_status(&storage, tx_id).await, "failed");
    }

    // -------------------------------------------------------------------------
    // Test 7: Abort incoming transaction - should fail
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_incoming_transaction_fails() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create an unsigned incoming transaction (is_outgoing = false)
        let reference = "test-abort-ref-7";
        let _tx_id = insert_test_transaction(
            &storage, user_id, reference, "unsigned", false, // incoming
            None,
        )
        .await;

        // Try to abort the transaction
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await;

        // Should fail - can't abort incoming transactions
        assert!(result.is_err());
        let msg = invalid_parameter_message(result.unwrap_err());
        assert!(msg.contains("must be an outgoing transaction"));
    }

    // -------------------------------------------------------------------------
    // Test 7b: Abort incoming transaction by txid - should fail
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_incoming_transaction_by_txid_fails() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create an unsigned incoming transaction with a txid
        let reference = "test-abort-ref-7b";
        let txid = "5".repeat(64);
        let _tx_id = insert_test_transaction(
            &storage,
            user_id,
            reference,
            "unsigned",
            false, // incoming
            Some(&txid),
        )
        .await;

        // Try to abort the transaction using txid
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: txid.clone(),
            },
        )
        .await;

        // Should fail - can't abort incoming transactions
        assert!(result.is_err());
        let msg = invalid_parameter_message(result.unwrap_err());
        assert!(msg.contains("must be an outgoing transaction"));
    }

    // -------------------------------------------------------------------------
    // Test 8: Abort failed transaction - should fail
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_failed_transaction_fails() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create a failed outgoing transaction
        let reference = "test-abort-ref-8";
        let _tx_id =
            insert_test_transaction(&storage, user_id, reference, "failed", true, None).await;

        // Try to abort the transaction
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await;

        // Should fail - can't abort already failed transactions
        assert!(result.is_err());
        let msg = invalid_parameter_message(result.unwrap_err());
        assert!(msg.contains("cannot be aborted"));
    }

    // -------------------------------------------------------------------------
    // Test 9: Abort by txid - should succeed
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_by_txid_success() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create an unsigned outgoing transaction with a txid
        let reference = "test-abort-ref-9";
        let txid = "f".repeat(64);
        let tx_id =
            insert_test_transaction(&storage, user_id, reference, "unsigned", true, Some(&txid))
                .await;

        // Abort using the txid as reference
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: txid.clone(),
            },
        )
        .await
        .unwrap();

        assert!(result.aborted);
        assert_eq!(get_transaction_status(&storage, tx_id).await, "failed");
    }

    // -------------------------------------------------------------------------
    // Test 10: Abort nosend transaction - should succeed
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_nosend_transaction_success() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create a nosend outgoing transaction
        let reference = "test-abort-ref-10";
        let tx_id =
            insert_test_transaction(&storage, user_id, reference, "nosend", true, None).await;

        // Abort the transaction
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await
        .unwrap();

        assert!(result.aborted);
        assert_eq!(get_transaction_status(&storage, tx_id).await, "failed");
    }

    // -------------------------------------------------------------------------
    // Test 11: Abort sending transaction after acceptance - refused
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_sending_with_an_accepting_broadcaster_is_refused() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // A sending outgoing transaction the broadcaster accepted.
        let reference = "test-abort-ref-11";
        let txid = "a".repeat(64);
        let tx_id =
            insert_test_transaction(&storage, user_id, reference, "sending", true, Some(&txid))
                .await;
        storage
            .record_broadcast_status(&txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_ACCEPTED)
            .await
            .unwrap();

        abort_refused_as_accepted(
            &storage,
            auth.user_id.unwrap(),
            reference,
            "acceptance",
            bsv_rs::WalletRefusalClass::InvalidOperation,
        )
        .await;
        assert_eq!(get_transaction_status(&storage, tx_id).await, "sending");
    }

    // -------------------------------------------------------------------------
    // Test 12: An unaccepted sending root is aborted and its descendants retired
    // -------------------------------------------------------------------------

    /// A proven_tx_req for `txid` (what the broadcast path leaves behind).
    async fn insert_test_req(storage: &StorageSqlx, txid: &str, status: &str) {
        let now = Utc::now();
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, created_at, updated_at) \
             VALUES (?, ?, 0, '{}', 0, '{}', X'01000000', ?, ?)",
        )
        .bind(txid)
        .bind(status)
        .bind(now)
        .bind(now)
        .execute(storage.writer())
        .await
        .unwrap();
    }

    async fn req_status(storage: &StorageSqlx, txid: &str) -> String {
        sqlx::query_scalar("SELECT status FROM proven_tx_reqs WHERE txid = ?")
            .bind(txid)
            .fetch_one(storage.pool())
            .await
            .unwrap()
    }

    async fn memory_statuses(storage: &StorageSqlx, txid: &str) -> Vec<(String, String)> {
        let mut rows: Vec<(String, String)> = storage
            .broadcast_records(None, std::slice::from_ref(&txid.to_string()))
            .await
            .unwrap()
            .into_iter()
            .map(|r| (r.provider, r.status))
            .collect();
        rows.sort();
        rows
    }

    async fn locked_check_verdict(storage: &StorageSqlx, output_id: i64) -> Option<String> {
        sqlx::query_scalar("SELECT last_verdict FROM locked_input_checks WHERE output_id = ?")
            .bind(output_id)
            .fetch_optional(storage.pool())
            .await
            .unwrap()
    }

    /// The 2026-09-03 shape: a completed coin funds the aborted head spend
    /// `A`; `A`'s change funds a descendant `D` together with another
    /// completed coin; `D` has change of its own.
    struct BroadcastChain {
        a: i64,
        a_txid: String,
        d: i64,
        d_txid: String,
        /// Completed coin spent by A.
        coin_a: i64,
        /// A's change, spent by D.
        change_a: i64,
        /// Completed coin spent by D (outside the poisoned set).
        coin_d: i64,
        /// D's change.
        change_d: i64,
    }

    async fn seed_broadcast_chain(
        storage: &StorageSqlx,
        user_id: i64,
        reference: &str,
    ) -> BroadcastChain {
        let a_txid = "1".repeat(64);
        let d_txid = "2".repeat(64);
        let funding = insert_test_transaction(
            storage,
            user_id,
            "funding-ref",
            "completed",
            true,
            Some(&"f".repeat(64)),
        )
        .await;
        let a =
            insert_test_transaction(storage, user_id, reference, "unproven", true, Some(&a_txid))
                .await;
        let d = insert_test_transaction(
            storage,
            user_id,
            "desc-ref",
            "unproven",
            true,
            Some(&d_txid),
        )
        .await;
        let coin_a = insert_test_output(storage, user_id, funding, 0, false, Some(a)).await;
        let coin_d = insert_test_output(storage, user_id, funding, 1, false, Some(d)).await;
        let change_a = insert_test_output(storage, user_id, a, 0, false, Some(d)).await;
        let change_d = insert_test_output(storage, user_id, d, 0, true, None).await;
        insert_test_req(storage, &a_txid, "unmined").await;
        insert_test_req(storage, &d_txid, "unmined").await;
        BroadcastChain {
            a,
            a_txid,
            d,
            d_txid,
            coin_a,
            change_a,
            coin_d,
            change_d,
        }
    }

    async fn seed_unaccepted_root(
        storage: &StorageSqlx,
        user_id: i64,
        reference: &str,
    ) -> BroadcastChain {
        let c = seed_broadcast_chain(storage, user_id, reference).await;
        sqlx::query("UPDATE transactions SET status = 'sending' WHERE transaction_id = ?")
            .bind(c.a)
            .execute(storage.writer())
            .await
            .unwrap();
        sqlx::query("UPDATE proven_tx_reqs SET status = 'unsent' WHERE txid = ?")
            .bind(&c.a_txid)
            .execute(storage.writer())
            .await
            .unwrap();
        c
    }

    #[tokio::test]
    async fn test_abort_sending_without_acceptance_releases_inputs_and_retires_descendants() {
        use crate::storage::traits::WalletStorageProvider;

        let (storage, user_id, auth) = setup_test_storage().await;
        let reference = "test-abort-ref-12";
        let c = seed_unaccepted_root(&storage, user_id, reference).await;

        // Every named instance refused the root; only the descendant was accepted.
        let services = std::sync::Arc::new(crate::services::mock::MockWalletServices::new());
        storage.set_services(services.clone());
        for _ in 0..4 {
            storage
                .record_broadcast_status(&c.a_txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_REJECTED)
                .await
                .unwrap();
        }
        storage
            .record_broadcast_status(
                &c.a_txid,
                BROADCAST_PROVIDER_NETWORK,
                BROADCAST_STATUS_REJECTED,
            )
            .await
            .unwrap();
        storage
            .record_broadcast_status(&c.d_txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_ACCEPTED)
            .await
            .unwrap();
        assert!(chain_evidence_for(&storage, &c.a_txid)
            .await
            .unwrap()
            .is_none());

        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await
        .unwrap();
        assert!(result.aborted);

        // The aborted transaction: failed, req invalid, its input released,
        // its change dead.
        assert_eq!(get_transaction_status(&storage, c.a).await, "failed");
        assert_eq!(req_status(&storage, &c.a_txid).await, "invalid");
        assert!(is_output_spendable(&storage, c.coin_a).await);
        assert!(is_output_spent_by_null(&storage, c.coin_a).await);
        assert!(!is_output_spendable(&storage, c.change_a).await);

        // The descendant: failed, req invalid, its own change dead, the
        // poisoned input left as it was, and the outside coin KEPT locked
        // (no chain call on the abort path) with a re-check scheduled.
        assert_eq!(get_transaction_status(&storage, c.d).await, "failed");
        assert_eq!(req_status(&storage, &c.d_txid).await, "invalid");
        assert!(!is_output_spendable(&storage, c.change_d).await);
        assert!(!is_output_spent_by_null(&storage, c.change_a).await);
        assert!(!is_output_spendable(&storage, c.coin_d).await);
        assert!(!is_output_spent_by_null(&storage, c.coin_d).await);
        assert_eq!(
            locked_check_verdict(&storage, c.coin_d).await.as_deref(),
            Some("unknown")
        );

        // The memory forgets both: every row rejected, plus the network's.
        assert_eq!(
            memory_statuses(&storage, &c.a_txid).await,
            vec![
                (
                    PROVIDER_ARCADE_V2.to_string(),
                    BROADCAST_STATUS_REJECTED.to_string()
                ),
                (
                    BROADCAST_PROVIDER_NETWORK.to_string(),
                    BROADCAST_STATUS_REJECTED.to_string()
                ),
            ]
        );
        assert_eq!(
            memory_statuses(&storage, &c.d_txid).await,
            vec![
                (
                    PROVIDER_ARCADE_V2.to_string(),
                    BROADCAST_STATUS_REJECTED.to_string()
                ),
                (
                    BROADCAST_PROVIDER_NETWORK.to_string(),
                    BROADCAST_STATUS_REJECTED.to_string()
                ),
            ]
        );
        assert_eq!(services.total_calls(), 0, "no explorer or header call");
    }

    #[tokio::test]
    async fn test_abort_unproven_with_chain_seen_row_is_refused() {
        let (storage, user_id, auth) = setup_test_storage().await;
        let reference = "test-abort-ref-12b";
        let c = seed_broadcast_chain(&storage, user_id, reference).await;
        storage
            .record_broadcast_status(&c.a_txid, BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN)
            .await
            .unwrap();

        abort_refused_as_accepted(
            &storage,
            auth.user_id.unwrap(),
            reference,
            "records an acceptance",
            bsv_rs::WalletRefusalClass::InvalidParameter,
        )
        .await;
        // Nothing moved.
        assert_eq!(get_transaction_status(&storage, c.a).await, "unproven");
        assert_eq!(get_transaction_status(&storage, c.d).await, "unproven");
        assert!(!is_output_spendable(&storage, c.coin_a).await);
        assert!(is_output_spendable(&storage, c.change_d).await);
        assert_eq!(req_status(&storage, &c.a_txid).await, "unmined");
    }

    #[tokio::test]
    async fn test_abort_unproven_with_a_mined_row_from_any_provider_is_refused() {
        let (storage, user_id, auth) = setup_test_storage().await;
        let reference = "test-abort-ref-12c";
        let c = seed_broadcast_chain(&storage, user_id, reference).await;
        storage
            .record_broadcast_status(&c.a_txid, PROVIDER_ARCADE_V2, BROADCAST_STATUS_MINED)
            .await
            .unwrap();

        abort_refused_as_accepted(
            &storage,
            auth.user_id.unwrap(),
            reference,
            "records an acceptance",
            bsv_rs::WalletRefusalClass::InvalidParameter,
        )
        .await;
        assert_eq!(get_transaction_status(&storage, c.a).await, "unproven");
    }

    #[tokio::test]
    async fn test_abort_sending_with_a_proven_descendant_is_refused() {
        let (storage, user_id, auth) = setup_test_storage().await;
        let reference = "test-abort-ref-12d";
        let c = seed_unaccepted_root(&storage, user_id, reference).await;
        sqlx::query("UPDATE transactions SET status = 'completed' WHERE transaction_id = ?")
            .bind(c.d)
            .execute(storage.writer())
            .await
            .unwrap();

        let err = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await
        .unwrap_err();
        match err {
            Error::InvalidTransactionStatus(msg) => {
                assert!(msg.contains("proven descendant"), "{}", msg);
                assert!(msg.contains(&c.d_txid), "{}", msg);
            }
            other => panic!("Expected InvalidTransactionStatus, got: {:?}", other),
        }
        assert_eq!(get_transaction_status(&storage, c.a).await, "sending");
        assert!(!is_output_spendable(&storage, c.coin_a).await);
    }

    #[tokio::test]
    async fn test_a_broadcaster_status_never_counts_as_chain_evidence_however_often_refreshed() {
        let (storage, _user_id, _auth) = setup_test_storage().await;
        let txid = "9".repeat(64);
        // Every non-chain report there is, each refreshed many times.
        for _ in 0..6 {
            for provider in [PROVIDER_ARCADE_V2, PROVIDER_TAAL_ARC] {
                storage
                    .record_broadcast_status(&txid, provider, BROADCAST_STATUS_ACCEPTED)
                    .await
                    .unwrap();
                storage
                    .record_broadcast_status(&txid, provider, BROADCAST_STATUS_SEEN)
                    .await
                    .unwrap();
            }
            storage
                .record_broadcast_status(&txid, BROADCAST_PROVIDER_NETWORK, BROADCAST_STATUS_SEEN)
                .await
                .unwrap();
            // The refresh moved seen_at to now every time: still not the chain.
            assert!(
                chain_evidence_for(&storage, &txid).await.unwrap().is_none(),
                "a broadcaster's seen is that broadcaster's row and nothing more"
            );
        }
        // The chain index's word is.
        storage
            .record_broadcast_status(&txid, BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN)
            .await
            .unwrap();
        assert_eq!(
            chain_evidence_for(&storage, &txid)
                .await
                .unwrap()
                .as_deref(),
            Some("the chain index has seen it")
        );
        // So is a proof.
        let proven = "8".repeat(64);
        sqlx::query(
            "INSERT INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at) \
             VALUES (?, 1, 0, 'h', 'r', X'00', X'00', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
        )
        .bind(&proven)
        .execute(storage.writer())
        .await
        .unwrap();
        assert_eq!(
            chain_evidence_for(&storage, &proven)
                .await
                .unwrap()
                .as_deref(),
            Some("a validated merkle proof")
        );
    }

    // -------------------------------------------------------------------------
    // Test 13: Abort unfail transaction - should succeed
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_unfail_transaction_success() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create an unfail outgoing transaction
        let reference = "test-abort-ref-13";
        let tx_id =
            insert_test_transaction(&storage, user_id, reference, "unfail", true, None).await;

        // Abort the transaction
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await
        .unwrap();

        assert!(result.aborted);
        assert_eq!(get_transaction_status(&storage, tx_id).await, "failed");
    }

    // -------------------------------------------------------------------------
    // Test 14: Abort non-existent txid - should fail
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_nonexistent_txid_fails() {
        let (storage, _user_id, auth) = setup_test_storage().await;

        // Try to abort with a txid that doesn't exist (64 hex chars)
        let fake_txid = "1234567890123456789012345678901234567890123456789012345678901234";
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: fake_txid.to_string(),
            },
        )
        .await;

        // Should fail with NotFound
        assert!(result.is_err());
        let err = result.unwrap_err();
        match err {
            Error::NotFound { entity, .. } => {
                assert_eq!(entity, "transaction");
            }
            _ => panic!("Expected NotFound error, got: {:?}", err),
        }
    }

    // -------------------------------------------------------------------------
    // Test 15: The same by txid - should fail
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_by_txid_under_another_number_fails() {
        let (storage, user_id, _auth) = setup_test_storage().await;

        // Create an unsigned outgoing transaction for user 1 with a txid
        let reference = "test-abort-ref-15";
        let txid = "2".repeat(64);
        let _tx_id =
            insert_test_transaction(&storage, user_id, reference, "unsigned", true, Some(&txid))
                .await;

        // Try to abort the transaction under another number using txid
        let result = abort_action_internal(
            &storage,
            user_id + 1,
            AbortActionArgs {
                reference: txid.clone(),
            },
        )
        .await;

        // Should fail with NotFound (the action is not that number's)
        assert!(result.is_err());
        let err = result.unwrap_err();
        match err {
            Error::NotFound { entity, .. } => {
                assert_eq!(entity, "transaction");
            }
            _ => panic!("Expected NotFound error, got: {:?}", err),
        }
    }

    // -------------------------------------------------------------------------
    // Test 16: Abort unproven transaction by txid - always refused
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_unproven_transaction_by_txid_is_always_refused() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create an unproven outgoing transaction with a txid
        let reference = "test-abort-ref-16";
        let txid = "3".repeat(64);
        let tx_id =
            insert_test_transaction(&storage, user_id, reference, "unproven", true, Some(&txid))
                .await;
        storage
            .record_broadcast_status(&txid, BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_MINED)
            .await
            .unwrap();

        // Refused with a stored chain word.
        abort_refused_as_accepted(
            &storage,
            auth.user_id.unwrap(),
            &txid,
            "records an acceptance",
            bsv_rs::WalletRefusalClass::InvalidParameter,
        )
        .await;
        assert_eq!(get_transaction_status(&storage, tx_id).await, "unproven");

        // Also refused without a chain word (found by txid).
        let other_ref = "test-abort-ref-16b";
        let other_txid = "4".repeat(64);
        let other_id = insert_test_transaction(
            &storage,
            user_id,
            other_ref,
            "unproven",
            true,
            Some(&other_txid),
        )
        .await;
        abort_refused_as_accepted(
            &storage,
            auth.user_id.unwrap(),
            &other_txid,
            "acceptance",
            bsv_rs::WalletRefusalClass::InvalidParameter,
        )
        .await;
        assert_eq!(get_transaction_status(&storage, other_id).await, "unproven");
    }

    // -------------------------------------------------------------------------
    // Test 17: Verify funds available after abort (can create new action)
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn test_abort_funds_available_after_abort() {
        let (storage, user_id, auth) = setup_test_storage().await;

        // Create a completed transaction with a spendable output
        let prev_tx_id = insert_test_transaction(
            &storage,
            user_id,
            "prev-tx-ref-17",
            "completed",
            false, // incoming - this is how we get funds
            Some(&"4".repeat(64)),
        )
        .await;

        // Create a spendable output from that transaction
        let output_id = insert_test_output(&storage, user_id, prev_tx_id, 0, true, None).await;

        // Verify output is initially spendable
        assert!(is_output_spendable(&storage, output_id).await);

        // Create an unsigned outgoing transaction that "spends" the output
        let reference = "test-abort-ref-17";
        let tx_id =
            insert_test_transaction(&storage, user_id, reference, "unsigned", true, None).await;

        // Mark the output as being spent by the unsigned transaction
        let now = Utc::now();
        sqlx::query(
            "UPDATE outputs SET spendable = 0, spent_by = ?, updated_at = ? WHERE output_id = ?",
        )
        .bind(tx_id)
        .bind(now)
        .bind(output_id)
        .execute(storage.writer())
        .await
        .unwrap();

        // Verify output is no longer spendable
        assert!(!is_output_spendable(&storage, output_id).await);

        // Abort the transaction
        let result = abort_action_internal(
            &storage,
            auth.user_id.unwrap(),
            AbortActionArgs {
                reference: reference.to_string(),
            },
        )
        .await
        .unwrap();

        assert!(result.aborted);

        // Verify the output is now spendable again (funds available)
        assert!(is_output_spendable(&storage, output_id).await);
        assert!(is_output_spent_by_null(&storage, output_id).await);

        // Count total spendable satoshis for user
        let row = sqlx::query(
            "SELECT COALESCE(SUM(satoshis), 0) as total FROM outputs WHERE user_id = ? AND spendable = 1"
        )
        .bind(user_id)
        .fetch_one(storage.pool())
        .await
        .unwrap();
        let total_spendable: i64 = row.get("total");

        // Should have 1000 satoshis available (from our test output)
        assert_eq!(total_spendable, 1000);
    }

    // -------------------------------------------------------------------------
    // Test: is_potential_txid helper
    // -------------------------------------------------------------------------

    #[test]
    fn test_is_potential_txid() {
        // Valid txid
        assert!(is_potential_txid(&"a".repeat(64)));
        assert!(is_potential_txid(&"0".repeat(64)));
        assert!(is_potential_txid(&"f".repeat(64)));
        assert!(is_potential_txid(
            "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"
        ));

        // Invalid - wrong length
        assert!(!is_potential_txid(&"a".repeat(63)));
        assert!(!is_potential_txid(&"a".repeat(65)));
        assert!(!is_potential_txid(""));

        // Invalid - non-hex characters
        assert!(!is_potential_txid(&"g".repeat(64)));
        assert!(!is_potential_txid(&"z".repeat(64)));
        assert!(!is_potential_txid(
            "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdeg"
        ));
    }
}
