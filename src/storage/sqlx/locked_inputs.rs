//! Locked inputs of failed transactions, re-checked with backoff (migration
//! `003_locked_input_checks`).
//!
//! THE RELEASE RULE keeps every input of a transaction retired on a word
//! locked at retire time: no explorer's unspent set releases one there
//! (bsv-wallet-toolbox-rs #42 point 5), and an input a proven competitor
//! spent is scheduled `spent-proven`, terminal. That is the safe direction,
//! but it must not be the final word: on 2026-09-02 (beta,
//! w0) 224,575 sats sat on the output a phantom root had spent, kept locked
//! by one inconclusive lookup, and nothing ever retried.
//!
//! The other inputs of one a competitor's checked proof ended are free in
//! the write that ends it (`ended_line::give_back_on`) and do not come here,
//! but those that one waits for; nor do those of an action never signed that
//! ends with what it is built on.
//!
//! `locked_input_checks` remembers every such input (the retire paths
//! schedule it; [`StorageSqlx::adopt_locked_inputs`] picks up any locked
//! input of a failed transaction that predates the table).
//! [`StorageSqlx::recheck_locked_inputs`] re-examines the due rows with
//! the backoff of `crate::services::cadence` (the one place the cadence of
//! this check is named) until the chain answers:
//! in an unspent set, and the coin goes back to coin selection, where no
//! transaction this store holds that is not failed spends it
//! (`stored_spenders`, the unfail task's rule; while one does the row waits
//! on the backoff); spent on
//! chain by proof (the spending transaction's bytes name the outpoint and
//! its merkle path meets the header service's header), and it is left
//! locked, terminal; a source this wallet retired as a phantom, and the row
//! is dropped (the coin never existed). Two explorers agreeing the coin is
//! not unspent is a hint (`spent-hint`): never terminal, asked again.
//! Every verdict is logged.

use super::storage_sqlx::WriteOne;
use chrono::{DateTime, Utc};

use crate::error::Result;
use crate::services::WalletServices;
use crate::storage::sqlx::amounts::and_held;
use crate::storage::sqlx::stored_rows::{self, counted, get, one_more};

use super::kept_script::KeptScripts;
use super::poisoned_chain::{coin_verdict, UtxoVerdict};
use super::storage_sqlx::StorageSqlx;
use super::stored_spenders::{ClosedOutput, Opening};

/// Migration `003_locked_input_checks` (additive, idempotent).
pub const MIGRATION_003_LOCKED_INPUT_CHECKS_SQL: &str =
    include_str!("migrations/003_locked_input_checks.sql");

/// Name of migration 003, as `StorageSqlx::migrate` reports it.
pub const MIGRATION_003_LOCKED_INPUT_CHECKS_NAME: &str = "003_locked_input_checks";

/// `locked_input_checks.last_verdict` of a proven spend: the one terminal
/// value. Written only when the spending transaction's bytes name the
/// outpoint and its merkle path met the header service's header. The
/// `spent` of 0.5.0 and earlier was two explorers' agreement, a hint: rows
/// holding it are not terminal and are asked about again.
pub const LOCKED_VERDICT_SPENT_PROVEN: &str = "spent-proven";

/// `last_verdict` of the unproven tier: two explorers agree the outpoint is
/// not in the unspent set, or a spender is named with no proof held.
pub const LOCKED_VERDICT_SPENT_HINT: &str = "spent-hint";

/// `last_verdict` of "could not look".
pub const LOCKED_VERDICT_UNKNOWN: &str = "unknown";

/// `last_verdict` of a coin held because its user has a payment whose bytes
/// cannot be read (`unread_bytes`): no provider is asked of it, the hold ends
/// with that payment's reading or its end.
pub(crate) const LOCKED_VERDICT_BESIDE_UNREADABLE: &str = "beside-unreadable";

/// The `last_verdict` a kept-locked input is scheduled with.
pub(crate) fn locked_verdict_label(verdict: UtxoVerdict) -> &'static str {
    match verdict {
        UtxoVerdict::Spent => LOCKED_VERDICT_SPENT_PROVEN,
        UtxoVerdict::SpentHint => LOCKED_VERDICT_SPENT_HINT,
        UtxoVerdict::UnspentHint | UtxoVerdict::Unknown => LOCKED_VERDICT_UNKNOWN,
    }
}

// The cadence of the re-check (how often per outpoint, how fast within a
// pass, when it ends) is named in one place, `crate::services::cadence`,
// in Rule 28's words. The two names below are the ones this module has
// exported since 0.3.59; their numbers are defined there.
use crate::services::cadence::STRANGER_SPEND_LOOKUP_PACE;
pub use crate::services::cadence::{
    stranger_spend_recheck_minutes as locked_input_backoff_minutes,
    STRANGER_SPEND_RECHECK_CAP_MINUTES as LOCKED_INPUT_BACKOFF_CAP_MINUTES,
};

/// What one re-check decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockedInputVerdict {
    /// In an explorer's unspent set (a hint): restored to coin selection (or, on a dry run,
    /// would be).
    Restored,
    /// Spent on chain, proven (the spender's bytes name the outpoint and
    /// its merkle path meets the header service): left locked, never
    /// re-checked.
    Spent,
    /// Two explorers agree it is not in the unspent set, or a spender is
    /// named without a proof: a hint, re-checked later with backoff.
    SpentHint,
    /// The chain could not say, or a provider answered unspent while a
    /// transaction this store holds spends the coin: re-checked later with
    /// backoff.
    Unknown,
    /// The coin's source transaction is a phantom this wallet retired: the
    /// coin never existed, the row is dropped.
    Phantom,
    /// The output is no longer locked by a failed transaction (already
    /// released, or its spender is live): the row is dropped.
    Released,
}

/// One re-checked input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockedInputCheck {
    /// `outputs.output_id`.
    pub output_id: i64,
    /// The coin's source transaction.
    pub source_txid: String,
    /// Output index.
    pub vout: u32,
    /// Its value.
    pub satoshis: i64,
    /// The failed transaction that locked it.
    pub locked_by: String,
    /// The decision.
    pub verdict: LockedInputVerdict,
    /// Re-checks so far (including this one).
    pub attempts: u32,
    /// Minutes until the next re-check (`SpentHint` and `Unknown`).
    pub next_check_minutes: Option<i64>,
}

/// The result of one re-check pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LockedInputReport {
    /// Locked inputs of failed transactions adopted into the table.
    pub adopted: u32,
    /// Rows due at the start of the pass (before the limit).
    pub due: usize,
    /// Every input examined, in order.
    pub checks: Vec<LockedInputCheck>,
    /// Inputs restored (or, on a dry run, restorable).
    pub restored: u32,
    /// Their value.
    pub restored_sats: i64,
    /// Inputs found spent by proof (terminal).
    pub spent: u32,
    /// Inputs hinted spent, unproven (backoff).
    pub spent_hints: u32,
    /// Inputs still undecided (backoff).
    pub unknown: u32,
    /// Rows dropped (released or phantom).
    pub dropped: u32,
    /// Whether changes were applied.
    pub executed: bool,
}

/// One due row joined with its output and transactions.
struct DueRow {
    output_id: i64,
    attempts: u32,
    vout: u32,
    satoshis: i64,
    locking_script: Option<Vec<u8>>,
    spendable: bool,
    spent_by: Option<i64>,
    source_txid: Option<String>,
    source_status: String,
    locked_by: Option<String>,
    spender_status: Option<String>,
}

impl StorageSqlx {
    /// Make sure the `locked_input_checks` table exists (migration 003;
    /// idempotent). Called on `make_available` and by every entry point.
    pub(crate) async fn ensure_locked_inputs_schema(&self) -> Result<()> {
        super::broadcast_seen::apply_migration_sql(
            self.writer(),
            MIGRATION_003_LOCKED_INPUT_CHECKS_NAME,
            MIGRATION_003_LOCKED_INPUT_CHECKS_SQL,
        )
        .await
    }

    /// Remember that `output_id` stayed locked with `verdict` (one of the
    /// `LOCKED_VERDICT_*` values) so the reconcile passes re-check it: a new row starts
    /// at one attempt and one minute; an existing row backs off. Logged,
    /// never failing (bookkeeping must not fail a retire).
    ///
    /// A `spent-proven` verdict is written on a checked proof and is kept:
    /// a later caller that brings any other verdict (`unknown`, a hint)
    /// writes nothing over it, neither the verdict nor its schedule, so the
    /// re-check never asks for the coin again on a write that merely does
    /// not know.
    pub(crate) async fn schedule_locked_input_check(&self, output_id: i64, verdict: &str) {
        if let Err(e) = self
            .schedule_locked_input_check_inner(output_id, verdict)
            .await
        {
            tracing::warn!(output_id, error = %e, "locked input: could not schedule the re-check");
        }
    }

    async fn schedule_locked_input_check_inner(&self, output_id: i64, verdict: &str) -> Result<()> {
        self.ensure_locked_inputs_schema().await?;
        let existing: Option<(i64,)> = sqlx::query_as(
            "SELECT CAST(attempts AS INTEGER) FROM locked_input_checks WHERE output_id = ?",
        )
        .bind(output_id)
        .fetch_optional(self.pool())
        .await?;
        let attempts = existing.map_or(1, |(stored,)| one_more(stored).unsigned_abs());
        let minutes = locked_input_backoff_minutes(attempts);
        sqlx::query(
            "INSERT INTO locked_input_checks (output_id, attempts, last_verdict, last_checked_at, next_check_at) \
             VALUES (?, ?, ?, CURRENT_TIMESTAMP, datetime('now', ?)) \
             ON CONFLICT(output_id) DO UPDATE SET \
             attempts = MAX(locked_input_checks.attempts, excluded.attempts), last_verdict = excluded.last_verdict, \
             last_checked_at = CURRENT_TIMESTAMP, next_check_at = excluded.next_check_at \
             WHERE locked_input_checks.last_verdict IS NOT ?5 OR excluded.last_verdict = ?5",
        )
        .bind(output_id)
        .bind(i64::from(attempts))
        .bind(verdict)
        .bind(format!("+{} minutes", minutes))
        .bind(LOCKED_VERDICT_SPENT_PROVEN)
        .write_on(self)
        .await?;
        if verdict != LOCKED_VERDICT_SPENT_PROVEN
            && existing.is_some()
            && self.locked_input_spent_proven(output_id).await?
        {
            tracing::info!(
                output_id,
                verdict,
                "locked input: a spent-proven verdict stands, kept over a weaker one"
            );
            return Ok(());
        }
        tracing::info!(
            output_id,
            verdict,
            attempts,
            next_check_minutes = minutes,
            "locked input: re-check scheduled"
        );
        Ok(())
    }

    /// Does `output_id` carry a `spent-proven` verdict?
    pub(crate) async fn locked_input_spent_proven(&self, output_id: i64) -> Result<bool> {
        let proven: Option<(i64,)> = sqlx::query_as(
            "SELECT 1 FROM locked_input_checks WHERE output_id = ? AND last_verdict = ?",
        )
        .bind(output_id)
        .bind(LOCKED_VERDICT_SPENT_PROVEN)
        .fetch_optional(self.pool())
        .await?;
        Ok(proven.is_some())
    }

    /// Give every locked input of a failed transaction (`spendable = 0`,
    /// `spent_by` a `failed` transaction, source not itself a retired
    /// phantom) that has no row a row due now.
    /// Covers inputs kept before this table existed and any path that
    /// failed a transaction without scheduling.
    pub async fn adopt_locked_inputs(&self) -> Result<u32> {
        self.ensure_locked_inputs_schema().await?;
        let result = sqlx::query(
            "INSERT OR IGNORE INTO locked_input_checks (output_id, attempts, next_check_at) \
             SELECT o.output_id, 0, CURRENT_TIMESTAMP FROM outputs o \
             JOIN transactions t ON t.transaction_id = o.spent_by \
             JOIN transactions src ON src.transaction_id = o.transaction_id \
             WHERE o.spendable = 0 AND t.status = 'failed' AND src.status <> 'failed'",
        )
        .write_on(self)
        .await?;
        Ok(counted(result.rows_affected()))
    }

    /// The rows due for a re-check (not terminal, `next_check_at` passed),
    /// oldest due first: each one's output, and its row or why it cannot be
    /// read.
    async fn locked_inputs_due(&self, limit: usize) -> Result<Vec<(i64, Result<DueRow>)>> {
        let rows = sqlx::query(
            "SELECT c.output_id, c.attempts, o.vout, o.satoshis, o.locking_script, o.spendable, o.spent_by, \
                    src.txid AS source_txid, src.status AS source_status, \
                    spender.txid AS locked_by, spender.status AS spender_status \
             FROM locked_input_checks c \
             JOIN outputs o ON o.output_id = c.output_id \
             JOIN transactions src ON src.transaction_id = o.transaction_id \
             LEFT JOIN transactions spender ON spender.transaction_id = o.spent_by \
             WHERE (c.last_verdict IS NULL OR c.last_verdict NOT IN (?, ?)) \
               AND datetime(c.next_check_at) <= datetime('now') \
             ORDER BY datetime(c.next_check_at) ASC, c.output_id ASC LIMIT ?",
        )
        .bind(LOCKED_VERDICT_SPENT_PROVEN)
        .bind(LOCKED_VERDICT_BESIDE_UNREADABLE)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(self.pool())
        .await?;
        let due = |row| {
            Ok(DueRow {
                output_id: get(row, "output_id")?,
                attempts: stored_rows::attempts_of(row)?.unsigned_abs(),
                vout: stored_rows::vout(row)?,
                satoshis: get(row, "satoshis")?,
                locking_script: get(row, "locking_script")?,
                spendable: get(row, "spendable")?,
                spent_by: get(row, "spent_by")?,
                source_txid: get(row, "source_txid")?,
                source_status: get(row, "source_status")?,
                locked_by: get(row, "locked_by")?,
                spender_status: get(row, "spender_status")?,
            })
        };
        rows.iter()
            .map(|row| Ok((get(row, "output_id")?, due(row))))
            .collect()
    }

    /// Number of rows still waiting for a decision (not terminal).
    pub async fn locked_inputs_pending(&self) -> Result<u32> {
        self.ensure_locked_inputs_schema().await?;
        let (count,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM locked_input_checks \
             WHERE last_verdict IS NULL OR last_verdict <> ?",
        )
        .bind(LOCKED_VERDICT_SPENT_PROVEN)
        .fetch_one(self.pool())
        .await?;
        Ok(counted(count))
    }

    /// Re-check up to `limit` due locked inputs (see the module docs). With
    /// `execute == false` nothing is written except the adoption
    /// bookkeeping; verdicts are reported as they would be applied.
    pub async fn recheck_locked_inputs(
        &self,
        services: &dyn WalletServices,
        limit: usize,
        execute: bool,
    ) -> Result<LockedInputReport> {
        let mut report = LockedInputReport {
            adopted: self.adopt_locked_inputs().await?,
            ..Default::default()
        };
        let due = self.locked_inputs_due(limit.max(1)).await?;
        report.due = due.len();

        let mut scripts = KeptScripts::default();
        for (index, (output_id, row)) in due.iter().enumerate() {
            let row = match row {
                Ok(row) => row,
                // Asked of nobody and opened by nothing; put off as a coin
                // nobody could answer for, so it keeps no other from its turn.
                Err(e) => {
                    report.unknown = report.unknown.saturating_add(1);
                    if execute {
                        self.schedule_locked_input_check(*output_id, LOCKED_VERDICT_UNKNOWN)
                            .await;
                    }
                    tracing::warn!(output_id, error = %e, "locked input: left locked");
                    continue;
                }
            };
            let source_txid = row.source_txid.clone().unwrap_or_default();
            let locked_by = row.locked_by.clone().unwrap_or_default();
            let mut check = LockedInputCheck {
                output_id: row.output_id,
                source_txid: source_txid.clone(),
                vout: row.vout,
                satoshis: row.satoshis,
                locked_by: locked_by.clone(),
                verdict: LockedInputVerdict::Unknown,
                attempts: row.attempts.saturating_add(1),
                next_check_minutes: None,
            };

            let live_lock = row.spender_status.as_deref().is_some_and(|s| s != "failed");
            if row.spendable || row.spent_by.is_none() || live_lock {
                check.verdict = LockedInputVerdict::Released;
                report.dropped = report.dropped.saturating_add(1);
                if execute {
                    self.drop_locked_input_check(row.output_id).await?;
                }
                tracing::info!(
                    output_id = row.output_id,
                    outpoint = %format!("{}:{}", source_txid, row.vout),
                    "locked input: no longer locked by a failed transaction, re-check dropped"
                );
                report.checks.push(check);
                continue;
            }
            if row.source_status == "failed" {
                check.verdict = LockedInputVerdict::Phantom;
                report.dropped = report.dropped.saturating_add(1);
                if execute {
                    self.drop_locked_input_check(row.output_id).await?;
                }
                tracing::warn!(
                    output_id = row.output_id,
                    outpoint = %format!("{}:{}", source_txid, row.vout),
                    satoshis = row.satoshis,
                    "locked input: its source is a retired phantom, the coin never existed; re-check dropped"
                );
                report.checks.push(check);
                continue;
            }

            if index > 0 {
                tokio::time::sleep(STRANGER_SPEND_LOOKUP_PACE).await;
            }
            let script = self
                .script_to_ask_with(&mut scripts, row.output_id, row.locking_script.clone())
                .await?;
            let verdict =
                coin_verdict(Some(services), &source_txid, check.vout, script.as_deref()).await;
            // A provider's unspent word returns the coin only where the store
            // holds no spender of it.
            let output = ClosedOutput {
                output_id: row.output_id,
                txid: &source_txid,
                vout: check.vout,
                spent_by: row.spent_by,
            };
            let returns = verdict.is_unspent_hint()
                && if execute {
                    self.open_if_unspent_here(&output, None).await? == Opening::Opened
                } else {
                    self.stored_spenders_of(&output).await?.none_held()
                };
            match verdict {
                UtxoVerdict::UnspentHint if returns => {
                    check.verdict = LockedInputVerdict::Restored;
                    report.restored = report.restored.saturating_add(1);
                    report.restored_sats = and_held(report.restored_sats, row.satoshis);
                    if execute {
                        self.drop_locked_input_check(row.output_id).await?;
                    }
                    tracing::warn!(
                        output_id = row.output_id,
                        outpoint = %format!("{}:{}", source_txid, row.vout),
                        satoshis = row.satoshis,
                        locked_by = %locked_by,
                        attempts = check.attempts,
                        executed = execute,
                        "locked input: in an explorer's unspent set (a hint), restored to coin selection"
                    );
                }
                UtxoVerdict::Spent => {
                    check.verdict = LockedInputVerdict::Spent;
                    report.spent = report.spent.saturating_add(1);
                    if execute {
                        sqlx::query(
                            "UPDATE locked_input_checks SET attempts = MAX(attempts, ?), \
                             last_verdict = ?, last_checked_at = CURRENT_TIMESTAMP \
                             WHERE output_id = ?",
                        )
                        .bind(i64::from(check.attempts))
                        .bind(LOCKED_VERDICT_SPENT_PROVEN)
                        .bind(row.output_id)
                        .write_on(self)
                        .await?;
                    }
                    tracing::warn!(
                        output_id = row.output_id,
                        outpoint = %format!("{}:{}", source_txid, row.vout),
                        satoshis = row.satoshis,
                        locked_by = %locked_by,
                        "locked input: SPENT on chain, proven (the spender's bytes name it and its merkle path meets our headers), left locked (terminal)"
                    );
                }
                undecided @ (UtxoVerdict::SpentHint
                | UtxoVerdict::Unknown
                | UtxoVerdict::UnspentHint) => {
                    // A hint is never written as a spend: the input stays
                    // locked and is asked about again on the cadence.
                    let minutes = locked_input_backoff_minutes(check.attempts);
                    let label = if undecided == UtxoVerdict::SpentHint {
                        check.verdict = LockedInputVerdict::SpentHint;
                        report.spent_hints = report.spent_hints.saturating_add(1);
                        LOCKED_VERDICT_SPENT_HINT
                    } else {
                        check.verdict = LockedInputVerdict::Unknown;
                        report.unknown = report.unknown.saturating_add(1);
                        LOCKED_VERDICT_UNKNOWN
                    };
                    check.next_check_minutes = Some(minutes);
                    if execute {
                        // Another caller of the re-check may have written
                        // the row while this one asked: its proven spend and
                        // its higher count stand.
                        sqlx::query(
                            "UPDATE locked_input_checks SET attempts = ?1, last_verdict = ?2, \
                             last_checked_at = CURRENT_TIMESTAMP, next_check_at = datetime('now', ?3) \
                             WHERE output_id = ?4 AND attempts <= ?1 AND last_verdict IS NOT ?5",
                        )
                        .bind(i64::from(check.attempts))
                        .bind(label)
                        .bind(format!("+{} minutes", minutes))
                        .bind(row.output_id)
                        .bind(LOCKED_VERDICT_SPENT_PROVEN)
                        .write_on(self)
                        .await?;
                    }
                    tracing::info!(
                        output_id = row.output_id,
                        outpoint = %format!("{}:{}", source_txid, row.vout),
                        satoshis = row.satoshis,
                        attempts = check.attempts,
                        verdict = label,
                        next_check_minutes = minutes,
                        "locked input: no proof of a spend and not in an unspent set, re-check scheduled with backoff"
                    );
                }
            }
            report.checks.push(check);
        }
        report.executed = execute;
        Ok(report)
    }

    /// Drops the row of an output decided, unless a proven spend was written
    /// on it meanwhile.
    async fn drop_locked_input_check(&self, output_id: i64) -> Result<()> {
        sqlx::query(
            "DELETE FROM locked_input_checks WHERE output_id = ? AND last_verdict IS NOT ?",
        )
        .bind(output_id)
        .bind(LOCKED_VERDICT_SPENT_PROVEN)
        .write_on(self)
        .await?;
        Ok(())
    }

    /// `next_check_at` of one row (tests and diagnostics).
    pub async fn locked_input_next_check(&self, output_id: i64) -> Result<Option<DateTime<Utc>>> {
        self.ensure_locked_inputs_schema().await?;
        let row: Option<(String,)> = sqlx::query_as(
            "SELECT CAST(next_check_at AS TEXT) FROM locked_input_checks WHERE output_id = ?",
        )
        .bind(output_id)
        .fetch_optional(self.pool())
        .await?;
        Ok(row.map(|(text,)| super::broadcast_seen::parse_db_timestamp(&text)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_from_one_minute_and_caps() {
        assert_eq!(locked_input_backoff_minutes(0), 1);
        assert_eq!(locked_input_backoff_minutes(1), 1);
        assert_eq!(locked_input_backoff_minutes(2), 2);
        assert_eq!(locked_input_backoff_minutes(3), 4);
        assert_eq!(locked_input_backoff_minutes(6), 32);
        assert_eq!(locked_input_backoff_minutes(7), 64);
        assert_eq!(locked_input_backoff_minutes(40), 64);
    }
}
