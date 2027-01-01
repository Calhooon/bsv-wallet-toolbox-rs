use std::fmt::Write as _;

use super::super::contested_change::ask_for_proof_on;
use super::super::end_record::{EndCause, Why};
use super::super::ended_line::{end_on, Ended, With};
use super::super::held::HeldWord;
use super::super::spends::{built_on, Line};
use super::super::word_scope::BesideUnchecked;
use super::stale_proofs::may_be_taken;
use super::WriteOne;
use super::{
    commit, AuthId, PurgeParams, PurgeResults, Result, ReviewStatusResult, StorageSqlx,
    WalletStorageReader,
};
use crate::error::Error;
use crate::services::WalletServices;
use crate::storage::sqlx::stored_rows::{counted, get, readable, Unreadable};

#[path = "ended_roots.rs"]
mod ended_roots;
pub(super) use ended_roots::Owed;
#[path = "review_proofs.rs"]
mod review_proofs;

/// Check 1's rows, read on its write: every candidate
/// ([`invalid_word_candidates_on`]), kept where the word ends it
/// (`word_scope::rows_a_word_ends_on`: an outgoing row; a received row only
/// on checked evidence against its transaction: beside a proof whose root no
/// tracker answered for it stands, and the next pass asks again).
async fn invalid_word_rows_on(
    conn: &mut sqlx::SqliteConnection,
    ask: &super::super::competitor_proof::WordAsk,
    now: chrono::DateTime<chrono::Utc>,
    left: &mut Unreadable,
) -> Result<Vec<i64>> {
    let candidates = invalid_word_candidates_on(conn, left).await?;
    let unchecked = BesideUnchecked::Stands;
    super::super::word_scope::rows_a_word_ends_on(conn, &candidates, ask, unchecked, now).await
}

/// Check 1's candidates: every row a broadcaster may have taken
/// (`stale_proofs::may_be_taken`) of a txid whose request reads `invalid`
/// and that has no proof row (`transaction_id`, `txid`, `is_outgoing`). The
/// word is a verdict about a broadcast, so a row never broadcast keeps its
/// own word and its inputs, and `abortAction` gives them back; `failed`, its
/// inputs would wait for a word of the chain about a transaction it was
/// never given. A proof row is judged by the pass over held proofs
/// (`review_proofs`), never overruled by the word. One whose txid cannot be
/// read goes to `left`.
async fn invalid_word_candidates_on(
    conn: &mut sqlx::SqliteConnection,
    left: &mut Unreadable,
) -> Result<Vec<(i64, String, bool)>> {
    let candidates = sqlx::query(concat!(
        "SELECT transaction_id, txid, is_outgoing = 1 AS outgoing FROM transactions WHERE ",
        may_be_taken!(),
        " AND txid IN ( \
                SELECT ptr.txid FROM proven_tx_reqs ptr \
                WHERE ptr.status = 'invalid' \
                  AND NOT EXISTS (SELECT 1 FROM proven_txs p WHERE p.txid = ptr.txid)) \
             ORDER BY transaction_id",
    ))
    .fetch_all(&mut *conn)
    .await?;
    left.each(&candidates, |row| {
        Ok((
            get(row, "transaction_id")?,
            get(row, "txid")?,
            get(row, "outgoing")?,
        ))
    })
}

/// What is built on `ids`. One of them whose line holds a row that cannot be
/// read goes to `left` and out of `ids`: what a broadcaster may hold of it is
/// not known, so nothing of it ends.
async fn readable_line_on(
    conn: &mut sqlx::SqliteConnection,
    ids: &mut Vec<i64>,
    left: &mut Unreadable,
) -> Result<Line> {
    let whole = built_on(conn, ids).await;
    if !matches!(whole, Err(Error::StorageError(_))) {
        return whole;
    }
    let mut read = Vec::with_capacity(ids.len());
    for id in ids.drain(..) {
        let line = left.or_left(built_on(conn, &[id]).await)?;
        read.extend(line.map(|_| id));
    }
    *ids = read;
    built_on(conn, ids).await
}

/// Check 1's write: [`invalid_word_rows_on`]'s rows ended with what is built
/// on them that no broadcaster may hold (`ended_line`), on its write. Left are
/// those a transaction built on them shows in the chain, and those a
/// broadcaster may hold (`held.rs`): a request's word is no evidence against
/// one, so its request goes back to work, asking for the proof, or, where no
/// take of it is on record, to be offered again. Left too are those in `left`
/// ([`readable_line_on`]). Returns their ids and what ended with them.
async fn fail_invalid_word_rows_on(
    storage: &StorageSqlx,
    conn: &mut sqlx::SqliteConnection,
    ask: &super::super::competitor_proof::WordAsk,
    now: chrono::DateTime<chrono::Utc>,
    left: &mut Unreadable,
) -> Result<(Vec<i64>, Ended)> {
    let mut failed_ids = invalid_word_rows_on(conn, ask, now, left).await?;
    if failed_ids.is_empty() {
        return Ok((failed_ids, Ended::default()));
    }
    let mut line = readable_line_on(conn, &mut failed_ids, left).await?;
    let shown = line.shown();
    let held = storage.held_on(conn, &line, &failed_ids).await?;
    let mut stand = Vec::new();
    for id in &failed_ids {
        let member = &line.members[id];
        let txid = member.txid.as_deref().unwrap_or_default();
        let in_chain = line.shown_by_another(*id, &shown);
        let held = held.get(id);
        if !in_chain && held.is_none() {
            continue;
        }
        stand.push(*id);
        let taken =
            held.is_some_and(|h| h.through.is_none() && matches!(h.word, HeldWord::Accepted(_)));
        if in_chain || taken || member.status != "sending" {
            ask_for_proof_on(conn, txid, now).await?;
        } else {
            offer_again_on(conn, txid, now).await?;
        }
        if let Some(held) = held {
            tracing::warn!(
                txid = %txid,
                why = %held.why(),
                marker = "held_payment_not_ended",
                "review_status: a request reads invalid and a broadcaster may hold its transaction: not ended"
            );
        }
    }
    failed_ids.retain(|id| !stand.contains(id));
    let with = With::WhatNobodyHolds;
    let why = Why::of(EndCause::RequestInvalid);
    let ended = end_on(storage, conn, &mut line, &failed_ids, with, why, now).await?;
    Ok((failed_ids, ended))
}

/// The request of `txid`, which reads `invalid`, waits to be sent again.
async fn offer_again_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'unsent', attempts = 0, updated_at = ? \
         WHERE txid = ? AND status = 'invalid'",
    )
    .bind(now)
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// `update` (binding `now`) on the rows of `ids`, 400 a statement.
async fn update_by_ids_on(
    conn: &mut sqlx::SqliteConnection,
    update: &str,
    ids: &[i64],
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    for ids in ids.chunks(400) {
        let placeholders = vec!["?"; ids.len()].join(",");
        let sql = format!("{update} WHERE transaction_id IN ({placeholders})");
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(now);
        for id in ids {
            query = query.bind(id);
        }
        query.execute(&mut *conn).await?;
    }
    Ok(())
}

impl StorageSqlx {
    pub(super) async fn review_status_for_user(
        &self,
        auth: &AuthId,
        aged_limit: chrono::DateTime<chrono::Utc>,
    ) -> Result<ReviewStatusResult> {
        let (store, user_id) = self.caller(auth).await?;
        let mut log = String::new();

        // 1. Find aged proven_tx_reqs that may need attention
        let aged_reqs: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)
            FROM proven_tx_reqs
            WHERE updated_at < ?
              AND status IN ('unmined', 'sending', 'unknown', 'unconfirmed', 'callback')
            "#,
        )
        .bind(aged_limit)
        .fetch_one(self.pool())
        .await?;

        if aged_reqs > 0 {
            log.push_str(&format!(
                "Found {aged_reqs} aged proven_tx_reqs needing attention.\n"
            ));
        }

        // 2. Find transactions where status doesn't match proven_tx_req status.
        // A received `sending` row heals only on a recorded take or a stored
        // proof whose root was checked (`held_receipts::taken_condition`,
        // DECISIONS 29.1): a request's word alone is not evidence that a
        // broadcaster took it. The wallet's own outgoing row heals on its
        // request's word, as before the ruling, which is about receipts.
        let mismatch_sql = format!(
            r#"
            SELECT t.transaction_id, t.txid, t.status AS tx_status, p.status AS req_status, p.proven_tx_id
            FROM transactions t
            JOIN proven_tx_reqs p ON t.txid = p.txid
            WHERE t.user_id = ?
              AND (
                (t.status = 'unproven' AND p.status = 'completed')
                OR (t.status = 'sending' AND p.status IN ('completed', 'unmined') AND (t.is_outgoing = 1 OR {taken}))
                OR (t.status = 'completed' AND p.status NOT IN ('completed', 'nosend'))
              )
            "#,
            taken = super::super::held_receipts::taken_condition("t.txid"),
        );
        let mismatches = sqlx::query(sqlx::AssertSqlSafe(mismatch_sql))
            .bind(user_id)
            .fetch_all(self.pool())
            .await?;
        type Mismatch = (i64, String, String, String, Option<i64>);
        let mismatches = readable(&mismatches, |row| -> Result<Mismatch> {
            Ok((
                get(row, "transaction_id")?,
                get(row, "txid")?,
                get(row, "tx_status")?,
                get(row, "req_status")?,
                get(row, "proven_tx_id")?,
            ))
        })?;

        // 3. Fix mismatches, each in one write transaction: the checked
        // proof is read inside it, on the write that completes
        // (`CheckedProof::read_on`), and the row is moved only from the
        // status it was read in.
        let mut fixed = 0usize;
        for (tx_id, txid, tx_status, req_status, proven_tx_id) in &mismatches {
            if let Some(line) = store
                .fix_mismatch(*tx_id, txid, tx_status, req_status, *proven_tx_id)
                .await?
            {
                fixed = fixed.saturating_add(1);
                log.push_str(&line);
            }
        }

        if fixed > 0 {
            let _ = writeln!(log, "Fixed {fixed} status mismatches.");
        }

        if log.is_empty() {
            log.push_str("No issues found.\n");
        }

        Ok(ReviewStatusResult { log })
    }

    /// One mismatch of the per-user review, in one write transaction: the
    /// checked proof read inside it, on the write that completes
    /// (`CheckedProof::read_on`), and the row moved only from the status it
    /// was read in. The log's line, or `None` where the row did not move.
    async fn fix_mismatch(
        &self,
        tx_id: i64,
        txid: &str,
        tx_status: &str,
        req_status: &str,
        proven_tx_id: Option<i64>,
    ) -> Result<Option<String>> {
        let sending = tx_status == "sending" && matches!(req_status, "completed" | "unmined");
        if !(sending || tx_status == "unproven" && req_status == "completed") {
            return Ok(None);
        }
        let mut wtx = self.write_tx().await?;
        // A request's `completed` word proves a txid alone. The row is
        // completed only beside a proof this store checked for the
        // transaction's own bytes (`CheckedProof::read_on`, the rule of
        // `proof_leaf`, BRC-237); otherwise it stays as it is.
        let checked = match proven_tx_id {
            Some(id) => super::super::proof_completion::CheckedProof::read_on(&mut wtx, txid, id)
                .await?
                .is_some(),
            None => false,
        };
        let (new_status, link) = if !sending {
            if !checked {
                return Ok(None);
            }
            ("completed", proven_tx_id)
        } else if req_status == "completed" && checked {
            ("completed", proven_tx_id)
        } else {
            (
                "unproven",
                proven_tx_id.filter(|_| checked || req_status != "completed"),
            )
        };
        let moved = sqlx::query(
            "UPDATE transactions SET status = ?, proven_tx_id = ?, updated_at = ? \
             WHERE transaction_id = ? AND status = ?",
        )
        .bind(new_status)
        .bind(link)
        .bind(chrono::Utc::now())
        .bind(tx_id)
        .bind(tx_status)
        .execute(&mut *wtx)
        .await?
        .rows_affected();
        if moved > 0 && new_status == "completed" {
            super::super::contested_change::record_standing_on(&mut wtx, txid, chrono::Utc::now())
                .await?;
        }
        commit(wtx).await?;
        Ok((moved > 0).then(|| {
            if sending {
                format!("Fixed tx {txid}: sending -> {new_status} (req={req_status}).\n")
            } else {
                format!("Fixed tx {txid}: unproven -> completed (proof exists).\n")
            }
        }))
    }

    pub(super) async fn purge_data_for_user(
        &self,
        auth: &AuthId,
        params: PurgeParams,
    ) -> Result<PurgeResults> {
        let (store, user_id) = self.caller(auth).await?;
        let mut count = 0u32;
        let mut log = String::new();

        let cutoff = super::before(
            chrono::Utc::now(),
            chrono::Duration::days(i64::from(params.max_age_days)),
        );

        // Build status list based on params
        let mut statuses = Vec::new();
        if params.purge_completed {
            statuses.push("completed");
        }
        if params.purge_failed {
            statuses.push("failed");
        }

        if statuses.is_empty() {
            return Ok(PurgeResults {
                count: 0,
                log: "No statuses selected for purge.\n".to_string(),
            });
        }

        // 1. Clear raw_tx and input_beef of old completed transactions (`last_copy`)
        if params.purge_completed {
            let rows = store
                .clear_completed_payments(cutoff, Some(user_id))
                .await?;
            if rows > 0 {
                log.push_str(&format!(
                    "Cleared raw_tx from {} completed transactions.\n",
                    rows
                ));
                count = count.saturating_add(rows);
            }
        }

        // 2. Delete old ended proven_tx_reqs, but of what stands or is asked about
        if params.purge_failed {
            let rows = store.delete_ended_requests(cutoff).await?;
            if rows > 0 {
                log.push_str(&format!("Deleted {} failed proven_tx_reqs.\n", rows));
                count = count.saturating_add(rows);
            }
        }

        // 3. Clean up old monitor events, but for the outputs the unfail
        // task has still to try again and the inputs two actions spend
        let result = sqlx::query(
            "DELETE FROM monitor_events WHERE created_at < ? AND event NOT IN (?, ?, ?)",
        )
        .bind(cutoff)
        .bind(crate::storage::sqlx::stored_spenders::WITHHELD_EVENT)
        .bind(crate::storage::sqlx::contested_change::CONTESTED_INPUT_EVENT)
        .bind(super::shared_coins::LOOKED_FOR)
        .write_on(&store)
        .await?;
        let rows = counted(result.rows_affected());
        if rows > 0 {
            log.push_str(&format!("Deleted {} old monitor events.\n", rows));
            count = count.saturating_add(rows);
        }

        store.drop_stray_first_words().await?;

        if log.is_empty() {
            log.push_str("Nothing to purge.\n");
        }

        Ok(PurgeResults { count, log })
    }

    /// The monitor's review. Without `give_back` what it ends is settled as
    /// an ordinary end is, with nobody asked: the coins it held from outside
    /// stay locked, for the re-check (`locked_inputs`). A payment whose txid,
    /// or a row built on it, cannot be read is left as it is, named in one
    /// warning, and the others have their turn.
    pub(super) async fn review_status_impl(&self, give_back: bool) -> Result<ReviewStatusResult> {
        let mut left = Unreadable::default();
        let reviewed = self.review_status_leaving(give_back, &mut left).await;
        left.warn();
        reviewed
    }

    async fn review_status_leaving(
        &self,
        give_back: bool,
        left: &mut Unreadable,
    ) -> Result<ReviewStatusResult> {
        let mut log = String::new();
        let now = chrono::Utc::now();

        // Check 1: Mark transactions as failed if their proven_tx_req is 'invalid'.
        // TS reference uses: WHERE status != 'failed' (includes 'completed');
        // here a row never broadcast is left (`invalid_word_candidates_on`).
        // With no proof row held, an 'invalid' request says the tx was never
        // confirmed on-chain, so even 'completed' transactions are 'failed'.
        // The request's word ends the rows of the user whose word it is
        // (`word_scope`): the outgoing rows of the txid; a received row
        // only on evidence against the transaction.
        // The word's ask, before the write: an unrecorded stored competitor
        // proof beside a received row is asked of the tracker here.
        let ask = {
            let candidates = {
                let mut conn = self.pool().acquire().await?;
                // What it leaves the write reads again, and names.
                invalid_word_candidates_on(&mut conn, &mut Unreadable::default()).await?
            };
            self.word_ask(&super::super::word_scope::received_txids(&candidates))
                .await?
        };
        let mut tx = self.write_tx().await?;
        let (failed_ids, ended) = fail_invalid_word_rows_on(self, &mut tx, &ask, now, left).await?;

        // Void only the outputs created by transactions this pass just failed.
        // Keep both writes atomic, without releasing their consumed inputs.
        update_by_ids_on(
            &mut tx,
            "UPDATE outputs SET spendable = 0, updated_at = ?",
            &failed_ids,
            now,
        )
        .await?;

        // Sweep every terminal failed creator, not only this pass's (#175):
        // a store from 0.13.0 holds `failed` beside `spendable = 1`. As the
        // reference's reviewStatus does, a failed transaction whose req could
        // still reconcile (any status but `invalid` / `doubleSpend`) is left;
        // `spent_by` stays for check 4. `spendable = 1` keeps it idempotent.
        let swept = sqlx::query(
            r"
            UPDATE outputs SET spendable = 0, updated_at = ?
            WHERE spendable = 1
              AND transaction_id IN (
                SELECT t.transaction_id FROM transactions t
                WHERE t.status = 'failed'
                  AND NOT EXISTS (
                    SELECT 1 FROM proven_tx_reqs r
                    WHERE r.txid = t.txid
                      AND r.status NOT IN ('invalid', 'doubleSpend')
                  )
              )
            ",
        )
        .bind(now)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        commit(tx).await?;
        let failed_count = failed_ids.len();
        let services = self.get_services().ok().filter(|_| give_back);
        self.settle_ended(services.as_deref(), &ended).await;

        if swept > 0 {
            let _ = writeln!(log, "Voided {swept} outputs created by failed transactions");
        }

        if failed_count > 0 {
            log.push_str(&format!(
                "Marked {} transactions as failed (proven_tx_req invalid)\n",
                failed_count
            ));
            tracing::debug!(
                "review_status: marked {} transactions failed from invalid reqs",
                failed_count
            );
        }

        // Check 2: REMOVED — blind re-marking of doubleSpend inputs creates a
        // feedback loop. Previously this ran:
        //   UPDATE outputs SET spent_by = NULL, spendable = 1
        //   WHERE spent_by IN (SELECT transaction_id FROM transactions WHERE status = 'failed')
        //
        // This is the most dangerous path: it runs every ~15 minutes and blanket
        // re-marks ALL outputs from failed txs as spendable, including those consumed
        // on-chain by competing transactions (doubleSpend). The wallet then picks them
        // up again, broadcasts, gets doubleSpend again → infinite loop.
        //
        // Inputs from failed txs are now restored ONLY via UTXO-verified rollback
        // paths in: update_transaction_status_after_broadcast (process_action.rs),
        // send_waiting_transactions, and abort_abandoned.

        // Check 3, the pass over held proofs: a word beside a proof row moves
        // only on a proof this store has checked (`review_proofs`).
        let proofs = self.review_held_proofs(&mut log).await?;
        if proofs.invalid_stood > 0 {
            let _ = writeln!(
                log,
                "Completed {} invalid proven_tx_reqs whose transaction holds a checked proof",
                proofs.invalid_stood
            );
        }
        if proofs.completed > 0 {
            let _ = writeln!(
                log,
                "Updated {} transaction statuses to completed",
                proofs.completed
            );
        }

        // Check 4: the unproven descendants of a retired root (bsv-wallet-cli
        // #44). Every end takes what is built on it in its own write
        // (`ended_line`), so what is met here is what an older store or a
        // sync left, and a descendant left because a broadcaster may hold it.
        // That one stands (`held.rs`): no failed root ends it, no source is
        // asked of it, and only the change it made is withheld, until a
        // proof settles it. Which roots: `ended_roots`. Outside inputs are
        // released only on verification.
        let retired = self.retire_what_stands_on_the_ended(services.as_deref(), left);
        let retired = retired.await;

        // Check 5: an action no broadcaster was given that stands on a failed
        // payment that is over, where check 4 came to none: by its bundle, and
        // with no request of that payment asked for. Nothing signs or posts it
        // (`over_failed`), so nothing else would end it. It is asked even
        // where check 4 met a fault, which is the one answered after.
        let unsent = self.end_unsent_over_failed(services.as_deref()).await;
        let (retired, unsent) = (retired?, unsent?);
        if retired > 0 {
            log.push_str(&format!(
                "Retired the unproven descendants of {} failed transactions\n",
                retired
            ));
        }
        if unsent > 0 {
            let _ = writeln!(
                log,
                "Ended {unsent} unsent transactions built on a failed one"
            );
        }

        if log.is_empty() {
            log.push_str("No status mismatches found\n");
        }

        Ok(ReviewStatusResult { log })
    }

    /// Check 4 of the review: how many failed transactions had something ended
    /// that was built on them. One whose txid, or a row built on it, cannot be
    /// read goes to `left`.
    async fn retire_what_stands_on_the_ended(
        &self,
        services: Option<&dyn WalletServices>,
        left: &mut Unreadable,
    ) -> Result<usize> {
        let mut retired = 0usize;
        for (transaction_id, txid) in self.ended_roots(left).await? {
            let line = built_on(&mut *self.pool().acquire().await?, &[transaction_id]).await;
            if left.or_left(line)?.is_none() || !self.root_is_over(&txid).await? {
                continue;
            }
            let ended = self
                .retire_poisoned_descendants(services, transaction_id)
                .await?;
            retired = retired.saturating_add(usize::from(ended > 0));
        }
        Ok(retired)
    }

    pub(super) async fn purge_data_impl(&self, params: PurgeParams) -> Result<PurgeResults> {
        let mut count = 0u32;
        let mut log = String::new();
        let cutoff = super::before(
            chrono::Utc::now(),
            chrono::Duration::days(i64::from(params.max_age_days)),
        );

        if params.purge_failed {
            // Delete old ended proven_tx_reqs, but of what stands or is asked about
            let deleted = self.delete_ended_requests(cutoff).await?;
            count = count.saturating_add(deleted);
            log.push_str(&format!(
                "Purged {} failed/invalid proven_tx_reqs\n",
                deleted
            ));
        }

        if params.purge_completed {
            // The reference's delete: the proof is in its own row, the request is
            // done with.
            let deleted = self.delete_completed_requests(cutoff).await?;
            count = count.saturating_add(deleted);
            if deleted > 0 {
                log.push_str(&format!("Deleted {} completed proven_tx_reqs\n", deleted));
            }

            let cleaned = self.clear_completed_payments(cutoff, None).await?;
            count = count.saturating_add(cleaned);
            if cleaned > 0 {
                log.push_str(&format!(
                    "Cleaned raw data from {} completed transactions\n",
                    cleaned
                ));
            }
        }

        if params.purge_failed || params.purge_completed {
            self.drop_stray_first_words().await?;
        }
        Ok(PurgeResults { count, log })
    }

    /// The times an older build kept of the first word of a payment that no
    /// longer waits for a proof (`held_receipts`). With none nothing is written.
    async fn drop_stray_first_words(&self) -> Result<()> {
        let stray = super::super::held_receipts::stray_first_node_words();
        let any = format!("SELECT EXISTS (SELECT 1 FROM {stray})");
        let any = sqlx::query_scalar(sqlx::AssertSqlSafe(any)).fetch_one(self.pool());
        if !any.await? {
            return Ok(());
        }
        sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {stray}")))
            .write_on(self)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{MonitorStorage, PurgeParams, StorageSqlx, WalletStorageWriter};

    // =========================================================================
    // purge_data — monitor-level SQL correctness tests
    // =========================================================================

    /// Integration-style: build full purge with both branches enabled.
    #[tokio::test]
    async fn test_purge_data_full_flow() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"0".repeat(64))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // Run monitor-level purge with both flags — should succeed with 0 count
        let result = MonitorStorage::purge_data(
            &storage,
            PurgeParams {
                max_age_days: 30,
                purge_completed: true,
                purge_failed: true,
            },
        )
        .await
        .unwrap();

        assert_eq!(result.count, 0);
    }

    /// Integration-style: purge with both flags disabled returns 0 count.
    #[tokio::test]
    async fn test_purge_data_both_disabled() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", &"0".repeat(64))
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let result = MonitorStorage::purge_data(
            &storage,
            PurgeParams {
                max_age_days: 30,
                purge_completed: false,
                purge_failed: false,
            },
        )
        .await
        .unwrap();

        assert_eq!(result.count, 0);
    }
}
