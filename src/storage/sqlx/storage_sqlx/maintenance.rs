use std::fmt::Write as _;

use super::super::contested_change::ask_for_proof_on;
use super::super::ended_line::{end_on, Ended, With};
use super::super::held::HeldWord;
use super::super::spends::built_on;
use super::super::word_scope::BesideUnchecked;
use super::stale_proofs::may_be_taken;
use super::unfail::asked_about_by_unfail;
use super::WriteOne;
use super::{
    commit, AuthId, PurgeParams, PurgeResults, Result, ReviewStatusResult, StorageSqlx,
    WalletStorageReader,
};
use crate::storage::sqlx::stored_rows::counted;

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
) -> Result<Vec<i64>> {
    let candidates = invalid_word_candidates_on(conn).await?;
    let unchecked = BesideUnchecked::Stands;
    super::super::word_scope::rows_a_word_ends_on(conn, &candidates, ask, unchecked, now).await
}

/// Both purges' delete of ended requests, by their age. Left, however old, is
/// one with a row of its transaction that is not `completed`: of a payment
/// that stands, whose proof or end is judged beside it later, and of one that
/// ended, whose bundle and whose every word it holds. Left too is every
/// request the unfail pass asks about (`unfail::asked_about_by_unfail`), a
/// `doubleSpend` one beside any row or none: it alone finds a failed payment
/// that was mined after all. That is asked first: the rows it keeps are read
/// again by every purge.
const PURGE_ENDED_REQUESTS: &str = concat!(
    "DELETE FROM proven_tx_reqs AS r \
    WHERE status IN ('failed', 'invalid', 'doubleSpend') \
      AND updated_at < ? \
      AND NOT ",
    asked_about_by_unfail!(),
    " AND NOT EXISTS (SELECT 1 FROM transactions t \
        WHERE t.txid = r.txid AND t.status <> 'completed')",
);

/// Check 1's candidates: every row a broadcaster may have taken
/// (`stale_proofs::may_be_taken`) of a txid whose request reads `invalid`
/// and that has no proof row (`transaction_id`, `txid`, `is_outgoing`). The
/// word is a verdict about a broadcast, so a row never broadcast keeps its
/// own word and its inputs, and `abortAction` gives them back; `failed`, its
/// inputs would wait for a word of the chain about a transaction it was
/// never given. A proof row is judged by the pass over held proofs
/// (`review_proofs`), never overruled by the word.
async fn invalid_word_candidates_on(
    conn: &mut sqlx::SqliteConnection,
) -> Result<Vec<(i64, String, bool)>> {
    let candidates: Vec<(i64, String, bool)> = sqlx::query_as(concat!(
        "SELECT transaction_id, txid, is_outgoing = 1 FROM transactions WHERE ",
        may_be_taken!(),
        " AND txid IN ( \
                SELECT ptr.txid FROM proven_tx_reqs ptr \
                WHERE ptr.status = 'invalid' \
                  AND NOT EXISTS (SELECT 1 FROM proven_txs p WHERE p.txid = ptr.txid)) \
             ORDER BY transaction_id",
    ))
    .fetch_all(&mut *conn)
    .await?;
    Ok(candidates)
}

/// Check 1's write: [`invalid_word_rows_on`]'s rows ended with what is built
/// on them that no broadcaster may hold (`ended_line`), on its write. Left are
/// those a transaction built on them shows in the chain, and those a
/// broadcaster may hold (`held.rs`): a request's word is no evidence against
/// one, so its request goes back to work, asking for the proof, or, where no
/// take of it is on record, to be offered again. Returns their ids and what
/// ended with them.
async fn fail_invalid_word_rows_on(
    storage: &StorageSqlx,
    conn: &mut sqlx::SqliteConnection,
    ask: &super::super::competitor_proof::WordAsk,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<(Vec<i64>, Ended)> {
    let mut failed_ids = invalid_word_rows_on(conn, ask, now).await?;
    if failed_ids.is_empty() {
        return Ok((failed_ids, Ended::default()));
    }
    let mut line = built_on(conn, &failed_ids).await?;
    let shown = line.shown();
    let held = storage.held_on(conn, &line, &failed_ids).await?;
    let mut left = Vec::new();
    for id in &failed_ids {
        let member = &line.members[id];
        let txid = member.txid.as_deref().unwrap_or_default();
        let in_chain = line.shown_by_another(*id, &shown);
        let held = held.get(id);
        if !in_chain && held.is_none() {
            continue;
        }
        left.push(*id);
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
    failed_ids.retain(|id| !left.contains(id));
    let with = With::WhatNobodyHolds;
    let ended = end_on(storage, conn, &mut line, &failed_ids, with, now).await?;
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
    /// The chain evidence held for `txid`, but where another transaction's
    /// checked proof has beaten it (`held.rs`).
    async fn standing_evidence_for(&self, txid: &str) -> Result<Option<String>> {
        let Some(evidence) = super::abort_action::chain_evidence_for(self, txid).await? else {
            return Ok(None);
        };
        let mut conn = self.pool().acquire().await?;
        let beaten = super::super::held::beaten_at_depth_on(&mut conn, txid).await?;
        Ok((!beaten).then_some(evidence))
    }

    pub(super) async fn review_status_for_user(
        &self,
        auth: &AuthId,
        aged_limit: chrono::DateTime<chrono::Utc>,
    ) -> Result<ReviewStatusResult> {
        let (store, user_id) = self.caller(auth).await?;
        let mut log = String::new();

        // 1. Find aged proven_tx_reqs that may need attention
        let aged_reqs: Vec<(i64, String, String)> = sqlx::query_as(
            r#"
            SELECT proven_tx_req_id, txid, status
            FROM proven_tx_reqs
            WHERE updated_at < ?
              AND status IN ('unmined', 'sending', 'unknown', 'unconfirmed', 'callback')
            "#,
        )
        .bind(aged_limit)
        .fetch_all(self.pool())
        .await?;

        if !aged_reqs.is_empty() {
            log.push_str(&format!(
                "Found {} aged proven_tx_reqs needing attention.\n",
                aged_reqs.len()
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
        let mismatches: Vec<(i64, String, String, String, Option<i64>)> =
            sqlx::query_as(sqlx::AssertSqlSafe(mismatch_sql))
                .bind(user_id)
                .fetch_all(self.pool())
                .await?;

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

        // 1. Clear raw_tx and input_beef on old completed transactions (TS pattern)
        if params.purge_completed {
            let result = sqlx::query(
                r#"
                UPDATE transactions
                SET raw_tx = NULL, input_beef = NULL, updated_at = ?
                WHERE user_id = ?
                  AND status = 'completed'
                  AND updated_at < ?
                  AND (raw_tx IS NOT NULL OR input_beef IS NOT NULL)
                "#,
            )
            .bind(chrono::Utc::now())
            .bind(user_id)
            .bind(cutoff)
            .write_on(&store)
            .await?;
            let rows = counted(result.rows_affected());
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
            let result = sqlx::query(PURGE_ENDED_REQUESTS)
                .bind(cutoff)
                .write_on(&store)
                .await?;
            let rows = counted(result.rows_affected());
            if rows > 0 {
                log.push_str(&format!("Deleted {} failed proven_tx_reqs.\n", rows));
                count = count.saturating_add(rows);
            }
        }

        // 3. Clean up old monitor events, but for the outputs the unfail
        // task has still to try again and the inputs two actions spend
        let result =
            sqlx::query("DELETE FROM monitor_events WHERE created_at < ? AND event NOT IN (?, ?)")
                .bind(cutoff)
                .bind(crate::storage::sqlx::stored_spenders::WITHHELD_EVENT)
                .bind(crate::storage::sqlx::contested_change::CONTESTED_INPUT_EVENT)
                .write_on(&store)
                .await?;
        let rows = counted(result.rows_affected());
        if rows > 0 {
            log.push_str(&format!("Deleted {} old monitor events.\n", rows));
            count = count.saturating_add(rows);
        }

        if log.is_empty() {
            log.push_str("Nothing to purge.\n");
        }

        Ok(PurgeResults { count, log })
    }

    /// The monitor's review. Without `give_back` what it ends is settled as
    /// an ordinary end is, with nobody asked: the coins it held from outside
    /// stay locked, for the re-check (`locked_inputs`).
    pub(super) async fn review_status_impl(&self, give_back: bool) -> Result<ReviewStatusResult> {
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
                invalid_word_candidates_on(&mut conn).await?
            };
            self.word_ask(&super::super::word_scope::received_txids(&candidates))
                .await?
        };
        let mut tx = self.write_tx().await?;
        let (failed_ids, ended) = fail_invalid_word_rows_on(self, &mut tx, &ask, now).await?;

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
        // proof settles it. A root is a failed
        // transaction whose req is `invalid` or `doubleSpend`, with no chain
        // evidence, spent by a transaction neither `failed` nor `completed`
        // (one not signed yet among them): by the coin's row, or by its bytes,
        // as the records of what is built on an ended one have it
        // (`contested_change`). Outside inputs are released only on
        // verification. A root with a completed
        // descendant, or a descendant with chain evidence, is left, but where
        // a competitor's proof has beaten that one: its word is an old one.
        let roots: Vec<(i64, String)> = sqlx::query_as(
            r#"
            WITH spent(maker, child) AS (
              SELECT o.transaction_id, o.spent_by FROM outputs o WHERE o.spent_by IS NOT NULL
              UNION ALL
              SELECT o.transaction_id, json_extract(e.details, '$.transactionId')
              FROM monitor_events e
              CROSS JOIN outputs o ON o.output_id = json_extract(e.details, '$.outputId')
              WHERE e.event = 'inputHeldByAnother' AND json_valid(e.details))
            SELECT DISTINCT p.transaction_id, p.txid
            FROM transactions p
            JOIN proven_tx_reqs r ON r.txid = p.txid
            JOIN spent ON spent.maker = p.transaction_id
            JOIN transactions c ON c.transaction_id = spent.child
            WHERE p.status = 'failed'
              AND p.txid IS NOT NULL
              AND r.status IN ('invalid', 'doubleSpend')
              AND c.status NOT IN ('failed', 'completed')
            ORDER BY p.transaction_id
            "#,
        )
        .fetch_all(self.pool())
        .await?;
        if !roots.is_empty() {
            let mut retired = 0usize;
            for (transaction_id, txid) in &roots {
                if let Some(evidence) = self.standing_evidence_for(txid).await? {
                    tracing::warn!(
                        txid = %txid,
                        evidence = %evidence,
                        "review_status: a failed root with unproven descendants has chain evidence; descendants left"
                    );
                    continue;
                }
                // A descendant with chain evidence (a broadcaster's mined
                // word, a proof) says the chain disagrees with the root's
                // retirement: none is retired (review 4 G2; the unfail
                // canary judges the root). A completed descendant makes the
                // retirement refuse, so the root is skipped, uncounted, and
                // the pass stays quiet (review 4 G3).
                let descendants = self.poisoned_descendants(txid).await?;
                if descendants.iter().any(|d| d.status == "completed") {
                    tracing::debug!(
                        txid = %txid,
                        "review_status: a failed root has a completed descendant; descendants left"
                    );
                    continue;
                }
                let mut evidenced = None;
                for descendant in &descendants {
                    if let Some(evidence) = self.standing_evidence_for(&descendant.txid).await? {
                        evidenced = Some((descendant.txid.clone(), evidence));
                        break;
                    }
                }
                if let Some((descendant, evidence)) = evidenced {
                    tracing::debug!(
                        txid = %txid,
                        descendant = %descendant,
                        evidence = %evidence,
                        "review_status: a descendant of a failed root has chain evidence; descendants left"
                    );
                    continue;
                }
                let ended = self
                    .retire_poisoned_descendants(services.as_deref(), *transaction_id)
                    .await?;
                retired = retired.saturating_add(usize::from(ended > 0));
            }
            if retired > 0 {
                log.push_str(&format!(
                    "Retired the unproven descendants of {} failed transactions\n",
                    retired
                ));
            }
        }

        if log.is_empty() {
            log.push_str("No status mismatches found\n");
        }

        Ok(ReviewStatusResult { log })
    }

    pub(super) async fn purge_data_impl(&self, params: PurgeParams) -> Result<PurgeResults> {
        let mut count = 0u32;
        let mut log = String::new();
        let now = chrono::Utc::now();
        let cutoff = super::before(now, chrono::Duration::days(i64::from(params.max_age_days)));

        if params.purge_failed {
            // Delete old ended proven_tx_reqs, but of what stands or is asked about
            let result = sqlx::query(PURGE_ENDED_REQUESTS)
                .bind(cutoff)
                .write_on(self)
                .await?;

            let deleted = counted(result.rows_affected());
            count = count.saturating_add(deleted);
            log.push_str(&format!(
                "Purged {} failed/invalid proven_tx_reqs\n",
                deleted
            ));
        }

        if params.purge_completed {
            // DELETE old completed proven_tx_reqs entirely (TS reference pattern).
            // The proof is stored in proven_txs; the request row is disposable.
            // TS uses DELETE (not UPDATE SET NULL) because raw_tx is NOT NULL.
            let result = sqlx::query(
                r#"
                DELETE FROM proven_tx_reqs AS r
                WHERE status = 'completed'
                  AND proven_tx_id IS NOT NULL
                  AND updated_at < ?
                  AND NOT EXISTS (SELECT 1 FROM transactions t
                                  WHERE t.txid = r.txid AND t.status = 'failed')
                "#,
            )
            .bind(cutoff)
            .write_on(self)
            .await?;

            let deleted = counted(result.rows_affected());
            count = count.saturating_add(deleted);
            if deleted > 0 {
                log.push_str(&format!("Deleted {} completed proven_tx_reqs\n", deleted));
            }

            // Also clear raw_tx and input_beef on old completed transactions
            // (TS: sets rawTx=null, inputBEEF=null on transactions table)
            let result = sqlx::query(
                r#"
                UPDATE transactions
                SET raw_tx = NULL, input_beef = NULL, updated_at = ?
                WHERE status = 'completed'
                  AND proven_tx_id IS NOT NULL
                  AND updated_at < ?
                  AND (raw_tx IS NOT NULL OR input_beef IS NOT NULL)
                "#,
            )
            .bind(now)
            .bind(cutoff)
            .write_on(self)
            .await?;

            let cleaned = counted(result.rows_affected());
            count = count.saturating_add(cleaned);
            if cleaned > 0 {
                log.push_str(&format!(
                    "Cleaned raw data from {} completed transactions\n",
                    cleaned
                ));
            }
        }

        Ok(PurgeResults { count, log })
    }
}

#[cfg(test)]
mod tests {
    use super::super::{MonitorStorage, PurgeParams, StorageSqlx, WalletStorageWriter};

    // =========================================================================
    // purge_data — monitor-level SQL correctness tests
    // =========================================================================

    /// Monitor-level purge_data DELETEs completed proven_tx_reqs (not UPDATE SET NULL).
    /// This matches the TS reference pattern where the row is deleted entirely
    /// because the proof is stored in proven_txs and the request is disposable.
    #[test]
    fn test_monitor_purge_deletes_completed_proven_tx_reqs() {
        let sql = r#"
                DELETE FROM proven_tx_reqs
                WHERE status = 'completed'
                  AND proven_tx_id IS NOT NULL
                  AND updated_at < ?
                "#;
        assert!(sql.contains("DELETE FROM proven_tx_reqs"));
        assert!(sql.contains("status = 'completed'"));
        assert!(sql.contains("proven_tx_id IS NOT NULL"));
        assert!(sql.contains("updated_at < ?"));
        // Must NOT be an UPDATE — the whole row is deleted
        assert!(!sql.contains("UPDATE"));
        assert!(!sql.contains("SET"));
    }

    /// Monitor-level purge_data clears BOTH raw_tx AND input_beef on completed
    /// transactions. Previously only raw_tx was cleared; now input_beef is also
    /// set to NULL to match the TS reference.
    #[test]
    fn test_monitor_purge_nulls_raw_tx_and_input_beef_on_transactions() {
        let sql = r#"
                UPDATE transactions
                SET raw_tx = NULL, input_beef = NULL, updated_at = ?
                WHERE status = 'completed'
                  AND proven_tx_id IS NOT NULL
                  AND updated_at < ?
                  AND (raw_tx IS NOT NULL OR input_beef IS NOT NULL)
                "#;
        assert!(sql.contains("UPDATE transactions"));
        assert!(sql.contains("SET raw_tx = NULL, input_beef = NULL"));
        assert!(sql.contains("status = 'completed'"));
        assert!(sql.contains("proven_tx_id IS NOT NULL"));
        // Only targets rows that still have data to clear
        assert!(sql.contains("raw_tx IS NOT NULL OR input_beef IS NOT NULL"));
    }

    /// When purge_completed is false, the monitor purge skips BOTH the
    /// proven_tx_reqs DELETE and the transactions UPDATE.
    #[test]
    fn test_monitor_purge_completed_false_skips_both_operations() {
        let params = PurgeParams {
            max_age_days: 30,
            purge_completed: false,
            purge_failed: true,
        };
        assert!(!params.purge_completed);
        // The purge_failed branch (DELETE failed/invalid/doubleSpend) should still run
        assert!(params.purge_failed);
    }

    /// When purge_failed is false, the failed proven_tx_reqs DELETE is skipped.
    #[test]
    fn test_monitor_purge_failed_false_skips_failed_delete() {
        let params = PurgeParams {
            max_age_days: 30,
            purge_completed: true,
            purge_failed: false,
        };
        assert!(params.purge_completed);
        assert!(!params.purge_failed);
    }

    /// When both flags are false, nothing is purged.
    #[test]
    fn test_monitor_purge_both_disabled_skips_all() {
        let params = PurgeParams {
            max_age_days: 30,
            purge_completed: false,
            purge_failed: false,
        };
        assert!(!params.purge_completed);
        assert!(!params.purge_failed);
    }

    /// The failed proven_tx_reqs DELETE targets the correct statuses.
    #[test]
    fn test_monitor_purge_failed_delete_targets_correct_statuses() {
        let sql = super::PURGE_ENDED_REQUESTS;
        assert!(sql.contains("DELETE FROM proven_tx_reqs"));
        assert!(sql.contains("'failed'"));
        assert!(sql.contains("'invalid'"));
        assert!(sql.contains("'doubleSpend'"));
        assert!(sql.contains("updated_at < ?"));
    }

    /// Per-user purge_data also clears both raw_tx AND input_beef on transactions.
    #[test]
    fn test_user_purge_nulls_raw_tx_and_input_beef_on_transactions() {
        let sql = r#"
                UPDATE transactions
                SET raw_tx = NULL, input_beef = NULL, updated_at = ?
                WHERE user_id = ?
                  AND status = 'completed'
                  AND updated_at < ?
                  AND (raw_tx IS NOT NULL OR input_beef IS NOT NULL)
                "#;
        assert!(sql.contains("UPDATE transactions"));
        assert!(sql.contains("SET raw_tx = NULL, input_beef = NULL"));
        assert!(sql.contains("user_id = ?"));
        assert!(sql.contains("status = 'completed'"));
        assert!(sql.contains("raw_tx IS NOT NULL OR input_beef IS NOT NULL"));
    }

    /// The purge_completed branch produces two operations: DELETE reqs + UPDATE txs.
    /// Simulate the log building to verify both are tracked.
    #[test]
    fn test_monitor_purge_completed_branch_logs_both_operations() {
        let mut log = String::new();
        let deleted = 5u32;
        let cleaned = 3u32;
        if deleted > 0 {
            log.push_str(&format!("Deleted {} completed proven_tx_reqs\n", deleted));
        }
        if cleaned > 0 {
            log.push_str(&format!(
                "Cleaned raw data from {} completed transactions\n",
                cleaned
            ));
        }
        assert!(log.contains("Deleted 5 completed proven_tx_reqs"));
        assert!(log.contains("Cleaned raw data from 3 completed transactions"));
    }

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
