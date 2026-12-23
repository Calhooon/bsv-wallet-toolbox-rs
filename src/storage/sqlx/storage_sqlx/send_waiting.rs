use super::{
    commit, parse_input_txids, rebuild_beef_for_broadcast, validate_beef_for_broadcast, Beef,
    Duration, Error, FindProvenTxReqsArgs, ProvenTxReqStatus, Result, SendWithResult,
    StorageProcessActionResults, StorageSqlx, TableProvenTxReq, WalletStorageReader,
};
use bsv_rs::transaction::Transaction;

use crate::services::broadcast_memory::{
    BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_ACCEPTED, BROADCAST_STATUS_SEEN,
};

use super::super::competitor_proof::TakeRows;
use super::super::shared_request::{carries_inputs, input_beefs_on, is_shared_on};
use crate::storage::beef_verification::verify_beef_merkle_proofs;
use crate::storage::BeefVerificationMode;
use bsv_rs::transaction::ChainTracker;
use std::collections::HashSet;

/// How many notes a request's history keeps, the newest.
pub(in crate::storage::sqlx) const REQ_HISTORY_NOTES_KEPT: usize = 32;

/// Is `req` due for a re-ask by `send_waiting_transactions` at `now`?
/// (`services::cadence::send_waiting_reask_minutes`; bsv-stack-lean #65.)
fn send_waiting_reask_due(req: &TableProvenTxReq, now: chrono::DateTime<chrono::Utc>) -> bool {
    let attempts = u32::try_from(req.attempts).unwrap_or(0);
    let pause = crate::services::cadence::send_waiting_reask_minutes(attempts);
    req.updated_at + chrono::Duration::minutes(pause) <= now
}

/// Each provider's word on one post, as a history note records it.
fn post_beef_words(results: &[crate::services::PostBeefResult]) -> serde_json::Value {
    serde_json::Value::Array(
        results
            .iter()
            .map(|r| {
                serde_json::json!({
                    "provider": r.name,
                    "status": r.status,
                    "error": r.error,
                    "txids": r.txid_results.iter().map(|tr| serde_json::json!({
                        "status": tr.status,
                        "data": tr.data,
                        "serviceError": tr.service_error,
                        "orphanMempool": tr.orphan_mempool,
                        "doubleSpend": tr.double_spend,
                        "competingTxs": tr.competing_txs,
                    })).collect::<Vec<_>>(),
                })
            })
            .collect(),
    )
}

/// `history` (a request's `{"notes": [...]}`) with `note` appended and only
/// the newest [`REQ_HISTORY_NOTES_KEPT`] notes kept. A history that is not
/// a JSON object is kept whole under `previous`.
pub(in crate::storage::sqlx) fn append_req_history_note(
    history: &str,
    note: serde_json::Value,
) -> String {
    let mut object = match serde_json::from_str::<serde_json::Value>(history) {
        Ok(serde_json::Value::Object(map)) => map,
        _ if history.trim().is_empty() => serde_json::Map::new(),
        _ => {
            let mut map = serde_json::Map::new();
            map.insert("previous".to_string(), serde_json::Value::from(history));
            map
        }
    };
    let mut notes = match object.remove("notes") {
        Some(serde_json::Value::Array(notes)) => notes,
        _ => Vec::new(),
    };
    notes.push(note);
    let excess = notes.len().saturating_sub(REQ_HISTORY_NOTES_KEPT);
    notes.drain(..excess);
    object.insert("notes".to_string(), serde_json::Value::Array(notes));
    serde_json::Value::Object(object).to_string()
}

/// Private helpers of `MonitorStorage::send_waiting_transactions`.
impl StorageSqlx {
    /// A post drew no accepting word, or never reached a broadcaster: the
    /// request stays `unsent`, `attempts` paces the next re-ask on the
    /// cadence and nothing else, and the words are recorded on its history.
    /// The transaction's word, its inputs and its outputs do not move
    /// (bsv-stack-lean #65; `docs/charters/tracker.md` section 2 there).
    pub(in crate::storage::sqlx) async fn record_send_waiting_hint(
        &self,
        req: &TableProvenTxReq,
        attempts: i32,
        words: serde_json::Value,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        let next = crate::services::cadence::send_waiting_reask_minutes(
            u32::try_from(attempts).unwrap_or(0),
        );
        // The request as it stands in this write, not as this pass read it:
        // a note written since (a take that counted for nothing) is kept,
        // and a request another write moved during the post (the host's
        // abort: `invalid`; a take: `unmined`) keeps its word: the hint
        // never re-queues it.
        let mut tx = self.write_tx().await?;
        let current: Option<String> = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE proven_tx_req_id = ? AND status IN ('unsent', 'sending')")
            .bind(req.proven_tx_req_id)
            .fetch_optional(&mut *tx)
            .await?;
        let Some(current) = current else {
            return Ok(());
        };
        let history = append_req_history_note(
            &current,
            serde_json::json!({
                "when": now.to_rfc3339(),
                "what": "sendWaitingHint",
                "attempts": attempts,
                "words": words,
                "nextReaskMinutes": next,
            }),
        );
        sqlx::query("UPDATE proven_tx_reqs SET status = 'unsent', attempts = ?, history = ?, updated_at = ? WHERE proven_tx_req_id = ?")
            .bind(i64::from(attempts))
            .bind(history)
            .bind(now)
            .bind(req.proven_tx_req_id)
            .execute(&mut *tx)
            .await?;
        commit(tx).await
    }

    /// The answer for `req` after a take, from what the store holds then:
    /// `unproven` where the take lifted a row (or the txid has none), else
    /// the word of the row it left alone (`failed`, `completed`), `sending`
    /// while one still waits. A take that raised nothing (`applied` false,
    /// a competitor's checked proof standing) or that is a hint beside an
    /// ended row is an attempt on the cadence, as a word short of an
    /// acceptance is, never a re-post at every pass.
    async fn after_take(
        &self,
        req: &TableProvenTxReq,
        applied: bool,
        results: &[crate::services::PostBeefResult],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<SendWithResult> {
        let rows: Vec<String> =
            sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
                .bind(&req.txid)
                .fetch_all(self.pool())
                .await?;
        let any = |word: &str| rows.iter().any(|r| r == word);
        let live = rows.iter().any(|r| r != "failed" && r != "completed");
        let word = match applied {
            true if rows.is_empty() || any("unproven") => "unproven",
            _ if rows.is_empty() || live => "sending",
            _ if any("completed") => "completed",
            _ => "failed",
        };
        if !applied || word == "failed" {
            self.record_send_waiting_hint(req, req.attempts + 1, post_beef_words(results), now)
                .await?;
        }
        Ok(SendWithResult {
            txid: req.txid.clone(),
            status: word.to_string(),
        })
    }

    /// The immediate post of `createAction`, `signAction` or
    /// `internalizeAction` drew no accepting word (a refusal, a double-spend
    /// word, a transient word, or no broadcaster reached): the same hint as
    /// [`Self::record_send_waiting_hint`]. The request is left `unsent` with
    /// `attempts` counted, the word (`outcome`, `words`) recorded on its
    /// history, the next re-ask on the cadence, and a competitor the word
    /// names queued for a proof ask. The transaction's word, its inputs and
    /// its outputs do not move (bsv-stack-lean #66). A request already past
    /// the post (`unmined`, `completed`, a host's retire) is not touched. One
    /// a row of another user than `user_id` waits on keeps its word, its
    /// attempts and its clock: the word of this user's post is a note there.
    pub(in crate::storage::sqlx) async fn record_immediate_broadcast_hint(
        &self,
        user_id: i64,
        txid: &str,
        outcome: &str,
        words: serde_json::Value,
        competitors: &[String],
    ) -> Result<()> {
        // Read and written in one write transaction: a word or a note
        // another write sets stands.
        let mut tx = self.write_tx().await?;
        let row: Option<(i64, i64, String, String)> = sqlx::query_as(
            "SELECT proven_tx_req_id, attempts, history, status FROM proven_tx_reqs WHERE txid = ?",
        )
        .bind(txid)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((proven_tx_req_id, attempts, history, status)) = row else {
            return Ok(());
        };
        if !matches!(status.as_str(), "unsent" | "sending" | "unprocessed") {
            return Ok(());
        }
        let shared =
            super::super::competitor_proof::waits_for_another_on(&mut tx, txid, user_id).await?;
        let attempts = attempts.saturating_add(i64::from(!shared));
        let now = chrono::Utc::now();
        let next = crate::services::cadence::send_waiting_reask_minutes(
            u32::try_from(attempts).unwrap_or(u32::MAX),
        );
        let history = append_req_history_note(
            &history,
            serde_json::json!({
                "when": now.to_rfc3339(),
                "what": "immediateBroadcastHint",
                "outcome": outcome,
                "attempts": attempts,
                "words": words,
                "nextReaskMinutes": next,
            }),
        );
        if shared {
            sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE proven_tx_req_id = ?")
                .bind(history)
                .bind(proven_tx_req_id)
                .execute(&mut *tx)
                .await?;
        } else {
            sqlx::query("UPDATE proven_tx_reqs SET status = 'unsent', attempts = ?, history = ?, updated_at = ? WHERE proven_tx_req_id = ?")
                .bind(attempts)
                .bind(history)
                .bind(now)
                .bind(proven_tx_req_id)
                .execute(&mut *tx)
                .await?;
        }
        commit(tx).await?;
        self.queue_competitors(txid, competitors).await?;
        Ok(())
    }
}

impl StorageSqlx {
    pub(super) async fn send_waiting_transactions_impl(
        &self,
        min_transaction_age: Duration,
    ) -> Result<Option<StorageProcessActionResults>> {
        // Query proven_tx_reqs with unsent/sending status
        let statuses = vec![ProvenTxReqStatus::Unsent, ProvenTxReqStatus::Sending];

        let args = FindProvenTxReqsArgs {
            status: Some(statuses),
            ..Default::default()
        };

        let reqs = self.find_proven_tx_reqs_internal(&args).await?;

        if reqs.is_empty() {
            return Ok(None);
        }

        // Filter by min_transaction_age
        let cutoff = chrono::Utc::now()
            - chrono::Duration::from_std(min_transaction_age).unwrap_or_default();
        let reqs: Vec<_> = reqs.into_iter().filter(|r| r.created_at < cutoff).collect();

        // The re-ask cadence (`services::cadence::send_waiting_reask_minutes`,
        // bsv-stack-lean #65): a request is posted again only once the pause
        // since its last attempt has passed. A transient word or a fault
        // schedules the next re-ask; no count of them retires anything.
        let now = chrono::Utc::now();
        let reqs: Vec<_> = reqs
            .into_iter()
            .filter(|r| send_waiting_reask_due(r, now))
            .collect();

        if reqs.is_empty() {
            return Ok(None);
        }

        let services = self.get_services()?;

        tracing::debug!(
            "send_waiting_transactions: broadcasting {} transactions",
            reqs.len()
        );

        let mut send_with_results = Vec::new();
        // What the monitor tells of this pass beside its results.
        let mut told: Vec<String> = Vec::new();

        for req in &reqs {
            // A proof one of its users brought: checked, there is nothing to
            // send.
            if self.check_waiting_proof(&req.txid).await? {
                continue;
            }

            // Get raw_tx for this proven_tx_req
            let raw_tx = match &req.raw_tx {
                Some(tx) if !tx.is_empty() => tx.clone(),
                _ => {
                    // Try to get from transaction table
                    let row: Option<(Vec<u8>,)> = sqlx::query_as(
                        "SELECT raw_tx FROM transactions WHERE txid = ? AND raw_tx IS NOT NULL",
                    )
                    .bind(&req.txid)
                    .fetch_optional(self.pool())
                    .await?;
                    match row {
                        Some((tx,)) => tx,
                        None => {
                            tracing::warn!("No raw_tx found for txid {}", req.txid);
                            continue;
                        }
                    }
                }
            };

            // Bytes that are not a transaction can never be sent: another
            // copy the store holds that hashes to the txid is sent in their
            // place, and with none the request ends here.
            let raw_tx = if Transaction::from_binary(&raw_tx).is_ok() {
                raw_tx
            } else {
                let held = {
                    let mut conn = self.pool().acquire().await?;
                    super::super::abort_recovery::held_transaction_on(&mut conn, &req.txid).await?
                };
                match held {
                    Some(tx) => tx.to_binary(),
                    None => {
                        let (result, line) = self.end_unreadable(&*services, req, now).await?;
                        send_with_results.push(result);
                        told.push(line);
                        continue;
                    }
                }
            };

            // Rebuild BEEF from current DB state at broadcast time.
            // This matches Go's GetBEEFForTxIDs approach: instead of just upgrading
            // proofs on txs already in the stored BEEF (compact_stored_beef), we walk
            // the full ancestor chain from scratch. This picks up:
            //   - Ancestors that were missing when input_beef was first built
            //   - Merkle proofs that arrived after create_action
            //   - Transactions internalized from other actions
            let beef_bytes = {
                // Extract input txids from the raw transaction
                let input_txids = match parse_input_txids(&raw_tx) {
                    Ok(txids) => txids,
                    Err(e) => {
                        tracing::warn!(
                            "send_waiting: failed to parse inputs from raw_tx for {}: {e}",
                            req.txid
                        );
                        continue;
                    }
                };

                if input_txids.is_empty() {
                    // Coinbase or no inputs — cannot build BEEF
                    tracing::warn!(
                        "No input txids parsed for txid {} — skipping broadcast",
                        req.txid
                    );
                    continue;
                }

                // Rebuild BEEF from DB state
                let mut conn = self.pool().acquire().await?;
                let mut beef = match rebuild_beef_for_broadcast(
                    &mut conn,
                    self.writer(),
                    &input_txids,
                    Some(self),
                )
                .await
                {
                    Ok(b) => b,
                    // A failed ancestor: the stored inputBEEF carries the
                    // same dead lineage, so there is no fallback and no
                    // post (bsv-wallet-toolbox-rs #42 point 4).
                    Err(e @ Error::FailedAncestor { .. }) => {
                        tracing::warn!(
                            txid = %req.txid,
                            marker = "failed_ancestor_not_posted",
                            "send_waiting: {e}; not posted"
                        );
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(
                            "send_waiting: rebuild_beef_for_broadcast failed for {}: {e}",
                            req.txid
                        );
                        // Fall back to a stored input BEEF + compact if rebuild fails
                        let tracker = self.get_chain_tracker().await;
                        let tracker = tracker.as_deref();
                        let held = self.held_input_beef(&mut conn, req, &raw_tx, tracker);
                        let Some(mut fallback_beef) = held.await? else {
                            tracing::warn!("send_waiting: no input BEEF of {} reads", req.txid);
                            continue;
                        };
                        if let Err(e2) = super::create_action::compact_stored_beef(
                            &mut conn,
                            Some(self.writer()),
                            &mut fallback_beef,
                            tracker,
                        )
                        .await
                        {
                            tracing::debug!(
                                "send_waiting: compact fallback also failed for {}: {e2}",
                                req.txid
                            );
                        }
                        fallback_beef
                    }
                };

                // Merge the transaction being broadcast into the BEEF
                if let Err(e) = beef.merge_raw_tx(raw_tx.clone(), None) {
                    tracing::warn!(
                        "send_waiting: the stored transaction {} does not merge into its BEEF: {e}",
                        req.txid
                    );
                    continue;
                }

                // Validate BEEF structure before broadcast (diagnostic)
                if let Err(e) = validate_beef_for_broadcast(&beef, &req.txid) {
                    tracing::warn!(
                        "send_waiting: BEEF validation warning for {}: {}",
                        req.txid,
                        e
                    );
                }

                // Last, after every merge, and where the fallback's
                // compaction ended early (BRC-237).
                crate::proof_leaf::unlink_unprovable(&mut beef);
                match beef.to_binary() {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        tracing::warn!(
                            "send_waiting: the BEEF for {} is not writable: {e}",
                            req.txid
                        );
                        continue;
                    }
                }
            };

            // Update status to sending: only a request still waiting. One
            // another write moved since this pass picked it (a retire, a
            // take, a proof) keeps its word and is not posted.
            let waiting = sqlx::query("UPDATE proven_tx_reqs SET status = 'sending', updated_at = ? WHERE proven_tx_req_id = ? AND status IN ('unsent', 'sending')")
                .bind(now)
                .bind(req.proven_tx_req_id)
                .execute(&mut *self.writer_conn().await?)
                .await?
                .rows_affected();
            if waiting == 0 {
                tracing::debug!(
                    txid = %req.txid,
                    "send_waiting: the request moved since this pass picked it; not posted"
                );
                continue;
            }

            // Broadcast via services - returns Vec<PostBeefResult> (one per provider)
            match services
                .post_beef(&beef_bytes, std::slice::from_ref(&req.txid))
                .await
            {
                Ok(results_vec) => {
                    // The instances that took this txid, read per txid as
                    // the door and the wallet's own post read them (an
                    // instance whose answer says success for another txid
                    // took nothing of this one).
                    let takers = super::super::internalize_answer::accepting_instances(
                        &results_vec,
                        &req.txid,
                    );
                    let taken = !takers.is_empty();
                    if taken {
                        // Update to unmined, and record each instance's
                        // take in the same write (a host's own services
                        // record none).
                        // Nothing raised while a competitor's checked proof
                        // stands: the result stays `sending`.
                        let applied = self
                            .promote_taken(&req.txid, &takers, BROADCAST_STATUS_ACCEPTED)
                            .await?;

                        send_with_results
                            .push(self.after_take(req, applied, &results_vec, now).await?);
                    } else {
                        // Check for orphan mempool (parent not propagated — NOT double-spend)
                        let is_orphan_mempool = results_vec
                            .iter()
                            .any(|r| r.txid_results.iter().any(|tr| tr.orphan_mempool));

                        // Check for double spend in any provider's results
                        // (exclude orphan mempool — it's not a double-spend)
                        let is_double_spend = results_vec.iter().any(|r| {
                            r.txid_results
                                .iter()
                                .any(|tr| tr.double_spend && !tr.orphan_mempool)
                        });

                        // Check for definitive rejection (invalid tx, not just service error):
                        // ARC/Arcade 4xx rejection codes and Arcade's fatal statuses
                        // (`is_definitive_rejection`), plus the historical "46x"/"invalid"
                        // status sniff. A hint since 0.7.4 (bsv-stack-lean #66).
                        let is_invalid = results_vec.iter().any(|r| {
                            r.txid_results.iter().any(|tr| {
                                crate::storage::broadcast::is_definitive_rejection(tr)
                                    || (!tr.orphan_mempool
                                        && !tr.service_error
                                        && (tr.status.contains("46")
                                            || tr.status.contains("invalid")))
                            })
                        });

                        let attempts = req.attempts + 1;

                        if is_orphan_mempool && !is_double_spend {
                            // Orphan mempool: parent tx not yet propagated.
                            // Check if the tx is actually known on-chain.
                            let reconciled =
                                super::process_action::reconcile_tx_status_via_services(
                                    &*services, &req.txid,
                                )
                                .await
                                .is_alive();

                            // Not alive or could not look: the hint below, re-asked
                            // on the cadence.
                            if reconciled {
                                // Tx is actually alive on chain: treat as
                                // success, the status source's word recorded.
                                let applied = self
                                    .promote_taken(
                                        &req.txid,
                                        &[BROADCAST_PROVIDER_CHAIN],
                                        BROADCAST_STATUS_SEEN,
                                    )
                                    .await?;
                                tracing::info!(
                                    "send_waiting: tx {} reported as orphan mempool but found alive on chain — treating as success",
                                    req.txid
                                );
                                send_with_results
                                    .push(self.after_take(req, applied, &results_vec, now).await?);
                                continue;
                            }

                            // THE RELEASE RULE (2026-08-29, the LOW run-A double-spend
                            // chain): an orphan-mempool verdict means a broadcaster HOLDS
                            // the bytes — they can mine the moment the parent lands. This
                            // arm used to fail the tx after 6 attempts and BLINDLY restore
                            // its inputs (`spent_by = NULL`), so the next spend of those
                            // inputs double-spent a tx still alive in a peer's orphan
                            // pool. A held tx is never failed here; it stays retryable
                            // (the parent may land any time) and abandonment belongs to a
                            // corroborated, multi-source reconcile — never to a retry
                            // counter.
                            self.record_send_waiting_hint(
                                req,
                                attempts,
                                post_beef_words(&results_vec),
                                now,
                            )
                            .await?;
                            tracing::warn!(
                                "send_waiting: tx {} orphan mempool (attempt {}): stays announced, inputs locked, re-asked on the cadence",
                                req.txid,
                                attempts
                            );
                            send_with_results.push(SendWithResult {
                                txid: req.txid.clone(),
                                status: "sending".to_string(),
                            });
                            continue;
                        }

                        // An acceptance that carries no entry for this
                        // transaction (a bundle accepted with no word about
                        // it) is read as a definitive word is: its own status
                        // once, promoted only where a status source holds it.
                        let unnamed = super::super::internalize_answer::unnamed_success(
                            &results_vec,
                            &req.txid,
                        );
                        if is_double_spend || is_invalid || unnamed {
                            // A definitive word (a 465 and every other
                            // `is_rejection` code, Arcade's REJECTED, a
                            // double spend named or not): a hint
                            // (bsv-stack-lean #66). The status sources are
                            // read once, as before; a transaction they hold
                            // is promoted. Otherwise the word is recorded,
                            // the re-ask scheduled on the cadence and a
                            // named competitor queued for a proof ask; the
                            // transaction, its inputs and its change keep
                            // their word. Until 0.7.4 this took the release
                            // rule to `failed`.
                            if self
                                .promote_if_alive(&*services, &req.txid, TakeRows::HeldAndOpen)
                                .await?
                                .is_alive()
                            {
                                tracing::info!(
                                    "send_waiting: tx {} drew a definitive word but a status source holds it: treating as success",
                                    req.txid
                                );
                                send_with_results
                                    .push(self.after_take(req, true, &results_vec, now).await?);
                                continue;
                            }
                            self.record_send_waiting_hint(
                                req,
                                attempts,
                                post_beef_words(&results_vec),
                                now,
                            )
                            .await?;
                            let competitors: Vec<String> = results_vec
                                .iter()
                                .flat_map(|r| r.txid_results.iter())
                                .filter_map(|tr| tr.competing_txs.clone())
                                .flatten()
                                .collect();
                            self.queue_competitors(&req.txid, &competitors).await?;
                            tracing::warn!(
                                "send_waiting: tx {} drew a definitive word (double_spend={}, attempt {}): a hint; stays announced, re-asked on the cadence",
                                req.txid,
                                is_double_spend,
                                attempts
                            );
                            send_with_results.push(SendWithResult {
                                txid: req.txid.clone(),
                                status: "sending".to_string(),
                            });
                            continue;
                        } else if self.shared_and_alive(&*services, &req.txid).await? {
                            send_with_results
                                .push(self.after_take(req, true, &results_vec, now).await?);
                            continue;
                        } else {
                            // A transient word (a 5xx, a 429, ARC's 400 for a
                            // request it could not read): a hint. Recorded, the
                            // re-ask scheduled, and nothing else moves however
                            // many there have been (bsv-stack-lean #65).
                            self.record_send_waiting_hint(
                                req,
                                attempts,
                                post_beef_words(&results_vec),
                                now,
                            )
                            .await?;
                            tracing::warn!(
                                "send_waiting: tx {} drew no accepting word (attempt {}): stays announced, re-asked on the cadence",
                                req.txid,
                                attempts
                            );
                            send_with_results.push(SendWithResult {
                                txid: req.txid.clone(),
                                status: "sending".to_string(),
                            });
                            continue;
                        }
                    }
                }
                Err(e) => {
                    let attempts = req.attempts + 1;
                    tracing::warn!(
                        "Failed to broadcast tx {} (attempt {}): {}",
                        req.txid,
                        attempts,
                        e
                    );
                    if self.shared_and_alive(&*services, &req.txid).await? {
                        send_with_results.push(self.after_take(req, true, &[], now).await?);
                        continue;
                    }

                    // A fault reaching the broadcasters is no word about the
                    // transaction: recorded, the re-ask scheduled, never a
                    // retire however many there have been (bsv-stack-lean #65).
                    self.record_send_waiting_hint(
                        req,
                        attempts,
                        serde_json::json!([{ "error": e.to_string() }]),
                        now,
                    )
                    .await?;

                    send_with_results.push(SendWithResult {
                        txid: req.txid.clone(),
                        status: "sending".to_string(),
                    });
                }
            }
        }

        Ok(Some(StorageProcessActionResults {
            send_with_results: Some(send_with_results),
            not_delayed_results: None,
            log: (!told.is_empty()).then(|| told.join("\n")),
        }))
    }

    /// A post nobody answered for, of a txid that transactions of more than
    /// one user name: one of them may have been taken where its user came
    /// from, so the status sources are read once, and one that holds it is
    /// its take.
    async fn shared_and_alive(
        &self,
        services: &dyn crate::services::WalletServices,
        txid: &str,
    ) -> Result<bool> {
        let mut conn = self.pool().acquire().await?;
        let shared = is_shared_on(&mut conn, txid).await?;
        drop(conn);
        Ok(shared
            && self
                .promote_if_alive(services, txid, TakeRows::HeldAndOpen)
                .await?
                .is_alive())
    }

    /// The input BEEF `req` is sent with where the store cannot build one: its
    /// own, or, where transactions of more than one user name the txid, one of
    /// theirs. The first that carries every source of `raw_tx` and whose
    /// proofs `tracker` bears out, else the first that reads.
    async fn held_input_beef(
        &self,
        conn: &mut sqlx::SqliteConnection,
        req: &TableProvenTxReq,
        raw_tx: &[u8],
        tracker: Option<&dyn ChainTracker>,
    ) -> Result<Option<Beef>> {
        let mut held: Vec<Vec<u8>> = req.input_beef.clone().into_iter().collect();
        if is_shared_on(&mut *conn, &req.txid).await? {
            held.extend(input_beefs_on(&mut *conn, &req.txid).await?);
        }
        for bytes in held.iter().filter(|beef| carries_inputs(beef, raw_tx)) {
            let mut beef = Beef::from_binary(bytes)?;
            let stands = match tracker {
                Some(tracker) => {
                    let (mode, known) = (BeefVerificationMode::Strict, HashSet::new());
                    let checked = verify_beef_merkle_proofs(&mut beef, tracker, mode, &known);
                    checked.await.is_ok()
                }
                None => true,
            };
            if stands {
                return Ok(Some(beef));
            }
        }
        Ok(held.iter().find_map(|beef| Beef::from_binary(beef).ok()))
    }

    /// `req` holds bytes that are not a transaction, and the store no other
    /// copy: it can never be sent. It ends by the rule of a transaction that
    /// never reached the network (`retire_undeliverable_tx`): one a status
    /// source holds is promoted; otherwise the request reads `invalid`, its
    /// transaction `failed`, and the inputs stay locked for the re-check.
    /// With no status source to ask, or an accepting word on record, nothing
    /// ends and the request is looked at again on the cadence. Answers the
    /// request's result and the line the monitor tells.
    async fn end_unreadable(
        &self,
        services: &dyn crate::services::WalletServices,
        req: &TableProvenTxReq,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(SendWithResult, String)> {
        use super::RetireOutcome;
        let retired = self
            .retire_undeliverable_txid(services, &req.txid, "invalid")
            .await;
        let why = "the stored bytes are not a transaction";
        let (status, line) = match retired {
            Ok(Some(RetireOutcome::Alive)) => {
                let line = format!("{}: {why}; a status source holds it", req.txid);
                return Ok((self.after_take(req, true, &[], now).await?, line));
            }
            Ok(_) => {
                self.note_on_req_history(
                    &req.txid,
                    serde_json::json!({
                        "when": now.to_rfc3339(),
                        "what": "storedBytesNotATransaction",
                    }),
                )
                .await?;
                ("failed", format!("{}: {why}; not sent again", req.txid))
            }
            Err(e @ Error::StoreBusy { .. }) => return Err(e),
            Err(e) => {
                let words = serde_json::json!([{ "error": format!("{why}; {e}") }]);
                self.record_send_waiting_hint(req, req.attempts.saturating_add(1), words, now)
                    .await?;
                ("sending", format!("{}: {why}; {e}", req.txid))
            }
        };
        tracing::error!(
            txid = %req.txid,
            status,
            marker = "stored_bytes_not_a_transaction",
            "send_waiting: {line}"
        );
        Ok((
            SendWithResult {
                txid: req.txid.clone(),
                status: status.to_string(),
            },
            line,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Duration, MonitorStorage, StorageSqlx, WalletStorageWriter};

    #[tokio::test]
    async fn test_send_waiting_transactions_empty() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        // With no unsent transactions, should return None
        let result = storage
            .send_waiting_transactions(Duration::from_secs(0))
            .await
            .unwrap();
        assert!(result.is_none());
    }
}
