use super::{
    commit, parse_input_txids, rebuild_beef_for_broadcast, validate_beef_for_broadcast, Beef,
    Duration, Error, FindProvenTxReqsArgs, ProvenTxReqStatus, Result, SendWithResult,
    StorageProcessActionResults, StorageSqlx, TableProvenTxReq, WalletStorageReader,
};
use bsv_rs::transaction::Transaction;

use crate::services::broadcast_memory::{BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN};
use crate::storage::sqlx::stored_rows::one_more;

use super::super::abort_action::history_has_acceptance;
use super::super::abort_recovery::records_a_post;
use super::super::competitor_proof::TakeRows;
use super::super::post_record::PostStart;
use super::super::recovery_records::carried_whole;
use super::super::unread_bytes::{right_on, stored_on, Stored};
use super::offers::{waiting_after_post, whose_on, Met, WaitingAct};
use super::proof_requests::NOTE_PATH_PROVES_NOTHING;
use crate::proof_leaf::hashes_to;

/// Why a request is not sent, and the `what` of its note: its rows hold no
/// transaction, or only another one's bytes.
const NOT_ONE: (&str, &str) = (
    "the stored bytes are not a transaction",
    "storedBytesNotATransaction",
);
const ANOTHERS: (&str, &str) = (
    "the stored bytes are another transaction's",
    "storedBytesAnotherTransactions",
);

/// How many notes a request's history keeps, the newest.
pub(in crate::storage::sqlx) const REQ_HISTORY_NOTES_KEPT: usize = 32;

/// Each provider's word on one post, as a history note records it.
pub(super) fn post_beef_words(results: &[crate::services::PostBeefResult]) -> serde_json::Value {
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

/// A request's `history` as the JSON object it is. One that is not a JSON
/// object is kept whole under `previous`.
pub(in crate::storage::sqlx) fn history_object(
    history: &str,
) -> serde_json::Map<String, serde_json::Value> {
    match serde_json::from_str::<serde_json::Value>(history) {
        Ok(serde_json::Value::Object(map)) => map,
        _ if history.trim().is_empty() => serde_json::Map::new(),
        _ => {
            let mut map = serde_json::Map::new();
            map.insert("previous".to_string(), serde_json::Value::from(history));
            map
        }
    }
}

/// EACH KIND OF NOTE A RULE READS, asked of one note of the request of a txid.
/// A rule that comes to read another names it here.
const READ_BY_A_RULE: [fn(&serde_json::Value, &str) -> bool; 5] = [
    // A broadcaster took the payment: the guard of the abort and the retire.
    history_has_acceptance,
    // Its bytes were handed to one: the recovery of what it was built on.
    |note, _| records_a_post(note),
    // Its bytes were written as leaving, under the reference's name: the
    // abort's guard, and a reference store that comes to hold the payment.
    |note, _| super::super::post_record::is_submission_started(note),
    // No path proves it: the proof pass says so once.
    |note, _| note["what"] == NOTE_PATH_PROVES_NOTHING,
    // It is not offered over an ended ancestor: the send-waiting pass says so
    // once.
    |note, _| note["what"] == NOTE_NOT_OFFERED,
];

/// The note of a request that waits and is not offered: a transaction it is
/// built on has ended (`ancestor`), and the end left it (`ended_line`).
const NOTE_NOT_OFFERED: &str = "notOfferedOverEnded";

/// The note of a request ended beside its transaction, which had ended.
const NOTE_ENDED_WITH_ITS_TRANSACTION: &str = "endedWithItsTransaction";

/// Cuts `notes`, of the request of `txid`, to [`REQ_HISTORY_NOTES_KEPT`]: the
/// newest, and however old it is the newest of each kind a rule reads
/// ([`READ_BY_A_RULE`]).
pub(in crate::storage::sqlx) fn keep_newest_notes(notes: &mut Vec<serde_json::Value>, txid: &str) {
    let mut excess = notes.len().saturating_sub(REQ_HISTORY_NOTES_KEPT);
    if excess == 0 {
        return;
    }
    let newest = |reads: &fn(&serde_json::Value, &str) -> bool| {
        notes.iter().rposition(|note| reads(note, txid))
    };
    let read = READ_BY_A_RULE.each_ref().map(newest);
    let mut at = 0;
    notes.retain(|_| {
        let stays = excess == 0 || read.contains(&Some(at));
        excess = excess.saturating_sub(usize::from(!stays));
        at = at.saturating_add(1);
        stays
    });
}

/// `history` (of `txid`'s request, `{"notes": [...]}`) with `note` appended, within
/// its bound ([`keep_newest_notes`]).
pub(in crate::storage::sqlx) fn append_req_history_note(
    history: &str,
    txid: &str,
    note: serde_json::Value,
) -> String {
    let mut object = history_object(history);
    let mut notes = match object.remove("notes") {
        Some(serde_json::Value::Array(notes)) => notes,
        _ => Vec::new(),
    };
    notes.push(note);
    keep_newest_notes(&mut notes, txid);
    object.insert("notes".to_string(), serde_json::Value::Array(notes));
    serde_json::Value::Object(object).to_string()
}

/// Private helpers of `MonitorStorage::send_waiting_transactions`.
impl StorageSqlx {
    /// A post drew no accepting word, or never reached a broadcaster: the
    /// words are recorded on the request's history, and one some broadcaster
    /// answered (`met`) counts for its schedule (`services::cadence::next_act`).
    /// The transaction's word, its inputs and its outputs do not move and the
    /// request stays `unsent`. Answers whether the payment has offers left;
    /// one that has none is the caller's to end ([`Self::end_hold`]).
    pub(in crate::storage::sqlx) async fn record_send_waiting_hint(
        &self,
        req: &TableProvenTxReq,
        met: Met,
        words: serde_json::Value,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool> {
        let attempts = req.attempts.saturating_add(1);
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
            return Ok(true);
        };
        let whose = whose_on(&mut tx, &req.txid).await?;
        let after = waiting_after_post(&current, &self.offer_pace()?, whose, met, now);
        let history = append_req_history_note(
            &after.history,
            &req.txid,
            serde_json::json!({
                "when": now.to_rfc3339(),
                "what": "sendWaitingHint",
                "attempts": attempts,
                "words": words,
                "nextReaskMinutes": after.next_minutes,
            }),
        );
        sqlx::query("UPDATE proven_tx_reqs SET status = 'unsent', attempts = ?, history = ?, updated_at = ? WHERE proven_tx_req_id = ?")
            .bind(i64::from(attempts))
            .bind(history)
            // The time of this write, not of the pass: a stamp set back
            // would hide the post's words from a sync made in between.
            .bind(chrono::Utc::now())
            .bind(req.proven_tx_req_id)
            .execute(&mut *tx)
            .await?;
        commit(tx).await?;
        Ok(after.next_minutes.is_some())
    }

    /// [`Self::record_send_waiting_hint`], and the end of the payment's hold
    /// where that was its last offer. The answer for `req` after it.
    async fn after_no_take(
        &self,
        req: &TableProvenTxReq,
        met: Met,
        words: serde_json::Value,
        now: chrono::DateTime<chrono::Utc>,
        services: &dyn crate::services::WalletServices,
        post: &crate::storage::PostInFlight,
    ) -> Result<SendWithResult> {
        let stays = self.record_send_waiting_hint(req, met, words, now).await?;
        // The post's words are written: it is in flight no more, and holds
        // nothing against the end below.
        post.release();
        let word = if stays {
            "sending"
        } else {
            self.end_hold(&req.txid, services).await?
        };
        Ok(SendWithResult {
            txid: req.txid.clone(),
            status: word.to_string(),
        })
    }

    /// The answer for `req` after a take, from what the store holds then:
    /// `unproven` where the take lifted a row (or the txid has none), else
    /// the word of the row it left alone (`failed`, `completed`), `sending`
    /// while one still waits. A take that raised nothing (`applied` false,
    /// a competitor's checked proof standing) or that is a hint beside an
    /// ended row is an attempt on the cadence, as a word short of an
    /// acceptance is, never a re-post at every pass; so is one that leaves a
    /// received payment held (`sending`).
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
        if !applied || word == "failed" || word == "sending" {
            // The end of a hold is the next pass's here: a take was heard.
            self.record_send_waiting_hint(req, Met::Answer, post_beef_words(results), now)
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
    /// history, the next offer by its schedule, and a competitor the word
    /// names queued for a proof ask. The transaction's word, its inputs and
    /// its outputs do not move (bsv-stack-lean #66). A request already past
    /// the post (`unmined`, `completed`, a host's retire) is not touched.
    pub(in crate::storage::sqlx) async fn record_immediate_broadcast_hint(
        &self,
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
        let attempts = one_more(attempts);
        let now = chrono::Utc::now();
        // No broadcaster answered: no word about the payment, and the
        // send-waiting pass tries it at its next run.
        let (history, next) = if outcome == "serviceError" {
            (
                history,
                Some(crate::services::cadence::SEND_WAITING_REASK_FIRST_MINUTES.unsigned_abs()),
            )
        } else {
            let whose = whose_on(&mut tx, txid).await?;
            let after = waiting_after_post(&history, &self.offer_pace()?, whose, Met::Answer, now);
            (after.history, after.next_minutes)
        };
        let history = append_req_history_note(
            &history,
            txid,
            serde_json::json!({
                "when": now.to_rfc3339(),
                "what": "immediateBroadcastHint",
                "outcome": outcome,
                "attempts": attempts,
                "words": words,
                "nextReaskMinutes": next,
            }),
        );
        sqlx::query("UPDATE proven_tx_reqs SET status = 'unsent', attempts = ?, history = ?, updated_at = ? WHERE proven_tx_req_id = ?")
            .bind(attempts)
            .bind(history)
            .bind(now)
            .bind(proven_tx_req_id)
            .execute(&mut *tx)
            .await?;
        commit(tx).await?;
        self.queue_competitors(txid, competitors).await?;
        Ok(())
    }
}

/// The SQL condition "the request `r` reads one of `words`, and its txid has
/// rows, every one of them `failed`".
fn beside_ended(words: &str) -> String {
    format!(
        "r.status IN ({words}) \
         AND EXISTS (SELECT 1 FROM transactions t WHERE t.txid = r.txid) \
         AND NOT EXISTS (SELECT 1 FROM transactions t \
                         WHERE t.txid = r.txid AND t.status <> 'failed')"
    )
}

impl StorageSqlx {
    /// A REQUEST THAT WAITS BESIDE AN ENDED TRANSACTION, as a sync or an older
    /// store leaves it: every row of its txid is `failed`, so nothing sends it
    /// and nothing else would end it. It ends here, `invalid`, with its note.
    /// Answers their txids. Asked by a pass with something to do: one with
    /// nothing due pays nothing.
    async fn end_waiting_beside_ended(&self) -> Result<Vec<String>> {
        let beside = beside_ended("'unsent', 'sending'");
        let mut ended = Vec::new();
        for txid in self.requests_where(&beside).await? {
            if self.end_request_where(&txid, &beside).await? {
                ended.push(txid);
            }
        }
        Ok(ended)
    }

    /// The same of a request that waits for the proof of a received payment
    /// that has ended, which the proof pass would read at every block: the
    /// status sources are asked about it once. One that holds it brings the
    /// payment back whole (`abort_recovery`); else its request ends, and the
    /// unfail task asks about it as about any that ended.
    pub(super) async fn settle_asked_beside_ended_received(&self) -> Result<()> {
        let beside = format!(
            "{} AND NOT EXISTS (SELECT 1 FROM transactions t \
                 WHERE t.txid = r.txid AND t.is_outgoing = 1)",
            beside_ended("'unmined', 'unknown', 'callback', 'unconfirmed'")
        );
        let waiting = self.requests_where(&beside).await?;
        if waiting.is_empty() {
            return Ok(());
        }
        let services = self.get_services()?;
        // One that cannot be settled stops no other.
        let mut fault = None;
        for txid in waiting {
            let heard = self
                .promote_if_alive(&*services, &txid, TakeRows::Held)
                .await;
            let settled = match heard {
                Ok(_) => self.end_request_where(&txid, &beside).await.map(|_| ()),
                Err(e) => Err(e),
            };
            if let Err(e) = settled {
                fault.get_or_insert(e);
            }
        }
        fault.map_or(Ok(()), Err)
    }

    /// The txids of the requests `r` that `condition` holds for.
    async fn requests_where(&self, condition: &str) -> Result<Vec<String>> {
        let read = format!("SELECT r.txid FROM proven_tx_reqs r WHERE {condition}");
        Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(read))
            .fetch_all(self.pool())
            .await?)
    }

    /// Ends `txid`'s request, `invalid` with its note, where `condition` holds
    /// for it still: a take may have raised it meanwhile. Answers whether it
    /// did.
    async fn end_request_where(&self, txid: &str, condition: &str) -> Result<bool> {
        let again =
            format!("SELECT history FROM proven_tx_reqs r WHERE r.txid = ? AND {condition}");
        let mut tx = self.write_tx().await?;
        let history: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(again))
            .bind(txid)
            .fetch_optional(&mut *tx)
            .await?;
        let Some(history) = history else {
            return Ok(false);
        };
        let now = chrono::Utc::now();
        let note = serde_json::json!({
            "when": now.to_rfc3339(),
            "what": NOTE_ENDED_WITH_ITS_TRANSACTION,
        });
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = 'invalid', history = ?, updated_at = ? \
             WHERE txid = ?",
        )
        .bind(append_req_history_note(&history, txid, note))
        .bind(now)
        .bind(txid)
        .execute(&mut *tx)
        .await?;
        commit(tx).await?;
        tracing::warn!(
            txid = %txid,
            marker = "request_ended_with_its_transaction",
            "a request that waited beside an ended transaction is ended"
        );
        Ok(true)
    }

    /// `req` waits and is not offered, `ancestor` having ended: said on its
    /// history and in the log once for each ancestor. It goes on waiting: a
    /// proof settles it, or the status review ends it.
    async fn not_offered_over(&self, req: &TableProvenTxReq, ancestor: &str) -> Result<()> {
        let history = history_object(&req.history);
        let notes = history.get("notes").and_then(|notes| notes.as_array());
        let said = notes
            .into_iter()
            .flatten()
            .any(|note| note["what"] == NOTE_NOT_OFFERED && note["ancestor"] == ancestor);
        if said {
            return Ok(());
        }
        tracing::warn!(
            txid = %req.txid,
            ended = %ancestor,
            marker = "failed_ancestor_not_posted",
            "send_waiting: built on a transaction that has ended; not posted while that one is"
        );
        self.note_on_req_history(
            &req.txid,
            serde_json::json!({
                "when": chrono::Utc::now().to_rfc3339(),
                "what": NOTE_NOT_OFFERED,
                "ancestor": ancestor,
            }),
        )
        .await
    }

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

        let reqs = self.find_proven_tx_reqs(args).await?;

        if reqs.is_empty() {
            return Ok(None);
        }

        // Filter by min_transaction_age
        let cutoff = super::before(
            chrono::Utc::now(),
            chrono::Duration::from_std(min_transaction_age).unwrap_or_default(),
        );
        let reqs: Vec<_> = reqs.into_iter().filter(|r| r.created_at < cutoff).collect();

        // Only the payments due by their schedule, and none while the
        // broadcasters are left alone.
        let now = chrono::Utc::now();
        let mut acts = self.waiting_due(reqs, now).await?;

        if acts.is_empty() {
            return Ok(None);
        }

        let mut send_with_results = Vec::new();
        for txid in self.end_waiting_beside_ended().await? {
            acts.retain(|act| act.txid() != txid);
            send_with_results.push(SendWithResult {
                txid,
                status: "failed".to_string(),
            });
        }

        let services = self.get_services()?;

        tracing::debug!(
            "send_waiting_transactions: broadcasting {} transactions",
            acts.len()
        );

        // Has a broadcaster answered in this pass?
        let mut heard = false;
        // What the monitor tells of this pass beside its results.
        let mut told: Vec<String> = Vec::new();

        for act in &acts {
            let req = match act {
                WaitingAct::Offer(req) => req,
                WaitingAct::EndHold(req) => {
                    let word = self.end_hold(&req.txid, &*services).await?;
                    send_with_results.push(SendWithResult {
                        txid: req.txid.clone(),
                        status: word.to_string(),
                    });
                    continue;
                }
                WaitingAct::ReadStatus(req) => {
                    let alive = self
                        .promote_if_alive(&*services, &req.txid, TakeRows::HeldAndOpen)
                        .await?
                        .is_alive();
                    if alive && !self.held_receipt(&req.txid).await? {
                        send_with_results.push(SendWithResult {
                            txid: req.txid.clone(),
                            status: "unproven".to_string(),
                        });
                    }
                    continue;
                }
            };
            // Its own bytes are sent, from whichever row holds them. Where the
            // rows hold only others it can never be sent, and ends here; where
            // they hold none it waits.
            let in_request = req.raw_tx.clone();
            let held = match in_request.filter(|raw| hashes_to(raw, &req.txid)) {
                Some(own) => Stored::Own(own),
                None => {
                    let mut conn = self.pool().acquire().await?;
                    stored_on(&mut conn, &req.txid, None).await?
                }
            };
            let own = match held {
                Stored::Own(raw_tx) if Transaction::from_binary(&raw_tx).is_ok() => Ok(raw_tx),
                Stored::Anothers => Err(ANOTHERS),
                Stored::Own(_) | Stored::NotOne => Err(NOT_ONE),
                Stored::Nothing => {
                    tracing::warn!("No raw_tx found for txid {}", req.txid);
                    continue;
                }
            };
            let raw_tx = match own {
                Ok(raw_tx) => raw_tx,
                Err(why) => {
                    let (result, line) = self.end_unreadable(&*services, req, why, now).await?;
                    send_with_results.push(result);
                    told.push(line);
                    continue;
                }
            };

            // Rebuild BEEF from current DB state at broadcast time.
            // This matches Go's GetBEEFForTxIDs approach: instead of just upgrading
            // proofs on txs already in the stored BEEF (compact_stored_beef), we walk
            // the full ancestor chain from scratch. This picks up:
            //   - Ancestors that were missing when input_beef was first built
            //   - Merkle proofs that arrived after create_action
            //   - Transactions internalized from other actions
            let (beef_bytes, carried) = {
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
                    Err(Error::FailedAncestor { txid }) => {
                        drop(conn);
                        self.not_offered_over(req, &txid).await?;
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(
                            "send_waiting: rebuild_beef_for_broadcast failed for {}: {e}",
                            req.txid
                        );
                        // Fall back to stored input_beef + compact if rebuild fails
                        if let Some(ref input_beef) = req.input_beef {
                            match Beef::from_binary(input_beef) {
                                Ok(mut fallback_beef) => {
                                    let tracker = self.get_chain_tracker().await;
                                    if let Err(e2) = super::create_action::compact_stored_beef(
                                        &mut conn,
                                        Some(self.writer()),
                                        &mut fallback_beef,
                                        tracker.as_deref(),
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
                                Err(e2) => {
                                    tracing::warn!(
                                        "send_waiting: fallback parse also failed for {}: {e2}",
                                        req.txid
                                    );
                                    continue;
                                }
                            }
                        } else {
                            continue;
                        }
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
                    Ok(bytes) => (bytes, carried_whole(&beef)),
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
            // In flight from before the start is written until this
            // request's words and statuses are (`post_record.rs`).
            let in_flight = self.in_flight(&carried);
            let own = in_flight.own();
            let mut tx = self.write_tx().await?;
            let waiting: Option<String> = sqlx::query_scalar(
                "SELECT history FROM proven_tx_reqs \
                 WHERE proven_tx_req_id = ? AND status IN ('unsent', 'sending')",
            )
            .bind(req.proven_tx_req_id)
            .fetch_optional(&mut *tx)
            .await?;
            let start = match &waiting {
                None => None,
                Some(history) => {
                    let of = std::slice::from_ref(&req.txid);
                    let start = self.start_post_on(&mut tx, own, of, &carried).await?;
                    Some((start, history))
                }
            };
            if let Some((PostStart::Started(mark), history)) = start {
                // One write of the row: its status and the start's mark.
                sqlx::query(
                    "UPDATE proven_tx_reqs SET status = 'sending', updated_at = ?, \
                     history = coalesce(?, history) WHERE proven_tx_req_id = ?",
                )
                .bind(chrono::Utc::now())
                .bind(mark.on(&req.txid, history))
                .bind(req.proven_tx_req_id)
                .execute(&mut *tx)
                .await?;
                if req.raw_tx.as_deref() != Some(raw_tx.as_slice()) {
                    right_on(&mut tx, &req.txid, &raw_tx).await?;
                }
                commit(tx).await?;
            } else if let Some((PostStart::Refused(ended), _)) = start {
                // No start is written.
                drop(tx);
                // Its own row has ended: the caller hears that word, and the
                // next pass ends its request.
                if ended.eq_ignore_ascii_case(&req.txid) {
                    send_with_results.push(SendWithResult {
                        txid: req.txid.clone(),
                        status: "failed".to_string(),
                    });
                } else {
                    self.not_offered_over(req, &ended).await?;
                }
                continue;
            } else {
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
                    // What each broadcaster answered of it (`post_record.rs`).
                    self.record_post_answers(own, &req.txid, &results_vec).await;
                    let was_answered =
                        super::super::internalize_answer::answered(&results_vec, &req.txid);
                    if was_answered && !heard {
                        self.broadcasters_answered().await?;
                        heard = true;
                    }
                    let met = Met::of(was_answered, heard);
                    // The instances that took this txid, read per txid as
                    // the door and the wallet's own post read them (an
                    // instance whose answer says success for another txid
                    // took nothing of this one).
                    let takers =
                        super::super::internalize_answer::takes_of(&results_vec, &req.txid);
                    let taken = !takers.is_empty();
                    if taken {
                        // Update to unmined, and record each instance's
                        // take in the same write (a host's own services
                        // record none).
                        // Nothing raised while a competitor's checked proof
                        // stands: the result stays `sending`.
                        let applied = self.promote_taken(&req.txid, &takers).await?;

                        let mut answer = self.after_take(req, applied, &results_vec, now).await?;
                        // A received payment held on a broadcaster's receipt
                        // of its bytes: its status is read once.
                        if applied
                            && answer.status == "sending"
                            && self
                                .promote_if_alive(&*services, &req.txid, TakeRows::HeldAndOpen)
                                .await?
                                .is_alive()
                            && !self.held_receipt(&req.txid).await?
                        {
                            answer.status = "unproven".to_string();
                        }
                        send_with_results.push(answer);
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

                        let attempts = req.attempts.saturating_add(1);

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
                                        &[(BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN)],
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
                            let answer = self
                                .after_no_take(
                                    req,
                                    Met::of(was_answered, true),
                                    post_beef_words(&results_vec),
                                    now,
                                    &*services,
                                    &in_flight,
                                )
                                .await?;
                            tracing::warn!(
                                "send_waiting: tx {} orphan mempool (attempt {}): stays announced, inputs locked, re-asked on the cadence",
                                req.txid,
                                attempts
                            );
                            send_with_results.push(answer);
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
                            let answer = self
                                .after_no_take(
                                    req,
                                    // A word about another transaction of
                                    // the bundle is an answer, not one for
                                    // this payment.
                                    Met::of(was_answered, true),
                                    post_beef_words(&results_vec),
                                    now,
                                    &*services,
                                    &in_flight,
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
                            send_with_results.push(answer);
                            continue;
                        } else {
                            // A transient word (a 5xx, a 429, ARC's 400 for a
                            // request it could not read): recorded, and nothing
                            // else moves however many there have been. With
                            // another payment answered in this pass the silence
                            // is about this one, which waits again, uncounted;
                            // else the broadcasters are left alone
                            // and the pass ends.
                            let answer = self
                                .after_no_take(
                                    req,
                                    met,
                                    post_beef_words(&results_vec),
                                    now,
                                    &*services,
                                    &in_flight,
                                )
                                .await?;
                            tracing::warn!(
                                "send_waiting: tx {} drew no accepting word (attempt {}): stays announced, re-asked on the cadence",
                                req.txid,
                                attempts
                            );
                            send_with_results.push(answer);
                            if !heard {
                                self.broadcasters_were_silent(now).await?;
                                break;
                            }
                        }
                    }
                }
                Err(e) => {
                    let attempts = req.attempts.saturating_add(1);
                    tracing::warn!(
                        "Failed to broadcast tx {} (attempt {}): {}",
                        req.txid,
                        attempts,
                        e
                    );

                    // A fault reaching the broadcasters is no word about the
                    // transaction: recorded, never a retire however many
                    // there have been (bsv-stack-lean #65).
                    let answer = self
                        .after_no_take(
                            req,
                            Met::of(false, heard),
                            serde_json::json!([{ "error": e.to_string() }]),
                            now,
                            &*services,
                            &in_flight,
                        )
                        .await?;

                    send_with_results.push(answer);
                    if !heard {
                        self.broadcasters_were_silent(now).await?;
                        break;
                    }
                }
            }
        }

        Ok(Some(StorageProcessActionResults {
            send_with_results: Some(send_with_results),
            not_delayed_results: None,
            log: (!told.is_empty()).then(|| told.join("\n")),
            input_beef: None,
        }))
    }

    /// `req`'s rows hold bytes that are not its transaction's (`why`), and the
    /// store no other copy: it can never be sent. It ends by the rule of a transaction that
    /// never reached the network (`retire_undeliverable_tx`): one a status
    /// source holds is promoted; otherwise the request reads `invalid`, its
    /// transaction `failed`, and the inputs stay locked for the re-check.
    /// With no status source to ask, or an accepting word on record, nothing
    /// ends and the request is looked at again after its wait. Answers the
    /// request's result and the line the monitor tells.
    async fn end_unreadable(
        &self,
        services: &dyn crate::services::WalletServices,
        req: &TableProvenTxReq,
        (why, note): (&str, &str),
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(SendWithResult, String)> {
        use super::RetireOutcome;
        let retired = self
            .retire_undeliverable_txid(services, &req.txid, "invalid")
            .await;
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
                        "what": note,
                    }),
                )
                .await?;
                ("failed", format!("{}: {why}; not sent again", req.txid))
            }
            Err(e @ Error::StoreBusy { .. }) => return Err(e),
            Err(e) => {
                let words = serde_json::json!([{ "error": format!("{why}; {e}") }]);
                // Nothing was posted, so no broadcaster answered: it waits
                // again and its count stays.
                self.record_send_waiting_hint(req, Met::SilenceBesideAnswers, words, now)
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

    /// A history's bound takes the oldest notes, and never the newest of a
    /// kind that a rule reads.
    #[test]
    fn a_note_a_rule_reads_is_kept_however_many_follow() {
        use super::{history_has_acceptance, keep_newest_notes, records_a_post};
        use serde_json::json;
        let plain = |n: i64| json!({ "what": "competitorsQueued", "n": n });
        let took = |txid: &str| json!({ "what": "processActionPost", "words": [{ "txid_results": [{ "txid": txid, "status": "success" }] }] });
        let read = [
            took("ours"),
            json!({ "what": "doorPost" }),
            json!({ "what": "pathProvesNothing" }),
        ];
        for note in read {
            let mut notes = vec![
                note.clone(),
                took("another"),
                json!({ "what": "doorPost", "user": 2 }),
            ];
            if note["what"] == "doorPost" {
                notes.truncate(1);
            }
            for n in 0..100 {
                notes.push(plain(n));
                keep_newest_notes(&mut notes, "ours");
                assert!(notes.len() <= 32);
            }
            assert!(notes.contains(&note), "{note} went");
            assert!(notes.iter().any(records_a_post) || note["what"] != "doorPost");
            assert_eq!(notes[31], plain(99));
        }
        // Another's take is no take, and is cut as any note is.
        let mut notes = vec![took("another")];
        notes.extend((0..40).map(plain));
        notes.push(json!({ "what": "doorPost" }));
        keep_newest_notes(&mut notes, "ours");
        assert!(!notes
            .iter()
            .any(|note| history_has_acceptance(note, "another")));
        assert_eq!(notes.len(), 32);
    }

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
