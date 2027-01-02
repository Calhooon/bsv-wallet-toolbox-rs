use super::WriteOne;
use super::{
    FindProvenTxReqsArgs, ProofIngestOutcome, ProvenTxReqStatus, Result, StorageSqlx, UtxoVerdict,
    WalletServices, WalletStorageReader,
};
use crate::error::Error;
use crate::services::cadence::STRANGER_SPEND_LOOKUP_PACE;
use crate::services::GetMerklePathResult;
use crate::storage::sqlx::kept_script::KeptScripts;
use crate::storage::sqlx::stored_rows::{
    self, get, one_more_attempt, output_txid, readable, Unreadable,
};
use crate::storage::sqlx::stored_spenders::{
    drop_withheld, parse_withheld, record_withheld_of, renew_withheld, withheld_to_try,
    ClosedOutput, Opening, StoredSpenders,
};

/// A REQUEST THE UNFAIL PASS ASKS ABOUT: the one definition, by its word and
/// its transaction's, as the SQL condition on a row of `proven_tx_reqs`
/// aliased `r`. The pass selects by it, adding its own clock, order and count
/// (`recover_false_failures`); the purge leaves every row it holds for, however
/// old (`last_copy::ENDED_REQUESTS`). A `doubleSpend` request counts
/// whatever its transaction reads, or with none: the write that fails the
/// transaction may have been missed.
macro_rules! asked_about_by_unfail {
    () => {
        "(r.status = 'doubleSpend' OR (r.status = 'invalid' AND EXISTS \
           (SELECT 1 FROM transactions f WHERE f.txid = r.txid AND f.status = 'failed')))"
    };
}
pub(super) use asked_about_by_unfail;

/// How long a broadcast-memory row counts as another source holding a
/// transaction one broadcaster refused (Calgooon/zanaadu-v2#357).
const MEMORY_EVIDENCE_MAX_AGE_SECS: i64 = 2 * 60 * 60;

/// The most locked inputs one pass re-checks, of those due.
const LOCKED_INPUTS_PER_PASS: usize = 20;

/// A request as the pass read it ahead of its asks: its word and its stamp.
struct Asked<'a> {
    req_id: i64,
    txid: &'a str,
    word: &'a str,
    stamp: String,
}

/// The condition that the request of an [`Asked`] still reads as it did when
/// the pass asked: its id, its word, its stamp, and still one the pass asks
/// about. It is part of the write, so nothing is written between the two.
macro_rules! still_as_asked {
    () => {
        concat!(
            " WHERE r.proven_tx_req_id = ? AND r.status = ? \
               AND julianday(r.updated_at) = julianday(?) \
               AND (r.status = 'unfail' OR ",
            asked_about_by_unfail!(),
            ")"
        )
    };
}

/// The request was asked about at `now` and stays as it is: one more attempt,
/// by which its next turn comes (`recover_false_failures`). `false`, and said:
/// it was written while the services answered, and has what that write gave it.
async fn restamp_on(
    conn: &mut sqlx::SqliteConnection,
    asked: &Asked<'_>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<bool> {
    let stamped = sqlx::query(concat!(
        "UPDATE proven_tx_reqs AS r SET ",
        one_more_attempt!(),
        ", updated_at = ?",
        still_as_asked!()
    ))
    .bind(now)
    .bind(asked.req_id)
    .bind(asked.word)
    .bind(&asked.stamp)
    .execute(conn)
    .await?
    .rows_affected()
        == 1;
    if !stamped {
        asked.say_changed();
    }
    Ok(stamped)
}

impl Asked<'_> {
    fn say_changed(&self) {
        tracing::warn!(
            txid = %self.txid,
            asked = %self.word,
            marker = "request_changed_while_asked",
            "un_fail: the request changed while the services were asked about it: it is not stamped"
        );
    }
}

/// Private helpers for the `MonitorStorage::un_fail` recovery path.
impl StorageSqlx {
    /// THE FINAL-VERSUS-TRANSIENT RULE for one broadcaster's refusal
    /// (Calgooon/zanaadu-v2#357), the memory half: the broadcast memory's
    /// evidence that a source other than `refusing` holds `txid`. Another
    /// broadcaster's `seen` / `mined` row or the network's / chain's
    /// `seen` / `mined` row always counts; another broadcaster's bare
    /// `accepted` row counts only when `accepted_counts` (a plain REJECTED:
    /// the transaction is valid to a broadcaster that took it). A conflict
    /// verdict passes `false`: two broadcasters can each take one side of a
    /// double spend, so only the network's word overrules it.
    pub(super) async fn memory_holds(
        &self,
        txid: &str,
        refusing: Option<&str>,
        accepted_counts: bool,
    ) -> Option<String> {
        use crate::services::broadcast_memory::{is_global_provider, BroadcastStatus};
        use crate::storage::sent::memory_name;
        use crate::storage::sqlx::held_receipts::REPLACED_BLOCK;
        let refusing = refusing.map(memory_name);
        let records = match self
            .broadcast_records(None, std::slice::from_ref(&txid.to_string()))
            .await
        {
            Ok(records) => records,
            Err(e) => {
                tracing::debug!(txid = %txid, error = %e, "broadcast memory unreadable: no memory evidence");
                return None;
            }
        };
        // A memory row is evidence only while fresh: a SEEN from hours ago
        // says nothing about a mempool that has since evicted the
        // transaction, and an unbounded row would hold an evicted
        // transaction (and its inputs) forever. Past the window only the
        // live read below decides. That a block which left the chain held it
        // is no word of now.
        let fresh_after = super::before(
            chrono::Utc::now(),
            chrono::Duration::seconds(MEMORY_EVIDENCE_MAX_AGE_SECS),
        );
        records.into_iter().find_map(|r| {
            if Some(r.provider.as_str()) == refusing
                || r.provider == REPLACED_BLOCK
                || r.seen_at < fresh_after
            {
                return None;
            }
            let status = r.ladder_status()?;
            let counts = status.is_network_evidence()
                || (accepted_counts
                    && status == BroadcastStatus::Accepted
                    && !is_global_provider(&r.provider));
            counts.then(|| format!("{} {}", r.provider, status.as_str()))
        })
    }

    /// The rule's live half: whether the network holds `txid` by any source
    /// but `refusing`, asked now. `ask_status`: the status sources
    /// (`get_status_for_txids`, a `known` / `mined` answer under its merge
    /// rule). Always: every broadcaster's own status read
    /// (`get_broadcaster_statuses`, `seen` / `mined` only; a broadcaster's
    /// "accepted" is not the network's word). `ask_proof`: a merkle path,
    /// which `Services` serves only after the chain tracker accepted its
    /// root. A source that cannot answer is no evidence either way.
    ///
    /// The path read here speaks of a TXID alone and makes nothing proven:
    /// it lifts a failed row to `unproven` (a take), no proof row is
    /// written. A proof row comes only through the funnel
    /// (`store_validated_proof_on`), which binds the bytes
    /// (`crate::proof_leaf`).
    pub(super) async fn network_holds(
        services: &dyn WalletServices,
        txid: &str,
        refusing: Option<&str>,
        ask_status: bool,
        ask_proof: bool,
    ) -> Option<String> {
        let txids = [txid.to_string()];
        if ask_status {
            if let Ok(result) = services.get_status_for_txids(&txids, false).await {
                if let Some(detail) = result
                    .results
                    .iter()
                    .find(|d| d.txid == txid && (d.status == "known" || d.status == "mined"))
                {
                    return Some(format!("status sources {}", detail.status));
                }
            }
        }
        for (provider, status) in services.get_broadcaster_statuses(txid).await {
            if Some(provider.as_str()) != refusing && status.is_network_evidence() {
                return Some(format!("{} {}", provider, status.as_str()));
            }
        }
        if ask_proof {
            if let Ok(result) = services.get_merkle_path(txid, false).await {
                if result.merkle_path.is_some() {
                    return Some("a merkle path the chain tracker accepted".to_string());
                }
            }
        }
        None
    }

    /// Restore a false-failed transaction whose chain evidence says it is
    /// known/mined: req → 'unmined' (attempts 0, so
    /// `synchronize_transaction_statuses` re-polls it and completes it with
    /// a proof), tx → 'unproven', the tx's consumed inputs re-marked spent
    /// (they were released when the tx was wrongly failed), and each created
    /// output left closed recorded as withheld, all in one write; the pass
    /// tries the recorded outputs after its recoveries
    /// (`return_closed_coins`).
    /// Shared by the Phase A canary and Phase B explicit-'unfail' requests.
    /// `false`: the take is not applied, and the request is stamped as asked
    /// about. One written while the services answered is not stamped and keeps
    /// its attempts; the take is judged of it all the same, by what the store
    /// then holds: that the network has the transaction is as true of it.
    async fn recover_false_failed_req(&self, asked: &Asked<'_>) -> Result<bool> {
        let txid = asked.txid;
        // The chain evidence that recovered it, through the one write that
        // applies a take (`competitor_proof::apply_take_on`, the rows rule
        // that lifts `failed`; 'completed' rows never move backward), the
        // attempts reset in the same write. Nothing raised while a
        // competitor's checked proof stands.
        let check = self.competitor_check(txid, None).await?;
        let mut tx = self.write_tx().await?;
        // The time of this write, not of the pass.
        let now = chrono::Utc::now();
        // The stamp goes with the take's note where the take is not applied,
        // or the pass would ask about it first at every turn and never reach
        // the ones behind it.
        let as_asked = restamp_on(&mut tx, asked, now).await?;
        let applied = super::super::competitor_proof::apply_take_on(
            &mut tx,
            &check,
            &[(
                crate::services::broadcast_memory::BROADCAST_PROVIDER_CHAIN,
                crate::services::broadcast_memory::BROADCAST_STATUS_SEEN,
            )],
            super::super::competitor_proof::TakeRows::LiftFailed,
            now,
        )
        .await?;
        if !applied.applied() {
            super::commit(tx).await?;
            return Ok(false);
        }
        if as_asked {
            sqlx::query(
                "UPDATE proven_tx_reqs SET attempts = 0, updated_at = ? WHERE proven_tx_req_id = ?",
            )
            .bind(now)
            .bind(asked.req_id)
            .execute(&mut *tx)
            .await?;
        }
        // Every output this write leaves closed with no spender on its row
        // is recorded in it, so a pass that ends here (the store busy, no
        // provider answering, the process stopped) leaves the question to
        // the next one, as one that has tried its twenty does. A row the
        // take left `failed` (evidence on record against it,
        // `abort_recovery`) keeps its outputs closed, unrecorded.
        record_withheld_of(&mut tx, txid, now).await?;
        super::commit(tx).await?;

        tracing::info!("un_fail: restored transaction {}", txid);
        Ok(true)
    }

    /// Whether `txid` is one that a coin it spends, marked spent on chain with
    /// nobody named, keeps from every word (`word_scope`): then its own proof
    /// is asked for in the place of a word.
    async fn only_its_proof_tells(&self, txid: &str) -> Result<bool> {
        let mut conn = self.pool().acquire().await?;
        super::super::word_scope::only_its_proof_tells_on(&mut conn, txid).await
    }

    /// Hands the path found of `txid` to the store, which checks it and
    /// completes the transaction. `false`: none was found, or none is taken.
    async fn completes_on(&self, txid: &str, found: &GetMerklePathResult) -> Result<bool> {
        let (Some(path), Some(header)) = (&found.merkle_path, &found.header) else {
            return Ok(false);
        };
        let Ok(path) = hex::decode(path) else {
            return Ok(false);
        };
        let kept = self
            .ingest_merkle_proof(txid, &path, header.height, &header.hash, None)
            .await?;
        let completed = matches!(kept, ProofIngestOutcome::Ingested(_));
        if completed {
            tracing::warn!(
                txid = %txid,
                marker = "completed_on_its_own_spend",
                "un_fail: a coin marked spent on chain is spent by the transaction itself: its proof completes it"
            );
        }
        Ok(completed)
    }

    /// The outputs withheld (`stored_spenders::WITHHELD_EVENT` records),
    /// tried, one call a pass: at most `WITHHELD_PER_PASS`, the longest
    /// untried leading. An output opens, and its record goes in the same
    /// write, when a provider answers it unspent, its row records no spender and no transaction this store
    /// holds that is not failed spends it by its bytes, with none unread
    /// (`stored_spenders`, `open_if_unspent_here`): a provider's unspent is a word
    /// about the chain it sees, not about a spend this wallet made that is
    /// not mined or not yet seen there. A record is dropped, its output left
    /// as it is, once the output is spendable, records a spender, is gone or
    /// belongs to a failed transaction, once a `completed` transaction the
    /// store holds spends it, or once a provider answers it spent with proof
    /// (`UtxoVerdict::Spent`); it is renewed while any other spender or an
    /// unread row is held (`keep_withheld`), or the provider answers a hint (`SpentHint`) or nothing. No
    /// purge deletes a record (`purge_data` and `cleanup_monitor_events`
    /// leave the event out), so a record ends only so, and an error here (a
    /// store busy) leaves it for the next pass. The store's reads come
    /// before the provider: one is asked only when the store holds no
    /// spender and no unread row, `STRANGER_SPEND_LOOKUP_PACE` after the ask before
    /// it. A record whose output's row cannot be read is kept, the row noted in
    /// `left`. Answers whether a provider was asked.
    async fn try_withheld_outputs(
        &self,
        services: &dyn WalletServices,
        records: &[(i64, String)],
        now: chrono::DateTime<chrono::Utc>,
        left: &mut Unreadable,
    ) -> Result<bool> {
        let mut asked = false;
        let mut scripts = KeptScripts::default();
        for (event_id, details) in records {
            let Some(output_id) = parse_withheld(details) else {
                self.drop_withheld(*event_id).await?;
                continue;
            };
            let row = sqlx::query(concat!(
                "SELECT o.output_id, ",
                output_txid!(),
                " AS txid, o.vout, o.locking_script, o.spendable, o.spent_by, t.status \
                 FROM outputs o LEFT JOIN transactions t ON t.transaction_id = o.transaction_id \
                 WHERE o.output_id = ?"
            ))
            .bind(output_id)
            .fetch_optional(self.pool())
            .await?;
            let Some(row) = row else {
                self.drop_withheld(*event_id).await?;
                continue;
            };
            let read = stored_rows::vout(&row).and_then(|vout| {
                let txid: Option<String> = get(&row, "txid")?;
                let spent_by: Option<i64> = get(&row, "spent_by")?;
                let status: Option<String> = get(&row, "status")?;
                let status = status.ok_or_else(|| {
                    Error::StorageError(format!(
                        "the row of output {output_id} cannot be read: it names no transaction held"
                    ))
                })?;
                let script: Option<Vec<u8>> = get(&row, "locking_script")?;
                let spendable: bool = get(&row, "spendable")?;
                Ok((vout, txid, spendable, spent_by, status, script))
            });
            // Asked of nobody and not opened; tried again in its turn.
            let Some((vout, txid, spendable, spent_by, status, script)) = left.or_left(read)?
            else {
                self.renew_withheld(*event_id, now).await?;
                continue;
            };
            let Some(txid) = txid.filter(|t| !t.is_empty()) else {
                self.drop_withheld(*event_id).await?;
                continue;
            };
            if spendable || spent_by.is_some() || status == "failed" {
                self.drop_withheld(*event_id).await?;
                continue;
            }
            let output = ClosedOutput {
                output_id,
                txid: &txid,
                vout,
                spent_by: None,
            };
            let held = left.or_left(self.stored_spenders_of(&output).await)?;
            let Some(held) = held else {
                self.renew_withheld(*event_id, now).await?;
                continue;
            };
            if !held.none_held() {
                self.keep_withheld(*event_id, &output, &held, now).await?;
                continue;
            }
            let script = self
                .script_to_ask_with(&mut scripts, output_id, script)
                .await?;
            let Some(script) = script else {
                self.renew_withheld(*event_id, now).await?;
                continue;
            };
            if asked {
                tokio::time::sleep(STRANGER_SPEND_LOOKUP_PACE).await;
            }
            asked = true;
            match services.is_utxo(&txid, vout, &script).await {
                UtxoVerdict::UnspentHint => {
                    match self.open_if_unspent_here(&output, Some(*event_id)).await? {
                        // The record went in the opening's write.
                        Opening::Opened | Opening::NotClosed => {}
                        Opening::Held(held) => {
                            self.keep_withheld(*event_id, &output, &held, now).await?
                        }
                    }
                }
                // Only a proven spend ends the record. A hint (a transaction
                // the explorers have not indexed yet answers so) is never
                // written as a spend and is asked again, as no answer is.
                UtxoVerdict::Spent => self.drop_withheld(*event_id).await?,
                UtxoVerdict::SpentHint | UtxoVerdict::Unknown => {
                    self.renew_withheld(*event_id, now).await?
                }
            }
        }
        Ok(asked)
    }

    /// A withheld output the store holds a spender of, or an unread row
    /// that could hide one: its record is renewed, so the output is tried
    /// again and comes back if that spender fails (no row names the spender,
    /// so its failing gives back nothing by itself). A `completed` spender
    /// is recorded on the output's row (`record_completed_spender`) and the
    /// record dropped.
    async fn keep_withheld(
        &self,
        event_id: i64,
        output: &ClosedOutput<'_>,
        held: &StoredSpenders,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        if held.spenders.iter().any(|s| s.status == "completed") {
            self.record_completed_spender(output, &held.spenders, now)
                .await?;
            return self.drop_withheld(event_id).await;
        }
        self.renew_withheld(event_id, now).await
    }

    /// `drop_withheld` in a write of its own.
    async fn drop_withheld(&self, event_id: i64) -> Result<()> {
        let mut tx = self.write_tx().await?;
        drop_withheld(&mut tx, event_id).await?;
        super::commit(tx).await
    }

    /// `renew_withheld` in a write of its own.
    async fn renew_withheld(
        &self,
        event_id: i64,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        let mut tx = self.write_tx().await?;
        renew_withheld(&mut tx, event_id, now).await?;
        super::commit(tx).await
    }

    /// Backoff re-stamp for a canary candidate with no chain evidence:
    /// attempts+1 and a fresh updated_at, no status change.
    async fn restamp_false_fail_candidate(
        &self,
        asked: &Asked<'_>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        let mut tx = self.write_tx().await?;
        restamp_on(&mut tx, asked, now).await?;
        super::commit(tx).await
    }
}

impl StorageSqlx {
    /// One pass of the unfail task: the transactions failed on a false word
    /// are recovered, the payments whose bytes cannot be read are asked for,
    /// then the closed coins are asked about. An error in one leaves the
    /// others their turn. Without `recheck` the locked inputs are left out:
    /// not read, not asked about, not changed.
    pub(super) async fn un_fail_impl(&self, recheck: bool) -> Result<()> {
        let now = chrono::Utc::now();
        let recovered = self.recover_false_failures(now).await;
        let read = self.see_to_unreadable(now).await;
        let returned = self.return_closed_coins(now, recheck).await;
        recovered.and(read).and(returned)
    }

    /// A pass's asks about closed coins, all of them: at most
    /// `WITHHELD_PER_PASS` withheld outputs, those this pass recorded
    /// included, `STRANGER_SPEND_LOOKUP_PACE` apart, then at most
    /// `LOCKED_INPUTS_PER_PASS` locked inputs due by their own
    /// back-off, at the re-check's pace (`locked_inputs`), where `recheck`
    /// asks for them. An error in one
    /// leaves the other its turn. A store with no services set has no one to
    /// ask, an error only where an output waits.
    async fn return_closed_coins(
        &self,
        now: chrono::DateTime<chrono::Utc>,
        recheck: bool,
    ) -> Result<()> {
        let withheld = withheld_to_try(self.pool()).await?;
        let services = match self.get_services() {
            Ok(services) => services,
            Err(_) if withheld.is_empty() => return Ok(()),
            Err(e) => return Err(e),
        };
        let mut left = Unreadable::default();
        let tried = self
            .try_withheld_outputs(services.as_ref(), &withheld, now, &mut left)
            .await;
        left.warn();
        if !recheck {
            return tried.map(|_| ());
        }
        if !matches!(tried, Ok(false)) {
            tokio::time::sleep(STRANGER_SPEND_LOOKUP_PACE).await;
        }
        let rechecked = self
            .recheck_locked_inputs(services.as_ref(), LOCKED_INPUTS_PER_PASS, true)
            .await;
        tried.and(rechecked).map(|_| ())
    }

    async fn recover_false_failures(&self, now: chrono::DateTime<chrono::Utc>) -> Result<()> {
        // ---- Phase A: auto-unfail canary (the producer) ----
        //
        // Canary invariant: `failed` means never-on-chain. Every failed
        // transaction with an 'invalid'/'doubleSpend' req is periodically
        // re-verified against the chain, UNBOUNDED — a tx the network still
        // reports known/mined must never stop being re-checked. Backoff:
        // hourly for the first 24 checks, daily after (attempts counts
        // canary re-stamps) — bounded provider load without ever abandoning
        // a row.
        //
        // Without this sweep the explicit-'unfail' consumer below is dead
        // code: every demotion path writes 'invalid'/'doubleSpend', never
        // 'unfail', so a false-fail (a broadcast reject during an index
        // disagreement window — the 2026-07-28 btc-relay fuel-coin
        // incident) stayed `failed` forever while mined on-chain.
        // Production reference: rust-wallet-infra monitor auto-unfail
        // canary; TS TaskReviewDoubleSpends covers only the doubleSpend
        // half of this.
        //
        // julianday() on BOTH sides of the time compares: updated_at holds
        // RFC3339 'T' stamps (sqlx chrono) but CURRENT_TIMESTAMP defaults
        // write space-format — a raw string compare silently breaks the
        // backoff windows.
        //
        // Which requests: `asked_about_by_unfail`, which the purge reads too.
        let candidates = sqlx::query(concat!(
            "SELECT r.proven_tx_req_id, r.txid, r.status, CAST(r.updated_at AS TEXT) AS stamp \
             FROM proven_tx_reqs r \
             WHERE ",
            asked_about_by_unfail!(),
            "  AND julianday(r.updated_at) < julianday(?) \
               AND (r.attempts < 24 OR julianday(r.updated_at) < julianday(?)) \
             ORDER BY r.updated_at ASC \
             LIMIT 20",
        ))
        .bind(super::before(now, chrono::Duration::hours(1)))
        .bind(super::before(now, chrono::Duration::days(1)))
        .fetch_all(self.pool())
        .await?;

        // Both phases are chain-evidence driven; with no work, don't
        // require services to be configured (parity with the pre-canary
        // no-op path).
        let unfail_reqs = self
            .find_proven_tx_reqs(FindProvenTxReqsArgs {
                status: Some(vec![ProvenTxReqStatus::Unfail]),
                ..Default::default()
            })
            .await?;
        if candidates.is_empty() && unfail_reqs.is_empty() {
            return Ok(());
        }
        let services = self.get_services()?;

        let candidates: Vec<(i64, String, String, String)> = readable(&candidates, |row| {
            Ok((
                get(row, "proven_tx_req_id")?,
                get(row, "txid")?,
                get(row, "status")?,
                get(row, "stamp")?,
            ))
        })?;
        for (req_id, txid, word, stamp) in candidates {
            if txid.is_empty() {
                continue;
            }
            let asked = Asked {
                req_id,
                txid: &txid,
                word: &word,
                stamp,
            };
            if self.only_its_proof_tells(&txid).await? {
                let completed = match services.get_merkle_path(&txid, false).await {
                    Ok(found) => self.completes_on(&txid, &found).await?,
                    Err(_) => false,
                };
                if !completed {
                    self.restamp_false_fail_candidate(&asked, now).await?;
                }
                continue;
            }
            // EVERY status source, not only the one that refused it
            // (Calgooon/zanaadu-v2#357): the status sources first, then each
            // broadcaster's own status read and a tracker-checked merkle
            // path. A failed transaction is usually failed on ONE
            // broadcaster's word; the one that accepted it is the likeliest
            // to know better.
            let status_word = match services
                .get_status_for_txids(std::slice::from_ref(&txid), false)
                .await
            {
                Ok(result) => result
                    .results
                    .iter()
                    .find(|d| d.txid == txid && (d.status == "known" || d.status == "mined"))
                    .map(|d| format!("status sources {}", d.status)),
                // Provider error: no evidence from these sources.
                Err(_) => None,
            };
            let evidence = match status_word {
                Some(word) => Some(word),
                None => Self::network_holds(services.as_ref(), &txid, None, false, true).await,
            };
            match evidence {
                Some(evidence) => {
                    if self.recover_false_failed_req(&asked).await? {
                        tracing::warn!(
                            "un_fail canary: false-failed tx is on network ({}) — recovered txid={}",
                            evidence,
                            txid
                        );
                    }
                }
                None => {
                    // No source holds it — factually failed (so far).
                    // Re-stamp for the backoff; stays invalid, stays
                    // watched, forever.
                    self.restamp_false_fail_candidate(&asked, now).await?;
                }
            }
        }

        // ---- Phase B: explicit 'unfail' requests (the consumer) ----
        let reqs = unfail_reqs;

        if reqs.is_empty() {
            return Ok(());
        }

        tracing::debug!(
            "un_fail: processing {} transactions marked for unfail",
            reqs.len()
        );

        for req in &reqs {
            let asked = Asked {
                req_id: req.proven_tx_req_id,
                txid: &req.txid,
                word: "unfail",
                stamp: req.updated_at.to_rfc3339(),
            };
            // Check if transaction has a merkle path on-chain
            match services.get_merkle_path(&req.txid, false).await {
                Ok(result) if result.merkle_path.is_some() => {
                    if self.only_its_proof_tells(&req.txid).await?
                        && self.completes_on(&req.txid, &result).await?
                    {
                        continue;
                    }
                    self.recover_false_failed_req(&asked).await?;
                }
                Ok(_) => {
                    // Positive network answer, no proof — back to 'invalid'.
                    // NOT terminal: the Phase A canary keeps re-checking
                    // 'invalid' reqs whose tx is failed, so a proof that
                    // shows up later still recovers it.
                    // Only a request that still reads as asked is written:
                    // what another write gave it while the service was asked
                    // stands, one that asks for the unfail again included.
                    let marked = sqlx::query(concat!(
                        "UPDATE proven_tx_reqs AS r SET status = 'invalid', updated_at = ?",
                        still_as_asked!()
                    ))
                    .bind(now)
                    .bind(asked.req_id)
                    .bind(asked.word)
                    .bind(&asked.stamp)
                    .write_on(self)
                    .await?
                    .rows_affected()
                        == 1;
                    if !marked {
                        asked.say_changed();
                    }

                    tracing::debug!(
                        "un_fail: {} not found on chain, marked invalid: {}",
                        req.txid,
                        marked
                    );
                }
                Err(e) => {
                    // Provider error — no evidence, no state change: hold at
                    // 'unfail' for the next pass. Terminalizing on an outage
                    // is the incident class where a multi-day provider
                    // outage turns a recovery request permanent-'invalid'.
                    tracing::warn!(
                        "un_fail: provider error for {} — holding at 'unfail': {}",
                        req.txid,
                        e
                    );
                }
            }
        }

        Ok(())
    }
}
