use super::send_waiting::history_object;
use super::{
    append_req_history_note, commit, demote_linked_proof_on, demote_stale_proof_on, GetRawTxResult,
    MerklePath, MonitorStorage, ProvenTxReqStatus, Result, RetireBasis, RetireOutcome, StorageSqlx,
    TxSynchronizedStatus, WalletServices, WalletStorageReader,
};
use crate::storage::sqlx::competitor_proof::RootAnswer;
use crate::storage::sqlx::proof_completion::{complete_stored_on, CheckedProof, Completion};
use crate::storage::sqlx::proof_root_checks::confirm_held_root_on;
use crate::storage::sqlx::stored_rows::{self, attempts_of, get, readable};

/// The key of a request's history that holds the competitors queued for a
/// proof ask (bsv-stack-lean #66).
const COMPETITORS_QUEUED: &str = "competitorsQueued";

/// A request with competitors queued: its id, txid, attempts, history and
/// the raw bytes of our transaction.
type QueuedCompetitorRow = (i64, String, i64, String);

/// The competitors queued on a request's history.
pub(crate) fn queued_competitors(history: &str) -> Vec<String> {
    serde_json::from_str::<serde_json::Value>(history)
        .ok()
        .and_then(|h| {
            h.get(COMPETITORS_QUEUED)?.as_array().map(|a| {
                a.iter()
                    .filter_map(|c| c.as_str().map(str::to_string))
                    .collect()
            })
        })
        .unwrap_or_default()
}

/// `history` with `queued` as its queued competitors.
fn with_competitors_queued(history: &str, queued: &[String]) -> String {
    let mut object = history_object(history);
    object.insert(
        COMPETITORS_QUEUED.to_string(),
        serde_json::Value::from(queued.to_vec()),
    );
    serde_json::Value::Object(object).to_string()
}

/// The competitor's checked proof as the ask found it: its bytes (hashing
/// to its txid), its merkle path, the height and the root our tracker
/// confirmed there. Kept by the write that retires our action, so a mark
/// written on it has its spender on record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CheckedCompetitorProof {
    pub(crate) raw_tx: Vec<u8>,
    pub(crate) merkle_path: Vec<u8>,
    pub(crate) height: u32,
    pub(crate) root: String,
    pub(crate) idx: i64,
}

/// Is `competitor`'s proof, as `get_merkle_path` served it, a proof of its
/// bytes `competitor_raw` for the root our header names at its height? A proof for a block the header gate has not
/// let through yet is not checked (as `ingest_merkle_proof` defers it).
/// `Some` with the path's bytes, height, root and leaf offset when it is.
async fn competitor_proof_meets_our_header(
    tracker: &dyn bsv_rs::transaction::ChainTracker,
    competitor: &str,
    competitor_raw: &[u8],
    merkle_path_hex: &str,
    gate: u32,
) -> Option<(Vec<u8>, u32, String, i64)> {
    let bytes = hex::decode(merkle_path_hex).ok()?;
    let bump = MerklePath::from_binary(&bytes).ok()?;
    // The competitor's own bytes are what the path must prove (BRC-237,
    // `proof_leaf`): a 64-byte competitor is no evidence against ours.
    let root = crate::proof_leaf::proven_by(competitor_raw, competitor, &bump)?;
    let checked = bump.block_height <= gate
        && matches!(
            tracker
                .is_valid_root_for_height(&root.to_string(), bump.block_height)
                .await,
            Ok(true)
        );
    checked.then(|| {
        let idx = super::proven_txs::bump_leaf_index(&bump, competitor);
        (bytes, bump.block_height, root.to_string(), idx)
    })
}

/// The competitor's word for our transaction: the proof path's evidence.
impl StorageSqlx {
    /// Rewrite the history of `txid`'s request, read and written in one
    /// write transaction, so a note another write adds stands. Answers
    /// whether there is a request; with none the writer is not taken.
    pub(super) async fn rewrite_req_history(
        &self,
        txid: &str,
        rewrite: impl FnOnce(&str) -> String + Send,
    ) -> Result<bool> {
        let held: Option<i64> =
            sqlx::query_scalar("SELECT proven_tx_req_id FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_optional(self.pool())
                .await?;
        if held.is_none() {
            return Ok(false);
        }
        let mut tx = self.write_tx().await?;
        let row: Option<(i64, String)> =
            sqlx::query_as("SELECT proven_tx_req_id, history FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_optional(&mut *tx)
                .await?;
        let Some((proven_tx_req_id, history)) = row else {
            return Ok(false);
        };
        sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE proven_tx_req_id = ?")
            .bind(rewrite(&history))
            .bind(proven_tx_req_id)
            .execute(&mut *tx)
            .await?;
        commit(tx).await?;
        Ok(true)
    }

    /// Append `note` to the history of `txid`'s request (if it has one).
    pub(in crate::storage::sqlx) async fn note_on_req_history(
        &self,
        txid: &str,
        note: serde_json::Value,
    ) -> Result<()> {
        self.rewrite_req_history(txid, |history| append_req_history_note(history, txid, note))
            .await?;
        Ok(())
    }

    /// Queue `competitors` (well-formed txids other than `txid`) on the
    /// history of `txid`'s request for a proof ask. Returns how many are
    /// queued now.
    pub(super) async fn queue_competitors(
        &self,
        txid: &str,
        competitors: &[String],
    ) -> Result<usize> {
        let fresh: Vec<String> = competitors
            .iter()
            .map(|c| c.trim().to_ascii_lowercase())
            .filter(|c| c.len() == 64 && c.chars().all(|ch| ch.is_ascii_hexdigit()))
            .filter(|c| !c.eq_ignore_ascii_case(txid))
            .collect();
        if fresh.is_empty() {
            return Ok(0);
        }
        let mut queued = Vec::new();
        let found = self
            .rewrite_req_history(txid, |history| {
                queued = queued_competitors(history);
                for c in fresh {
                    if !queued.contains(&c) {
                        queued.push(c);
                    }
                }
                with_competitors_queued(history, &queued)
            })
            .await?;
        if !found {
            return Ok(0);
        }
        tracing::info!(
            txid = %txid,
            competitors = ?queued,
            marker = "competitor_proof_ask_queued",
            "a broadcaster's word named a competitor: queued for a proof ask"
        );
        Ok(queued.len())
    }

    /// Does `competitor` spend one of `our_inputs` (read from our bytes bound
    /// to our txid by their hash), by its own
    /// bytes, and is it mined, by its proof checked against our headers?
    /// `Some` with the outpoints of ours it spends (`txid`, `vout`), lost to
    /// it, when it is; `None` otherwise.
    ///
    /// The existing proof path's two asks (`get_raw_tx`, `get_merkle_path`,
    /// the sources the proof pass asks) and the check of
    /// `ingest_merkle_proof` (the root at the proof's height, from our
    /// tracker), bound as Rule 28's `is_utxo` binds a named spender: the
    /// name is the broadcaster's word, the bytes and the proof the evidence.
    /// No spender is looked up. No tracker, no check, and nothing asked.
    /// The competitor's bytes and checked proof come back beside the lost
    /// outpoints, for the retire's write to keep.
    async fn competitor_is_proven(
        &self,
        services: &dyn WalletServices,
        our_inputs: &[(String, u32)],
        competitor: &str,
        gate: u32,
    ) -> Option<(Vec<(String, u32)>, CheckedCompetitorProof)> {
        let tracker = self.get_chain_tracker().await?;
        let raw = match services.get_raw_tx(competitor, false).await {
            Ok(GetRawTxResult {
                raw_tx: Some(raw), ..
            }) => raw,
            _ => return None,
        };
        let theirs = bsv_rs::transaction::Transaction::from_binary(&raw).ok()?;
        if !theirs.id().eq_ignore_ascii_case(competitor) {
            tracing::warn!(
                competitor = %competitor,
                "competitor proof ask: the bytes served are not the competitor's; dropped"
            );
            return None;
        }
        let theirs_inputs = crate::storage::sqlx::competitor_proof::inputs_of(&theirs);
        let lost: Vec<(String, u32)> = our_inputs
            .iter()
            .filter(|ours_in| theirs_inputs.contains(ours_in))
            .cloned()
            .collect();
        if lost.is_empty() {
            tracing::warn!(
                competitor = %competitor,
                "competitor proof ask: the competitor's bytes spend none of our inputs; no evidence"
            );
            return None;
        }
        let merkle_path = match services.get_merkle_path(competitor, false).await {
            Ok(found) => found.merkle_path?,
            Err(_) => return None,
        };
        let (merkle_path, height, root, idx) =
            competitor_proof_meets_our_header(&*tracker, competitor, &raw, &merkle_path, gate)
                .await?;
        Some((
            lost,
            CheckedCompetitorProof {
                raw_tx: raw,
                merkle_path,
                height,
                root,
                idx,
            },
        ))
    }

    /// The proof path's first step (bsv-stack-lean #66): every request with
    /// a queued competitor and no word yet asks for that competitor's bytes
    /// and proof. A competitor proven to spend one of our inputs writes the
    /// double-spend word through the release rule (`retire_undeliverable_tx`
    /// with `doubleSpend`); anything less writes nothing and the competitor
    /// stays queued for the next pass. One ask and one retire a request,
    /// however many users hold a row of its txid (the retire ends every
    /// row of it).
    pub(super) async fn ask_queued_competitor_proofs(&self) -> Result<Vec<TxSynchronizedStatus>> {
        let rows = sqlx::query(
            "SELECT r.proven_tx_req_id, r.txid, r.attempts, r.history \
             FROM proven_tx_reqs r \
             WHERE r.status IN ('unsent', 'sending', 'unmined', 'unknown', 'callback', 'unconfirmed') \
               AND r.history LIKE '%\"competitorsQueued\"%'",
        )
        .fetch_all(self.pool())
        .await?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let Ok(services) = self.get_services() else {
            return Ok(Vec::new());
        };
        let gate = self.max_acceptable_proof_height().await?;
        if gate == 0 {
            return Ok(Vec::new());
        }
        let rows: Vec<QueuedCompetitorRow> = readable(&rows, |row| {
            let id = get(row, "proven_tx_req_id")?;
            let attempts = attempts_of(row)?.into();
            Ok((id, get(row, "txid")?, attempts, get(row, "history")?))
        })?;
        let mut results = Vec::new();
        for (proven_tx_req_id, txid, attempts, history) in rows {
            // Our bytes (the request's or a row's) bound to the txid by
            // their hash before their inputs are read; a copy that does not
            // hash to it is skipped (`held_transaction_on` notes it).
            let ours = {
                let mut conn = self.pool().acquire().await?;
                crate::storage::sqlx::abort_recovery::held_transaction_on(&mut conn, &txid)
                    .await?
                    .map(|tx| crate::storage::sqlx::competitor_proof::inputs_of(&tx))
            };
            let Some(ours) = ours else {
                continue;
            };
            for competitor in queued_competitors(&history) {
                let Some((lost, proof)) = self
                    .competitor_is_proven(services.as_ref(), &ours, &competitor, gate)
                    .await
                else {
                    tracing::info!(
                        txid = %txid,
                        competitor = %competitor,
                        marker = "competitor_not_proven",
                        "competitor proof ask: no checked proof of a conflicting spend; no word, asked again next pass"
                    );
                    continue;
                };
                let outcome = self
                    .retire_undeliverable_tx(
                        services.as_ref(),
                        &txid,
                        proven_tx_req_id,
                        i64::from(stored_rows::attempts(attempts)),
                        "doubleSpend",
                        RetireBasis::CompetitorProven {
                            competitor: &competitor,
                            lost: &lost,
                            proof: &proof,
                        },
                        None,
                        chrono::Utc::now(),
                    )
                    .await?;
                if let RetireOutcome::Retired { restored, kept } = outcome {
                    tracing::warn!(
                        txid = %txid,
                        competitor = %competitor,
                        restored,
                        kept,
                        marker = "competitor_proven",
                        "a competitor's proof met our header and its bytes spend our input: doubleSpend"
                    );
                    results.push(TxSynchronizedStatus {
                        txid: txid.clone(),
                        status: ProvenTxReqStatus::DoubleSpend,
                        block_height: None,
                        block_hash: None,
                        merkle_root: None,
                        merkle_path: None,
                    });
                }
                break;
            }
        }
        Ok(results)
    }
}

/// A payment the store holds a proof of, and that proof as it is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Held {
    txid: String,
    /// Its row's id, the height and the path; `None` where no proof is stored.
    proof: Option<(i64, u32, Vec<u8>)>,
}

impl Held {
    async fn read_on(conn: &mut sqlx::SqliteConnection, txid: &str) -> Result<Self> {
        let proof =
            sqlx::query("SELECT proven_tx_id, height, merkle_path FROM proven_txs WHERE txid = ?")
                .bind(txid)
                .fetch_optional(&mut *conn)
                .await?;
        let proof = proof.map(|row| {
            let (id, height) = (get(&row, "proven_tx_id")?, get(&row, "height")?);
            Ok::<_, crate::Error>((id, height, get(&row, "merkle_path")?))
        });
        Ok(Self {
            txid: txid.to_string(),
            proof: proof.transpose()?,
        })
    }
}

/// The payment of a checked proof that completed nothing, and every completed
/// one that spends a coin of it, if one still does.
async fn proofs_of_one_coin_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    proven_tx_id: i64,
) -> Result<Option<Vec<Held>>> {
    let Some(proof) = CheckedProof::read_on(conn, txid, proven_tx_id).await? else {
        return Ok(None);
    };
    let Some(rivals) = proof.completed_rivals_on(conn).await? else {
        return Ok(None);
    };
    let mut held = vec![Held::read_on(conn, txid).await?];
    for rival in rivals {
        held.push(Held::read_on(conn, &rival).await?);
    }
    Ok(Some(held))
}

/// TWO CHECKED PROOFS OF ONE COIN, of which the headers hold one.
impl StorageSqlx {
    /// Settles each payment whose checked proof is kept beside a `completed`
    /// payment of a coin it spends (`proof_completion::Completion::Waits`). The
    /// two are found by their rows: neither need have a request to queue the
    /// other on. The headers are asked about each stored proof, outside any
    /// write; then, in one write, a proof they refute is taken back
    /// ([`take_back_on`]) and one they hold completes its payment and ends the
    /// other as beaten (`complete_stored_on`). Where they cannot be asked, or
    /// hold both, nothing moves and the next pass asks again. One whose rival
    /// another road took back meanwhile (the reorg task) is settled alone.
    pub(super) async fn settle_proofs_of_one_coin(&self) -> Result<Vec<TxSynchronizedStatus>> {
        let waiting: Vec<(String, i64)> = sqlx::query_as(
            "SELECT DISTINCT p.txid, p.proven_tx_id FROM transactions t \
               CROSS JOIN proven_txs p ON p.txid = t.txid \
             WHERE t.status IN ('unsigned', 'unprocessed', 'nosend', 'nonfinal', 'sending', \
                                'unproven', 'failed', 'unfail') ORDER BY 2",
        )
        .fetch_all(self.pool())
        .await?;
        let mut results = Vec::new();
        for (txid, proven_tx_id) in waiting {
            match self.settle_one(&txid, proven_tx_id).await {
                Ok(settled) => results.extend(settled),
                // It keeps none of the others waiting; the next pass reads it again.
                Err(e) => {
                    tracing::warn!(txid = %txid, error = %e, marker = "proofs_of_one_coin_left", "a checked proof kept beside a completed payment was not settled")
                }
            }
        }
        Ok(results)
    }

    /// One payment whose checked proof completed nothing, and the completed ones
    /// that spend a coin of it.
    async fn settle_one(&self, txid: &str, proven_tx_id: i64) -> Result<Vec<TxSynchronizedStatus>> {
        let held = {
            let mut conn = self.pool().acquire().await?;
            proofs_of_one_coin_on(&mut conn, txid, proven_tx_id).await?
        };
        let Some(held) = held else {
            return Ok(Vec::new());
        };
        let mut stand: Vec<(&Held, i64, u32, String)> = Vec::new();
        let mut refuted: Vec<&Held> = Vec::new();
        for one in &held {
            let Some((id, height, path)) = &one.proof else {
                // Completed with no proof: it gives way to one the headers hold.
                if !stand.is_empty() {
                    refuted.push(one);
                }
                continue;
            };
            match self.root_answer(&one.txid, *height, path).await {
                RootAnswer::Stands(root) => stand.push((one, *id, *height, root)),
                RootAnswer::Gone => refuted.push(one),
                RootAnswer::Unanswered => return Ok(Vec::new()),
            }
        }
        if refuted.is_empty() && held.len() > 1 {
            return Ok(Vec::new());
        }
        let mut tx = self.write_tx().await?;
        // Another write moved one of them meanwhile: the next pass reads it.
        if proofs_of_one_coin_on(&mut tx, txid, proven_tx_id)
            .await?
            .as_ref()
            != Some(&held)
        {
            return Ok(Vec::new());
        }
        for one in &refuted {
            take_back_on(&mut tx, &one.txid).await?;
        }
        let now = chrono::Utc::now();
        let mut completed = Vec::new();
        for (one, id, height, root) in &stand {
            // One a sync brought was not checked before now.
            confirm_held_root_on(&mut tx, &one.txid, *height, root).await?;
            let completion = complete_stored_on(self, &mut tx, &one.txid, *id, now).await?;
            if matches!(completion, Completion::Completed(rows) if rows > 0) {
                completed.push(TxSynchronizedStatus {
                    txid: one.txid.clone(),
                    status: ProvenTxReqStatus::Completed,
                    block_height: Some(*height),
                    block_hash: None,
                    merkle_root: Some(root.clone()),
                    merkle_path: one.proof.as_ref().map(|(.., path)| path.clone()),
                });
            }
        }
        commit(tx).await?;
        tracing::warn!(
            stand = ?stand.iter().map(|(one, ..)| &one.txid).collect::<Vec<_>>(),
            refuted = ?refuted.iter().map(|one| &one.txid).collect::<Vec<_>>(),
            marker = "proofs_of_one_coin_settled",
            "checked proofs kept beside a completed payment: those the headers refute are taken back, the one they hold completes"
        );
        Ok(completed)
    }
}

/// The stored proof of `txid` is refuted. One that reads `completed`, by its row
/// or its request, goes back as where its block left the chain, by the function
/// the reorg task calls (`demote_stale_proof_on`). One its proof never completed
/// keeps its words and loses the proof alone (`demote_linked_proof_on`, the
/// status review's).
async fn take_back_on(conn: &mut sqlx::SqliteConnection, txid: &str) -> Result<()> {
    let completed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM transactions WHERE txid = ?1 AND status = 'completed') \
             OR EXISTS (SELECT 1 FROM proven_tx_reqs WHERE txid = ?1 AND status = 'completed')",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?;
    let had_a_proof = match completed {
        true => demote_stale_proof_on(conn, txid).await?,
        false => demote_linked_proof_on(conn, txid).await?,
    };
    if !had_a_proof {
        // `completed` on no proof: unproven, and asked for one.
        sqlx::query(
            "UPDATE transactions SET status = 'unproven', updated_at = ? \
             WHERE txid = ? AND status = 'completed' AND proven_tx_id IS NULL",
        )
        .bind(chrono::Utc::now())
        .bind(txid)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod proof_leaf_witnesses {
    use super::competitor_proof_meets_our_header;
    use crate::proof_leaf::{honest_path, tx_of_len, txid_of};
    use bsv_rs::transaction::MockChainTracker;

    /// The competitor ask's check with an honest path and a tracker that
    /// confirms its root.
    async fn asked(len: usize) -> bool {
        let raw = tx_of_len(len, 0x6d);
        let txid = txid_of(&raw);
        let (path, root) = honest_path(&txid, 900);
        let mut tracker = MockChainTracker::new(906);
        tracker.add_root(900, root);
        competitor_proof_meets_our_header(&tracker, &txid, &raw, &path.to_hex().unwrap(), 900)
            .await
            .is_some()
    }

    #[tokio::test]
    async fn a_64_byte_competitor_is_no_evidence_against_ours() {
        assert!(!asked(64).await);
    }

    #[tokio::test]
    async fn a_65_byte_competitor_is_proven_by_its_checked_path() {
        assert!(asked(65).await);
    }
}
