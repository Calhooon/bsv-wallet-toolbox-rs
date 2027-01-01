use super::send_waiting::history_object;
use super::{
    append_req_history_note, commit, GetRawTxResult, MerklePath, MonitorStorage, ProvenTxReqStatus,
    Result, RetireBasis, RetireOutcome, StorageSqlx, TxSynchronizedStatus, WalletServices,
    WalletStorageReader, WriteOne,
};
use crate::storage::sqlx::post_record;
use crate::storage::sqlx::stored_rows::{self, attempts_of, get, readable};

/// The key of a request's history that holds the competitors queued for a
/// proof ask (bsv-stack-lean #66).
const COMPETITORS_QUEUED: &str = "competitorsQueued";

/// A request with competitors queued: its id, txid, attempts, history and
/// whether its caller keeps its transaction (`nosend`).
type QueuedCompetitorRow = (i64, String, i64, String, bool);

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

/// What one ask of a named competitor came to.
#[derive(Debug)]
enum Asked<T> {
    /// It is mined, by its proof checked against our headers.
    Proven(T),
    /// A path of its bytes was served, and our headers refute its root.
    Refuted,
    /// Neither: no bytes or no path of it, a block the gate has not let
    /// through, or no answer of the header service.
    NotKnown,
}

/// Is `competitor`'s proof, as `get_merkle_path` served it, a proof of its
/// bytes `competitor_raw` for the root our header names at its height? A proof for a block the header gate has not
/// let through yet is not checked (as `ingest_merkle_proof` defers it).
/// `Proven` with the path's bytes, height, root and leaf offset when it is.
async fn competitor_proof_meets_our_header(
    tracker: &dyn bsv_rs::transaction::ChainTracker,
    competitor: &str,
    competitor_raw: &[u8],
    merkle_path_hex: &str,
    gate: u32,
) -> Asked<(Vec<u8>, u32, String, i64)> {
    let Ok(bytes) = hex::decode(merkle_path_hex) else {
        return Asked::NotKnown;
    };
    let Ok(bump) = MerklePath::from_binary(&bytes) else {
        return Asked::NotKnown;
    };
    // The competitor's own bytes are what the path must prove (BRC-237,
    // `proof_leaf`): a 64-byte competitor is no evidence against ours.
    let Some(root) = crate::proof_leaf::proven_by(competitor_raw, competitor, &bump) else {
        return Asked::NotKnown;
    };
    if bump.block_height > gate {
        return Asked::NotKnown;
    }
    let root = root.to_string();
    match tracker
        .is_valid_root_for_height(&root, bump.block_height)
        .await
    {
        Ok(true) => {
            let idx = super::proven_txs::bump_leaf_index(&bump, competitor);
            Asked::Proven((bytes, bump.block_height, root, idx))
        }
        Ok(false) => Asked::Refuted,
        Err(_) => Asked::NotKnown,
    }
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
    /// `Proven` with the outpoints of ours it spends (`txid`, `vout`), lost to
    /// it, when it is; `Refuted` where it spends one and the headers refute
    /// its proof.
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
    ) -> Asked<(Vec<(String, u32)>, CheckedCompetitorProof)> {
        let Some(tracker) = self.get_chain_tracker().await else {
            return Asked::NotKnown;
        };
        let raw = match services.get_raw_tx(competitor, false).await {
            Ok(GetRawTxResult {
                raw_tx: Some(raw), ..
            }) => raw,
            _ => return Asked::NotKnown,
        };
        let Ok(theirs) = bsv_rs::transaction::Transaction::from_binary(&raw) else {
            return Asked::NotKnown;
        };
        if !theirs.id().eq_ignore_ascii_case(competitor) {
            tracing::warn!(
                competitor = %competitor,
                "competitor proof ask: the bytes served are not the competitor's; dropped"
            );
            return Asked::NotKnown;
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
            return Asked::NotKnown;
        }
        let served = services.get_merkle_path(competitor, false).await;
        let Some(merkle_path) = served.ok().and_then(|found| found.merkle_path) else {
            return Asked::NotKnown;
        };
        let (merkle_path, height, root, idx) = match competitor_proof_meets_our_header(
            &*tracker,
            competitor,
            &raw,
            &merkle_path,
            gate,
        )
        .await
        {
            Asked::Proven(proof) => proof,
            Asked::Refuted => return Asked::Refuted,
            Asked::NotKnown => return Asked::NotKnown,
        };
        Asked::Proven((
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
    /// a queued competitor and no word yet, one its caller keeps (`nosend`)
    /// among them, asks for that competitor's bytes and proof. A competitor proven to spend one of our inputs writes the
    /// double-spend word through the release rule (`retire_undeliverable_tx`
    /// with `doubleSpend`); anything less writes nothing and the competitor
    /// stays queued for the next pass; where the headers refute the proof of
    /// every one named beside a `nosend` payment, its abort is open again
    /// (`reopen_abort`). One ask and one retire a request,
    /// however many users hold a row of its txid (the retire ends every
    /// row of it).
    pub(super) async fn ask_queued_competitor_proofs(&self) -> Result<Vec<TxSynchronizedStatus>> {
        let rows = sqlx::query(
            "SELECT r.proven_tx_req_id, r.txid, r.attempts, r.history, \
               r.status = 'nosend' AS kept \
             FROM proven_tx_reqs r \
             WHERE r.status IN ('nosend', 'unsent', 'sending', 'unmined', 'unknown', 'callback', 'unconfirmed') \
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
            let (txid, history) = (get(row, "txid")?, get(row, "history")?);
            Ok((id, txid, attempts, history, get(row, "kept")?))
        })?;
        let mut results = Vec::new();
        for (proven_tx_req_id, txid, attempts, history, kept) in rows {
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
            let competitors = queued_competitors(&history);
            let mut all_refuted = !competitors.is_empty();
            for competitor in competitors {
                let asked = self
                    .competitor_is_proven(services.as_ref(), &ours, &competitor, gate)
                    .await;
                let refuted = matches!(asked, Asked::Refuted);
                all_refuted &= refuted;
                let Asked::Proven((lost, proof)) = asked else {
                    tracing::info!(
                        txid = %txid,
                        competitor = %competitor,
                        refuted,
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
            if kept && all_refuted {
                self.reopen_abort(proven_tx_req_id, &txid, &history).await?;
            }
        }
        Ok(results)
    }

    /// The headers refuted the proof of every competitor named on the request
    /// of `txid`, which its caller keeps and this store never posted: the
    /// double-spend words that named them close its abort no longer
    /// (`post_record::without_pushed_double_spends`). Written only over
    /// `history`, the one the competitors were read from: where a word came
    /// meanwhile nothing is, and the next pass asks again. As when such a word
    /// is kept, the row's stamp does not move.
    async fn reopen_abort(&self, request: i64, txid: &str, history: &str) -> Result<()> {
        let Some(without) = post_record::without_pushed_double_spends(history) else {
            return Ok(());
        };
        let reopened = sqlx::query(
            "UPDATE proven_tx_reqs SET history = ?1 \
             WHERE proven_tx_req_id = ?2 AND status = 'nosend' AND history = ?3",
        )
        .bind(without)
        .bind(request)
        .bind(history)
        .write_on(self)
        .await?;
        if reopened.rows_affected() > 0 {
            tracing::info!(
                txid = %txid,
                marker = "double_spend_word_refuted",
                "the headers refute the proof of every named competitor: the word that named them keeps the abort closed no longer"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod proof_leaf_witnesses {
    use super::{competitor_proof_meets_our_header, Asked};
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
        let path = path.to_hex().unwrap();
        let asked = competitor_proof_meets_our_header(&tracker, &txid, &raw, &path, 900).await;
        matches!(asked, Asked::Proven(_))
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
