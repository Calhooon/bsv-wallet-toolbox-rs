use super::WriteOne;
use super::{parse_input_txids, prune_beef_to_roots, Result, StorageSqlx};
use crate::storage::sqlx::stored_rows::{get, readable};
use crate::storage::sqlx::unread_bytes::bytes_of_on;

impl StorageSqlx {
    pub(super) async fn compact_input_beefs_impl(&self) -> Result<u32> {
        use bsv_rs::transaction::{Beef, MerklePath};

        // Find completed proven_tx_reqs with non-null input_beef.
        // Process in batches of 50 to avoid holding the connection too long.
        let rows = sqlx::query(
            r#"
            SELECT proven_tx_req_id, txid, input_beef, raw_tx
            FROM proven_tx_reqs
            WHERE status = 'completed'
              AND input_beef IS NOT NULL
              AND LENGTH(input_beef) > 1000
            ORDER BY LENGTH(input_beef) DESC
            LIMIT 50
            "#,
        )
        .fetch_all(self.pool())
        .await?;

        if rows.is_empty() {
            return Ok(0);
        }

        let mut compacted = 0u32;
        type Request = (i64, String, Vec<u8>, Option<Vec<u8>>);
        let rows: Vec<Request> = readable(&rows, |row| {
            let id = get(row, "proven_tx_req_id")?;
            let txid = get(row, "txid")?;
            Ok((id, txid, get(row, "input_beef")?, get(row, "raw_tx")?))
        })?;

        for (req_id, txid, beef_bytes, raw_tx) in rows {
            let mut beef = match Beef::from_binary(&beef_bytes) {
                Ok(b) => b,
                Err(_) => continue,
            };

            let original_size = beef_bytes.len();

            // Find unproven txids in this BEEF
            let unproven_txids: Vec<String> = beef
                .txs()
                .iter()
                .filter(|tx| tx.bump_index().is_none() && !tx.is_txid_only())
                .map(|tx| tx.txid().to_string())
                .collect();

            if unproven_txids.is_empty() {
                continue;
            }

            // Check proven_txs for available proofs (batch query)
            let mut upgraded = 0u32;

            for chunk in unproven_txids.chunks(400) {
                let placeholders: String = chunk.iter().map(|_| "?").collect::<Vec<_>>().join(",");
                let query_str = format!(
                    "SELECT txid, merkle_path FROM proven_txs WHERE txid IN ({})",
                    placeholders
                );

                let mut query = sqlx::query(sqlx::AssertSqlSafe(query_str));
                for txid in chunk {
                    query = query.bind(txid);
                }

                let proof_rows = query.fetch_all(self.pool()).await?;
                let proof_rows: Vec<(String, Vec<u8>)> = readable(&proof_rows, |row| {
                    Ok((get(row, "txid")?, get(row, "merkle_path")?))
                })?;

                let mut conn = self.pool().acquire().await?;
                let tracker = self.get_chain_tracker().await;
                for (txid, merkle_path_bytes) in &proof_rows {
                    if let Ok(merkle_path) = MerklePath::from_binary(merkle_path_bytes) {
                        // P0-1: a stored proof that was never checked is
                        // checked here, once; a refuted one is demoted. The
                        // rewritten BEEF is stored, so it takes only what
                        // the ingest would store (P0-1c): with no tracker or
                        // a tracker fault the proof is not merged and the
                        // row stays unchecked for a later pass.
                        if !super::proof_root_checks::check_unchecked_stored_proof_on(
                            &mut conn,
                            Some(self.writer()),
                            tracker.as_deref(),
                            txid,
                            &merkle_path,
                            None,
                        )
                        .await?
                        .may_store()
                        {
                            continue;
                        }
                        // P0-1d: linked with its own leaf flagged, so the
                        // stored link survives the next merge.
                        let Some(bump_index) =
                            super::create_action::merge_proof_for(&mut beef, merkle_path, txid)
                        else {
                            continue;
                        };
                        if crate::txid_text::txid_of(txid)
                            .is_some_and(|t| beef.set_bump_index(t, Some(bump_index)).is_ok())
                        {
                            upgraded = upgraded.saturating_add(1);
                        }
                    }
                }
            }

            if upgraded == 0 {
                continue;
            }

            // Now that ancestors carry proofs, drop everything the transaction's
            // own inputs no longer reach: a BUMP terminates its branch. Rooted at
            // the inputs, so an input that is still unproven keeps its history.
            // (`Beef::trim_known_proven` is root-blind: it walks from whichever
            // transactions nothing else spends, which can drop an unproven input
            // that a proven sibling happens to descend from.)
            // With no copy of its own bytes held, what it spends is not known
            // and nothing is dropped.
            let mut conn = self.pool().acquire().await?;
            let raw_tx = bytes_of_on(&mut conn, &txid, raw_tx).await?;
            drop(conn);
            if let Some(raw) = raw_tx {
                if let Ok(roots) = parse_input_txids(&raw) {
                    if let Err(e) = prune_beef_to_roots(&mut beef, &roots) {
                        tracing::warn!(
                            req_id,
                            "compact: the input BEEF does not prune, left as stored: {e}"
                        );
                        continue;
                    }
                }
            }

            let new_bytes = match beef.to_binary() {
                Ok(bytes) => bytes,
                Err(e) => {
                    tracing::warn!(
                        req_id,
                        "compact: the input BEEF is not writable, left as stored: {e}"
                    );
                    continue;
                }
            };
            let new_size = new_bytes.len();

            // Only update if we actually saved space
            if new_size < original_size {
                let now = chrono::Utc::now();
                sqlx::query(
                    "UPDATE proven_tx_reqs SET input_beef = ?, updated_at = ? WHERE proven_tx_req_id = ?"
                )
                .bind(&new_bytes)
                .bind(now)
                .bind(req_id)
                .write_on(self)
                .await?;

                compacted = compacted.saturating_add(1);
                tracing::debug!(
                    req_id = req_id,
                    original_kb = original_size / 1024,
                    new_kb = new_size / 1024,
                    savings_pct = original_size
                        .saturating_sub(new_size)
                        .saturating_mul(100)
                        .checked_div(original_size),
                    "Compacted input_beef"
                );
            }
        }

        Ok(compacted)
    }
}
