use super::pass_roots::PassRoots;
use super::same_proof_anchor;
use super::WriteOne;
use super::{
    commit, MerklePath, MonitorStorage, ProofIngestOutcome, ProvenTxAnchor, ProvenTxReqStatus,
    Result, StorageSqlx, TxSynchronizedStatus,
};
use crate::storage::sqlx::proof_completion::{complete_stored_on, Completion};
use crate::storage::sqlx::recovery_records;
use crate::storage::sqlx::stored_rows::{get, readable, whole};
use crate::storage::sqlx::unread_bytes::bytes_of_on;
use bsv_rs::transaction::ChainTracker;

/// The level-0 leaf offset of `txid` inside `bump` (the `proven_txs.idx`
/// column); 0 when the leaf cannot be found (a proof whose root computed
/// for `txid` always contains it, so this is only a defensive default).
pub(crate) fn bump_leaf_index(bump: &MerklePath, txid: &str) -> i64 {
    bump.path
        .first()
        .and_then(|level| {
            level.iter().find(|leaf| {
                leaf.hash()
                    .is_some_and(|h| h.to_string().eq_ignore_ascii_case(txid))
            })
        })
        .and_then(|leaf| i64::try_from(leaf.offset).ok())
        .unwrap_or(0)
}

/// A merkle proof the chain tracker has VALIDATED for its block: the input
/// of the ONE proof-store funnel, [`store_validated_proof_on`]. Every path
/// that writes a `proven_txs` row goes through it: `ingest_merkle_proof`
/// (the webhook, the SSE stream, the relay drain, the polling fetch), the
/// BEEF walk's own fetch in `create_action.rs`, and `internalize_action`'s
/// BUMP, and the proof of a rival a retire stands on. The funnel owns the
/// gate, the anchor comparison, the bytes, the `mined` memory, the root-check
/// record AND THE COMPLETION: no caller keeps a proof and leaves the
/// transaction it is of as it was. Every caller builds one only after its
/// ChainTracker answered `Ok(true)` for `checked_root` at `block_height`;
/// a caller with no tracker never reaches the funnel (P0-1).
pub(crate) struct ValidatedProofRow<'a> {
    pub txid: &'a str,
    pub block_height: u32,
    /// The root `merkle_path` computes for `txid`, which the caller's
    /// ChainTracker confirmed at `block_height`. Recorded in
    /// `proof_root_checks`, so the stored row reads as checked.
    pub checked_root: &'a str,
    /// Empty when the caller had no header in hand (an internalize whose
    /// header could not be read); the review task backfills it once the
    /// row's root is canonical, and a later proof with a known hash fills
    /// it too.
    pub block_hash: &'a str,
    pub merkle_root: &'a str,
    pub merkle_path: &'a [u8],
    /// The transaction's level-0 leaf offset.
    pub idx: i64,
    /// The raw bytes when the caller holds them; otherwise sourced from the
    /// `transactions` / `proven_tx_reqs` rows.
    pub raw_tx: Option<&'a [u8]>,
}

/// What [`store_validated_proof_on`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StoreProofOutcome {
    /// A row was written: new, or the stored anchor was replaced by this
    /// proof's block (`replaced`).
    Stored {
        proven_tx_id: i64,
        replaced: bool,
        completion: Completion,
    },
    /// The stored anchor already matched this proof (an empty stored block
    /// hash may have been filled).
    Unchanged {
        proven_tx_id: i64,
        completion: Completion,
    },
    /// Above the proof LAG gate: nothing written, no attempt counted.
    Deferred {
        block_height: u32,
        processed_height: u32,
    },
    /// The transaction's raw bytes are nowhere in storage: nothing written.
    NoRawTx,
    /// The transaction's bytes are exactly 64 long: the path proves nothing
    /// for it (BRC-237, [`crate::proof_leaf::path_can_prove`]). Nothing written;
    /// the transaction stays as an unproven one stays.
    ProvesNothing,
}

/// The text of the ingest's answer for a transaction no path proves. It is
/// the answer's wording for a host and a log; nothing in this crate reads
/// it back (the proof pass leaves such a request out before any ask, by
/// [`hashing_copy_on`]'s copy, `proof_requests.rs`).
pub(crate) const PATH_PROVES_NOTHING: &str =
    "a merkle path proves nothing for a transaction of exactly 64 bytes";

/// The copy of `txid`'s bytes this store judges a proof of it by, and
/// whether the stored proof row must take it.
pub(crate) struct HashingCopy {
    pub raw_tx: Vec<u8>,
    /// A proof row is held whose own copy does not hash to the txid: the
    /// copy found here is written into it when a proof is stored.
    pub heals_proof_row: bool,
}

/// "The copy that hashes", shared by the funnel, the stored-proof reads, the
/// sync door and the proof pass: the stored proof row's own copy, else
/// `caller`'s, else the one read's (`unread_bytes::bytes_of_on`), whichever way
/// a row spells the txid. `None`: no held copy is this transaction.
pub(crate) async fn hashing_copy_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    caller: Option<&[u8]>,
) -> Result<Option<HashingCopy>> {
    let stored: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT raw_tx FROM proven_txs \
         WHERE txid IN (?1, lower(?1), upper(?1)) AND raw_tx IS NOT NULL",
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?;
    let heals_proof_row = !stored.is_empty();
    let own = |raw: &Vec<u8>| crate::proof_leaf::hashes_to(raw, txid);
    if let Some(raw_tx) = stored.into_iter().find(own) {
        return Ok(Some(HashingCopy {
            raw_tx,
            heals_proof_row: false,
        }));
    }
    let copy = bytes_of_on(conn, txid, caller.map(<[u8]>::to_vec)).await?;
    Ok(copy.map(|raw_tx| HashingCopy {
        raw_tx,
        heals_proof_row,
    }))
}

/// The root of `p` was checked and its block has not aged: no proof row is
/// written, and that it was checked is, unless a proof of another block is
/// stored, whose own check stands. A received payment it has beaten is held
/// from here on (`beaten.rs`).
async fn record_deferred_check_on(
    conn: &mut sqlx::SqliteConnection,
    p: &ValidatedProofRow<'_>,
) -> Result<()> {
    let stored: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM proven_txs WHERE txid IN (?1, lower(?1), upper(?1)))",
    )
    .bind(p.txid)
    .fetch_one(&mut *conn)
    .await?;
    let Some(copy) = hashing_copy_on(&mut *conn, p.txid, p.raw_tx).await? else {
        return Ok(());
    };
    if stored || !crate::proof_leaf::path_can_prove(&copy.raw_tx) {
        return Ok(());
    }
    super::proof_root_checks::record_root_checked_on(
        &mut *conn,
        p.txid,
        p.block_height,
        p.checked_root,
    )
    .await?;
    crate::storage::sqlx::beaten::proven_on(&mut *conn, p.txid, Some(&copy.raw_tx)).await?;
    // One that ended has its coins again, ahead of what else spends them.
    crate::storage::sqlx::contested_change::record_standing_on(conn, p.txid, chrono::Utc::now())
        .await
}

/// THE proof-store funnel, on an open connection (inside the caller's
/// transaction): the gate read on this same connection (one point read of
/// the one-row `monitor_state` table), replace-on-differ, the no-raw guard,
/// the empty-hash backfill, the `mined` broadcast memory, and the completion of
/// every row of the txid and its request (`proof_completion`), in the same
/// write. The outcome says what the completion made of it, and a caller for
/// whom a stored row that is not the proof checked
/// ([`Completion::NotTheOneChecked`]) is no proof rolls the write back.
///
/// A checked proof is itself the record that its transaction was posted. Where
/// this write leaves the row with a root its check is not of (another root for
/// the same block, or a root given that is not the one checked), the "yes" is
/// written first, whatever the caller does next.
pub(crate) async fn store_validated_proof_on(
    storage: &StorageSqlx,
    conn: &mut sqlx::SqliteConnection,
    p: &ValidatedProofRow<'_>,
) -> Result<StoreProofOutcome> {
    let gate = super::monitor_state::read_proof_gate_on(&mut *conn).await?;
    if p.block_height > gate {
        record_deferred_check_on(&mut *conn, p).await?;
        tracing::debug!(
            txid = %p.txid,
            block_height = p.block_height,
            processed_height = gate,
            marker = "proof_deferred_above_processed_height",
            "store_validated_proof: deferred until the header has aged one cycle"
        );
        return Ok(StoreProofOutcome::Deferred {
            block_height: p.block_height,
            processed_height: gate,
        });
    }
    // THE RULE OF PROOF (BRC-237, `proof_leaf`): no proof row is stored,
    // replaced or re-anchored for a transaction of exactly 64 bytes, judged
    // so only by a copy whose bytes hash to the txid. With no such copy
    // held the proof is stored on its checked root, as the stable line
    // stores it.
    let copy = hashing_copy_on(&mut *conn, p.txid, p.raw_tx).await?;
    if copy
        .as_ref()
        .is_some_and(|copy| !crate::proof_leaf::path_can_prove(&copy.raw_tx))
    {
        tracing::warn!(
            txid = %p.txid,
            block_height = p.block_height,
            marker = "proof_path_proves_nothing",
            "store_validated_proof: a transaction of exactly 64 bytes is proven by no merkle path; no proof row written, it stays unproven"
        );
        return Ok(StoreProofOutcome::ProvesNothing);
    }
    let now = chrono::Utc::now();
    if copy.as_ref().is_none_or(|copy| copy.heals_proof_row) {
        // The held proof row's own copy, if there is one, is not this
        // transaction's: it takes the copy that hashes, so this proof and every
        // later one (a re-anchor included) are judged by the right bytes, and
        // none where no row has one.
        let own = copy.as_ref().map_or(&[][..], |copy| &copy.raw_tx);
        let righted = sqlx::query(
            "UPDATE proven_txs SET raw_tx = ?1, updated_at = ?2 \
             WHERE txid IN (?3, lower(?3), upper(?3)) AND raw_tx <> ?1",
        )
        .bind(own)
        .bind(now)
        .bind(p.txid)
        .execute(&mut *conn)
        .await?;
        if righted.rows_affected() > 0 {
            tracing::warn!(
                txid = %p.txid,
                own = !own.is_empty(),
                marker = "proof_row_bytes_healed",
                "store_validated_proof: the stored proof row held bytes that are not its transaction's; it takes the copy that hashes, or none where none is held"
            );
        }
    }
    // ONE ROW A TXID: the held one, whichever way it spells it. It is found by
    // small letters from here on, as its bundles are built and its root's check
    // is read.
    let txid = p.txid.to_ascii_lowercase();
    let held = sqlx::query(
        "SELECT proven_tx_id, block_hash, height, merkle_root, merkle_path, txid <> ?1 AS respelled \
         FROM proven_txs WHERE txid IN (?1, ?2, upper(?1)) ORDER BY respelled LIMIT 1",
    )
    .bind(&txid)
    .bind(p.txid)
    .fetch_optional(&mut *conn)
    .await?;
    let existing = match &held {
        None => None,
        // A height that is none is no height of this proof: the row is
        // replaced.
        Some(row) => Some((
            get::<i64>(row, "proven_tx_id")?,
            get::<String>(row, "block_hash")?,
            // -1 is no proof's height.
            whole(row, "height")?.unwrap_or(-1),
            get::<String>(row, "merkle_root")?,
            get::<Vec<u8>>(row, "merkle_path")?,
        )),
    };
    if let (Some(row), Some((proven_tx_id, ..))) = (&held, &existing) {
        if get::<bool>(row, "respelled")? {
            sqlx::query("UPDATE proven_txs SET txid = ?, updated_at = ? WHERE proven_tx_id = ?")
                .bind(&txid)
                .bind(now)
                .bind(proven_tx_id)
                .execute(&mut *conn)
                .await?;
        }
    }
    let root_of = |path: &[u8]| {
        let path = MerklePath::from_binary(path).ok()?;
        crate::txid_text::root_text(&path, p.txid)
    };
    let (proven_tx_id, written) = match existing {
        // The same block, by a path to the same root: one to another, or that
        // computes none for the txid, is replaced, or nothing would ever
        // complete on the row.
        Some((proven_tx_id, stored_hash, stored_height, stored_root, stored_path))
            if same_proof_anchor(
                &stored_hash,
                stored_height,
                &stored_root,
                p.block_hash,
                p.block_height,
                p.merkle_root,
            ) && root_of(&stored_path)
                .is_some_and(|root| Some(root) == root_of(p.merkle_path)) =>
        {
            if !stored_root.eq_ignore_ascii_case(p.checked_root) {
                recovery_records::record_posted_of_proof_on(&mut *conn, p.txid).await?;
            }
            if stored_hash.is_empty() && !p.block_hash.is_empty() {
                sqlx::query(
                    "UPDATE proven_txs SET block_hash = ?, updated_at = ? WHERE proven_tx_id = ?",
                )
                .bind(p.block_hash)
                .bind(now)
                .bind(proven_tx_id)
                .execute(&mut *conn)
                .await?;
                tracing::info!(
                    txid = %p.txid,
                    block_height = p.block_height,
                    block_hash = %p.block_hash,
                    marker = "proof_block_hash_backfilled",
                    "store_validated_proof: the stored anchor had no block hash; filled from this proof"
                );
            } else {
                tracing::debug!(
                    txid = %p.txid,
                    block_height = p.block_height,
                    "store_validated_proof: the stored anchor already matches; nothing to write"
                );
            }
            (proven_tx_id, Written::Nothing)
        }
        Some((proven_tx_id, stored_hash, stored_height, stored_root, _)) => {
            tracing::info!(
                txid = %p.txid,
                stored_height,
                stored_block_hash = %stored_hash,
                stored_merkle_root = %stored_root,
                block_height = p.block_height,
                block_hash = %p.block_hash,
                merkle_root = %p.merkle_root,
                marker = "proof_replaced",
                "store_validated_proof: a validated proof for a different block replaces the stored anchor (reorg re-anchor)"
            );
            if !p.merkle_root.eq_ignore_ascii_case(p.checked_root) {
                recovery_records::record_posted_of_proof_on(&mut *conn, p.txid).await?;
            }
            sqlx::query(
                "UPDATE proven_txs SET height = ?, idx = ?, block_hash = ?, merkle_root = ?, merkle_path = ?, updated_at = ? WHERE proven_tx_id = ?",
            )
            .bind(i64::from(p.block_height))
            .bind(p.idx)
            .bind(p.block_hash)
            .bind(p.merkle_root)
            .bind(p.merkle_path)
            .bind(now)
            .bind(proven_tx_id)
            .execute(&mut *conn)
            .await?;
            (proven_tx_id, Written::InPlace)
        }
        None => {
            // No row: `OR IGNORE` passes over a NULL in place of the bytes too,
            // where nothing holds any. Bytes that are not its own are none.
            let inserted: Option<(i64,)> = sqlx::query_as(
                r#"
                INSERT OR IGNORE INTO proven_txs (txid, height, idx, block_hash, merkle_root, merkle_path, raw_tx, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?,
                    COALESCE(
                        ?,
                        (SELECT X'' FROM transactions WHERE txid = ? AND raw_tx IS NOT NULL LIMIT 1),
                        (SELECT X'' FROM proven_tx_reqs WHERE txid = ? AND raw_tx IS NOT NULL LIMIT 1)
                    ),
                    ?, ?)
                RETURNING proven_tx_id
                "#,
            )
            .bind(&txid)
            .bind(i64::from(p.block_height))
            .bind(p.idx)
            .bind(p.block_hash)
            .bind(p.merkle_root)
            .bind(p.merkle_path)
            .bind(
                copy.as_ref()
                    .map(|copy| &copy.raw_tx[..])
                    .or(p.raw_tx.map(|_| &[][..])),
            )
            .bind(p.txid)
            .bind(p.txid)
            .bind(now)
            .bind(now)
            .fetch_optional(&mut *conn)
            .await?;
            match inserted {
                Some((proven_tx_id,)) => (proven_tx_id, Written::New),
                None => return Ok(StoreProofOutcome::NoRawTx),
            }
        }
    };
    // Bytes this write gave the row: what they spend goes with them.
    if let Some(copy) = copy
        .as_ref()
        .filter(|copy| copy.heals_proof_row || written == Written::New)
    {
        crate::storage::sqlx::recovery_records::record_inputs_on(&mut *conn, p.txid, &copy.raw_tx)
            .await?;
    }
    // The row now holds (or already held) a proof whose root the caller's
    // tracker confirmed. An Unchanged row keeps its stored path: when that
    // path computes a different root the record does not match it and the
    // row still reads as unchecked.
    super::proof_root_checks::record_root_checked_on(
        &mut *conn,
        &txid,
        p.block_height,
        p.checked_root,
    )
    .await?;
    let bytes = copy.as_ref().map(|copy| &copy.raw_tx[..]);
    crate::storage::sqlx::beaten::proven_on(&mut *conn, p.txid, bytes).await?;
    // Mined: every provider has it. Remember it for reduced sends; never a
    // reason to fail the store.
    if let Err(e) = super::broadcast_seen::record_broadcast_status_on(
        conn,
        p.txid,
        crate::services::broadcast_memory::BROADCAST_PROVIDER_CHAIN,
        crate::services::broadcast_memory::BROADCAST_STATUS_MINED,
    )
    .await
    {
        tracing::debug!(txid = %p.txid, error = %e, "broadcast_seen: mined record skipped");
    }
    let completion = complete_stored_on(storage, conn, p.txid, proven_tx_id, now).await?;
    Ok(match written {
        Written::Nothing => StoreProofOutcome::Unchanged {
            proven_tx_id,
            completion,
        },
        Written::InPlace | Written::New => StoreProofOutcome::Stored {
            proven_tx_id,
            replaced: written == Written::InPlace,
            completion,
        },
    })
}

/// What the funnel wrote of the proof row.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Written {
    /// The row stood with this anchor.
    Nothing,
    /// The row took another anchor.
    InPlace,
    New,
}

fn anchor_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<ProvenTxAnchor> {
    Ok(ProvenTxAnchor {
        txid: get(row, "txid")?,
        height: get(row, "height")?,
        block_hash: get(row, "block_hash")?,
        merkle_root: get(row, "merkle_root")?,
    })
}

impl StorageSqlx {
    /// Validate and store a merkle proof for a transaction, completing its
    /// proven_tx_req and transaction records.
    ///
    /// This is the single convergence point for EVERY proof-delivery path:
    /// - the polling `synchronize_transaction_statuses` (CheckForProofs task),
    /// - an Arcade/ARC `MINED` webhook carrying `merklePath`,
    /// - an SSE-MINED-triggered focused fetch,
    /// - a `bsv-wallet-relay` queue drain.
    ///
    /// Steps:
    /// 1. Parse the BUMP binary and compute its merkle root for `txid`.
    /// 2. Validate the root against the storage's ChainTracker at
    ///    `block_height`. With no tracker wired nothing is stored and the
    ///    outcome is [`ProofIngestOutcome::TrackerUnavailable`]: a storage
    ///    that cannot check a root never calls a coin proven.
    /// 3. Keep the proof in the one `proven_txs` row of the txid, with the copy
    ///    of its bytes that hashes to it from any row, else with none, and
    ///    record that this row's root was checked.
    /// 4. Mark the proven_tx_req and transaction `completed`.
    ///
    /// Invalid or unverifiable proofs are NEVER stored; the outcome tells the
    /// caller whether to retry (see [`ProofIngestOutcome`]).
    ///
    /// `header_merkle_root` is stored when provided (e.g. from a block header
    /// lookup); otherwise the computed root — which the ChainTracker just
    /// validated — is stored.
    pub async fn ingest_merkle_proof(
        &self,
        txid: &str,
        merkle_path_bytes: &[u8],
        block_height: u32,
        block_hash: &str,
        header_merkle_root: Option<&str>,
    ) -> Result<ProofIngestOutcome> {
        self.ingest_checked_by(
            txid,
            merkle_path_bytes,
            block_height,
            block_hash,
            header_merkle_root,
            None,
        )
        .await
    }

    /// [`Self::ingest_merkle_proof`], the root asked of `pass` where one
    /// call of the proof pass brings the roots confirmed during it, else of
    /// the storage's own tracker.
    pub(super) async fn ingest_checked_by(
        &self,
        txid: &str,
        merkle_path_bytes: &[u8],
        block_height: u32,
        block_hash: &str,
        header_merkle_root: Option<&str>,
        pass: Option<&PassRoots>,
    ) -> Result<ProofIngestOutcome> {
        let bump = match MerklePath::from_binary(merkle_path_bytes) {
            Ok(b) => b,
            Err(e) => {
                return Ok(ProofIngestOutcome::InvalidProof(format!(
                    "failed to parse merkle path: {}",
                    e
                )))
            }
        };

        let computed_root =
            match bsv_rs::Txid::from_hex(txid).and_then(|t| bump.compute_root(Some(t))) {
                Ok(r) => r,
                Err(e) => {
                    return Ok(ProofIngestOutcome::InvalidProof(format!(
                        "failed to compute merkle root: {}",
                        e
                    )))
                }
            };

        // The proof LAG gate (ts-stack `TaskCheckForProofs.maxAcceptableHeight`):
        // a proof for a block newer than the last header the monitor watched
        // stay the chain tip for a full cycle is DEFERRED, never stored and
        // never an attempt. This is what keeps an orphan's proof out of
        // `proven_txs` (2026-09-07: a 34 MB block at 965771 lost to a 58-tx
        // block within seconds, and Arcade's inline proofs had arrived 5 s
        // after the block). The gate is ONE persisted row (migration 004)
        // that every instance and process reads; absent or 0 is CLOSED. This
        // early read only spares the tracker call: the funnel below re-reads
        // the gate on the write connection and is the authority.
        // A proof that beats a received payment of the wallet is checked all
        // the same: the payment is held from then on (`beaten.rs`).
        let processed_height = self.max_acceptable_proof_height().await?;
        let early = block_height > processed_height;
        let deferred = ProofIngestOutcome::DeferredAboveProcessedHeight {
            block_height,
            processed_height,
        };
        let beats = early && {
            let mut conn = self.pool().acquire().await?;
            crate::storage::sqlx::beaten::is_beside_a_received(&mut conn, txid).await?
        };
        if early && !beats {
            tracing::debug!(
                txid = %txid,
                block_height,
                processed_height,
                marker = "proof_deferred_above_processed_height",
                "ingest_merkle_proof: deferred until the header has aged one cycle"
            );
            return Ok(deferred);
        }

        // Layer 1: Validate the merkle proof before storing. Bad proofs
        // (e.g. from provider rate limiting) are rejected instead of stored
        // permanently. No tracker, no proof (P0-1): the reference cannot
        // reach a store without one, its `getChainTracker` throws when none
        // is configured (ts-stack@fb1b2da
        // packages/wallet/wallet-toolbox/src/services/Services.ts:267-275).
        // A deferred proof leaves a record and no proof row, which the pass's
        // last question does not reach: its root is asked for afresh.
        let own = self.get_chain_tracker().await;
        let Some(tracker) = pass
            .filter(|_| !early)
            .map(|roots| roots as &dyn ChainTracker)
            .or(own.as_deref().map(|own| own as &dyn ChainTracker))
        else {
            if early {
                return Ok(deferred);
            }
            tracing::error!(
                txid = %txid,
                block_height,
                marker = "proof_refused_no_chain_tracker",
                "ingest_merkle_proof: no ChainTracker is wired, so the merkle root cannot be checked against the active chain; the proof was NOT stored and the transaction stays unproven"
            );
            return Ok(ProofIngestOutcome::TrackerUnavailable);
        };
        match tracker
            .is_valid_root_for_height(&computed_root.to_string(), block_height)
            .await
        {
            Ok(true) => {}
            _ if early => return Ok(deferred),
            Ok(false) => {
                return Ok(ProofIngestOutcome::InvalidMerkleRoot {
                    computed_root: computed_root.to_string(),
                });
            }
            Err(e) => {
                return Ok(ProofIngestOutcome::TrackerError(e.to_string()));
            }
        }

        let merkle_root = header_merkle_root
            .map(|s| s.to_string())
            .unwrap_or_else(|| computed_root.to_string());

        // ONE funnel for every proof store (`store_validated_proof_on`): the
        // gate read on the write connection, replace-on-differ (ts-stack
        // `internalizeAction`: "in the event of a reorg, the proof in this
        // beef should replace the proof in storage"; Arcade's `reorg_reanchor`
        // MINED is the same message), the no-raw guard and the empty-hash
        // backfill, in one transaction with the record completion below.
        let mut tx = self.write_tx().await?;
        let stored = store_validated_proof_on(
            self,
            &mut tx,
            &ValidatedProofRow {
                txid,
                block_height,
                checked_root: &computed_root.to_string(),
                block_hash,
                merkle_root: &merkle_root,
                merkle_path: merkle_path_bytes,
                idx: bump_leaf_index(&bump, txid),
                raw_tx: None,
            },
        )
        .await?;
        let completion = match stored {
            StoreProofOutcome::Deferred {
                block_height,
                processed_height,
            } => {
                // That its root was checked, where it is not on record.
                super::commit(tx).await?;
                return Ok(ProofIngestOutcome::DeferredAboveProcessedHeight {
                    block_height,
                    processed_height,
                });
            }
            StoreProofOutcome::NoRawTx => {
                // `INSERT OR IGNORE` also swallows a NOT NULL violation, so a
                // proof for a transaction whose raw bytes are nowhere in
                // storage used to report `Ingested` while storing nothing and
                // then complete the request with no proof link. Say so
                // instead; nothing is latched.
                tx.rollback().await?;
                tracing::warn!(
                    txid = %txid,
                    block_height,
                    marker = "proof_not_stored_no_raw_tx",
                    "ingest_merkle_proof: no raw transaction bytes in storage; the proof was not stored"
                );
                return Ok(ProofIngestOutcome::InvalidProof(format!(
                    "proof for {} not stored: no raw transaction bytes in storage",
                    txid
                )));
            }
            StoreProofOutcome::ProvesNothing => {
                tx.rollback().await?;
                return Ok(ProofIngestOutcome::InvalidProof(format!(
                    "proof for {txid} not stored: {PATH_PROVES_NOTHING}"
                )));
            }
            // The request and every row of the txid completed and linked, a
            // `failed` one included (`proof_completion`). A stored row whose
            // own path is not the one checked (an unchanged anchor over
            // another path) completes nothing.
            StoreProofOutcome::Stored { completion, .. }
            | StoreProofOutcome::Unchanged { completion, .. } => completion,
        };
        if completion == Completion::NotTheOneChecked {
            tx.rollback().await?;
            tracing::warn!(
                txid = %txid,
                block_height,
                marker = "proof_stored_path_unchecked",
                "ingest_merkle_proof: the stored proof row's path is not the one checked; nothing completed"
            );
            return Ok(ProofIngestOutcome::InvalidProof(format!(
                "the stored proof of {txid} is not the one checked"
            )));
        }
        let checked_root = computed_root.to_string();
        if let Some(roots) = pass {
            for owed in roots.owed_with(txid, &checked_root, block_height) {
                super::monitor_state::owe_proof_check_on(&mut tx, &owed).await?;
            }
        }
        commit(tx).await?;
        if let Some(roots) = pass {
            roots.wrote(txid, &checked_root, block_height);
        }
        if completion == Completion::NoBytes {
            return Ok(ProofIngestOutcome::InvalidProof(format!(
                "the proof of {txid} is kept and nothing is completed: no stored copy of the transaction hashes to its txid"
            )));
        }

        Ok(ProofIngestOutcome::Ingested(TxSynchronizedStatus {
            txid: txid.to_string(),
            status: ProvenTxReqStatus::Completed,
            block_height: Some(block_height),
            block_hash: Some(block_hash.to_string()),
            merkle_root: Some(merkle_root),
            merkle_path: Some(merkle_path_bytes.to_vec()),
        }))
    }
}

impl StorageSqlx {
    pub(super) async fn set_proven_tx_block_hash_if_empty_impl(
        &self,
        txid: &str,
        block_hash: &str,
    ) -> Result<bool> {
        if block_hash.is_empty() {
            return Ok(false);
        }
        let done = sqlx::query(
            "UPDATE proven_txs SET block_hash = ?, updated_at = ? WHERE txid = ? AND block_hash = ''",
        )
        .bind(block_hash)
        .bind(chrono::Utc::now())
        .bind(txid)
        .write_on(self)
        .await?;
        Ok(done.rows_affected() > 0)
    }

    pub(super) async fn find_proven_txs_by_block_hash_impl(
        &self,
        block_hash: &str,
    ) -> Result<Vec<ProvenTxAnchor>> {
        let rows = sqlx::query(
            "SELECT proven_tx_id, txid, height, block_hash, merkle_root FROM proven_txs WHERE lower(block_hash) = lower(?) ORDER BY height ASC, proven_tx_id ASC",
        )
        .bind(block_hash)
        .fetch_all(self.pool())
        .await?;
        readable(&rows, anchor_from_row)
    }

    pub(super) async fn find_proven_txs_in_heights_impl(
        &self,
        min_height: u32,
        max_height: u32,
    ) -> Result<Vec<ProvenTxAnchor>> {
        let rows = sqlx::query(
            "SELECT proven_tx_id, txid, height, block_hash, merkle_root FROM proven_txs WHERE typeof(height) = 'integer' AND height >= ? AND height <= ? ORDER BY height ASC, proven_tx_id ASC",
        )
        .bind(i64::from(min_height))
        .bind(i64::from(max_height))
        .fetch_all(self.pool())
        .await?;
        readable(&rows, anchor_from_row)
    }

    pub(super) async fn ingest_push_proof_impl(
        &self,
        txid: &str,
        merkle_path: &[u8],
        block_height: u32,
        block_hash: &str,
    ) -> Result<Option<ProofIngestOutcome>> {
        // Same funnel as the webhook path: BUMP parse → compute root →
        // ChainTracker validation → proven_txs insert → complete records.
        self.ingest_merkle_proof(txid, merkle_path, block_height, block_hash, None)
            .await
            .map(Some)
    }
}
