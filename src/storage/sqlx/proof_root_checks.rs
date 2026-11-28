//! Which stored proofs had their root checked (migration 005, P0-1).
//!
//! A `proven_txs` row is CHECKED when `proof_root_checks` holds a record for
//! its txid at its height with the root its stored `merkle_path` computes.
//! The store funnel writes the record for every proof it stores (it is
//! reached only after a ChainTracker confirmed the root); rows written before
//! migration 005 and rows merged by sync have none. The BEEF walk checks an
//! unchecked row once, when it reads it, and demotes it when the tracker
//! refutes it.

use bsv_rs::transaction::{ChainTracker, MerklePath};
use sqlx::{Pool, Sqlite, SqliteConnection};

use crate::Result;

/// The migration that creates `proof_root_checks`.
pub const MIGRATION_005_PROOF_ROOT_CHECKS_SQL: &str =
    include_str!("migrations/005_proof_root_checks.sql");

/// Name of migration 005, as `StorageSqlx::migrate` reports it.
pub const MIGRATION_005_PROOF_ROOT_CHECKS_NAME: &str = "005_proof_root_checks";

/// Make sure the `proof_root_checks` table exists (migration 005;
/// idempotent). Called on `make_available()`, so a database created before
/// 005 gets the table the next time it is opened.
pub(crate) async fn ensure_proof_root_checks_schema(pool: &Pool<Sqlite>) -> Result<()> {
    super::broadcast_seen::apply_migration_sql(
        pool,
        MIGRATION_005_PROOF_ROOT_CHECKS_NAME,
        MIGRATION_005_PROOF_ROOT_CHECKS_SQL,
    )
    .await
}

/// Record that a ChainTracker confirmed `merkle_root` at `height` for `txid`.
pub(crate) async fn record_root_checked_on(
    conn: &mut SqliteConnection,
    txid: &str,
    height: u32,
    merkle_root: &str,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO proof_root_checks (txid, height, merkle_root, checked_at) VALUES (?, ?, ?, ?) \
         ON CONFLICT(txid) DO UPDATE SET height = excluded.height, merkle_root = excluded.merkle_root, checked_at = excluded.checked_at",
    )
    .bind(txid)
    .bind(height as i64)
    .bind(merkle_root.to_ascii_lowercase())
    .bind(chrono::Utc::now())
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Was `merkle_root` at `height` for `txid` confirmed by a ChainTracker?
pub(crate) async fn root_checked_on(
    conn: &mut SqliteConnection,
    txid: &str,
    height: u32,
    merkle_root: &str,
) -> Result<bool> {
    let found: Option<(i64,)> = sqlx::query_as(
        "SELECT 1 FROM proof_root_checks WHERE txid = ? AND height = ? AND merkle_root = ?",
    )
    .bind(txid)
    .bind(height as i64)
    .bind(merkle_root.to_ascii_lowercase())
    .fetch_optional(&mut *conn)
    .await?;
    Ok(found.is_some())
}

/// Drop `txid`'s record (its proof row is being deleted).
pub(crate) async fn forget_root_check_on(conn: &mut SqliteConnection, txid: &str) -> Result<()> {
    sqlx::query("DELETE FROM proof_root_checks WHERE txid = ?")
        .bind(txid)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// The bytes of the stored proof row of `txid`; `None` where no row is
/// held.
async fn stored_row_bytes_on(conn: &mut SqliteConnection, txid: &str) -> Result<Option<Vec<u8>>> {
    Ok(
        sqlx::query_scalar("SELECT raw_tx FROM proven_txs WHERE txid = ? AND raw_tx IS NOT NULL")
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?,
    )
}

/// The root `merkle_path` proves for the stored proof row of `txid`, by
/// the row's own bytes ([`crate::proof_leaf::proven_by`], BRC-237): `None`
/// where the row's bytes are exactly 64 long or do not hash to `txid`,
/// where no row is held, or where the path computes no root for it.
pub(crate) async fn stored_row_root_on(
    conn: &mut SqliteConnection,
    txid: &str,
    merkle_path: &MerklePath,
) -> Result<Option<String>> {
    let raw = stored_row_bytes_on(&mut *conn, txid).await?;
    Ok(raw.and_then(|raw| crate::proof_leaf::proven_by(&raw, txid, merkle_path)))
}

/// The root `merkle_path` proves for `txid` by the stored proof row's own
/// bytes where one is held, else by `held_raw` (the read check's bytes).
async fn proved_root_on(
    conn: &mut SqliteConnection,
    txid: &str,
    merkle_path: &MerklePath,
    held_raw: Option<&[u8]>,
) -> Result<Option<String>> {
    Ok(match stored_row_bytes_on(&mut *conn, txid).await? {
        Some(raw) => crate::proof_leaf::proven_by(&raw, txid, merkle_path),
        None => held_raw.and_then(|raw| crate::proof_leaf::proven_by(raw, txid, merkle_path)),
    })
}

/// Is the stored proof `merkle_path` for `txid` a checked one? A path whose
/// root cannot be computed is never checked, and neither is a row whose
/// own bytes the path does not prove ([`stored_row_root_on`]): a stored row
/// of a 64-byte transaction is not a checked proof whatever record stands.
pub(crate) async fn stored_proof_checked_on(
    conn: &mut SqliteConnection,
    txid: &str,
    merkle_path: &MerklePath,
) -> Result<bool> {
    let Some(root) = stored_row_root_on(&mut *conn, txid, merkle_path).await? else {
        return Ok(false);
    };
    root_checked_on(conn, txid, merkle_path.block_height, &root).await
}

/// What the one-time read check of an UNCHECKED stored proof found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadCheck {
    /// The row already carries a record: nothing asked.
    AlreadyChecked,
    /// The tracker confirmed the root; the record was written.
    Confirmed,
    /// The tracker refuted the root; the row was demoted.
    Demoted,
    /// No tracker, a tracker fault, or a root that does not compute: the
    /// row is left as it was, unchecked, for the next read.
    Undecided,
    /// The path proves nothing for the row's own bytes (exactly 64 long,
    /// or not the txid's; BRC-237, `proof_leaf`): no tracker asked, no
    /// record written, the row left as it is. The reader goes the way it
    /// goes for a transaction with no path.
    ProvesNothing,
}

impl ReadCheck {
    /// The verdict where the path proves nothing for the row's own bytes:
    /// `Undecided` when it computes no root for `txid` at all (as before
    /// the bytes were read), else `ProvesNothing`.
    fn unproven(merkle_path: &MerklePath, txid: &str) -> Self {
        match crate::txid_text::root_text(merkle_path, txid) {
            Some(_) => ReadCheck::ProvesNothing,
            None => ReadCheck::Undecided,
        }
    }

    /// May a store (compaction writing a proof into a BEEF it keeps or
    /// sends) attach this proof? Only a root a tracker confirmed, now or
    /// before: the ingest's own rule, which refuses with no tracker
    /// (`TrackerUnavailable`) and on a tracker fault (`TrackerError`) as it
    /// does on a refutation (P0-1c).
    pub(crate) fn may_store(self) -> bool {
        matches!(self, ReadCheck::AlreadyChecked | ReadCheck::Confirmed)
    }
}

/// Check an unchecked stored proof once against `tracker`: on a
/// confirmation record it, on a refutation demote the row (the transaction
/// is unproven again, its bytes kept; see `demote_stale_proof_on`). A row
/// that was never checked carries no evidence, so the tracker's refutation
/// alone demotes it; a CHECKED row that the tracker later refutes is a
/// reorg, the reorg and review tasks' business, and is not touched here.
///
/// Reads on the caller's connection (a reader); the tracker is asked with no
/// lock held, and the record or the demotion is written afterwards through
/// `writer` (the demotion in one `BEGIN IMMEDIATE` transaction). The caller
/// must not hold the writer. With no `writer` (the caller holds the write
/// lock and its tracker answers from what it checked before taking it) the
/// verdict is returned and nothing is written.
///
/// The bytes the path must prove: the stored proof row's own where one is
/// held; where none is (a path the reader found inside a stored bundle,
/// the transaction's own proof row not stored yet), `held_raw`, the bytes
/// the reader holds beside the path. With neither, the path proves
/// nothing here.
pub(crate) async fn check_unchecked_stored_proof_on(
    conn: &mut SqliteConnection,
    writer: Option<&Pool<Sqlite>>,
    tracker: Option<&dyn ChainTracker>,
    txid: &str,
    merkle_path: &MerklePath,
    held_raw: Option<&[u8]>,
) -> Result<ReadCheck> {
    if stored_proof_checked_on(&mut *conn, txid, merkle_path).await? {
        return Ok(ReadCheck::AlreadyChecked);
    }
    let Some(root) = proved_root_on(&mut *conn, txid, merkle_path, held_raw).await? else {
        return Ok(ReadCheck::unproven(merkle_path, txid));
    };
    let Some(tracker) = tracker else {
        return Ok(ReadCheck::Undecided);
    };
    let answer = tracker
        .is_valid_root_for_height(&root, merkle_path.block_height)
        .await;
    write_verdict(writer, txid, merkle_path.block_height, &root, answer).await
}

/// The read check's writes for the tracker's `answer` on `root` at
/// `height`: the record on a confirmation, the demotion on a refutation
/// (none with no `writer`), nothing on a fault.
async fn write_verdict(
    writer: Option<&Pool<Sqlite>>,
    txid: &str,
    height: u32,
    root: &str,
    answer: std::result::Result<bool, bsv_rs::transaction::ChainTrackerError>,
) -> Result<ReadCheck> {
    match answer {
        Ok(true) => {
            let Some(writer) = writer else {
                return Ok(ReadCheck::Confirmed);
            };
            let mut w = super::storage_sqlx::acquire_writer(writer).await?;
            record_root_checked_on(&mut w, txid, height, root).await?;
            tracing::info!(
                txid = %txid,
                height = height,
                marker = "unchecked_proof_confirmed",
                "read check: a stored proof that was never checked is confirmed by the chain tracker"
            );
            Ok(ReadCheck::Confirmed)
        }
        Ok(false) => {
            let Some(writer) = writer else {
                return Ok(ReadCheck::Demoted);
            };
            let mut wtx = super::storage_sqlx::begin_immediate(writer).await?;
            super::storage_sqlx::demote_stale_proof_on(&mut wtx, txid).await?;
            super::storage_sqlx::commit(wtx).await?;
            tracing::warn!(
                txid = %txid,
                height = height,
                marker = "unchecked_proof_demoted",
                "read check: a stored proof that was never checked is refuted by the chain tracker; demoted, the transaction is unproven again"
            );
            Ok(ReadCheck::Demoted)
        }
        Err(e) => {
            tracing::debug!(
                txid = %txid,
                height = height,
                error = %e,
                "read check: the chain tracker could not answer; the unchecked proof is left for the next read"
            );
            Ok(ReadCheck::Undecided)
        }
    }
}
