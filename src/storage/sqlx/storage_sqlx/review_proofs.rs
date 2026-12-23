//! THE STATUS REVIEW'S PASS OVER HELD PROOFS: a proof row this store holds,
//! beside a row or a request of its txid whose word does not agree with it.
//! A word moves only on a proof this store has checked against its own
//! headers (the keeper's readings 19 and 23 of section 30: a wallet credits,
//! and offers, only on a proof it checked). Four kinds, by the request:
//!
//! - INVALID: the request reads `invalid` and no row of the txid is
//!   `failed`. The proof is evidence and the word is not, so check 1 fails
//!   no transaction beside a proof row; it is judged here. A txid with a
//!   `failed` row is the unfail task's.
//! - COMPLETED: the request reads `completed` and links the proof row,
//!   beside a row that is not `completed`.
//! - LINKED: a row that is not `completed` links the proof row, beside no
//!   request or one whose word no proof, send or unfail task asks
//!   (`nosend`, `doubleSpend`, `notFound`, `invalid` beside a `failed` row);
//!   or a row that reads `unproven` has no request at all, linked or not.
//! - WAITING: the request waits to be sent, or is kept from it, and
//!   transactions of more than one user name the txid. A proof one of them brought counts for nobody until
//!   it is checked: here, and ahead of the send of that request
//!   (`check_waiting_proof`), so a mined transaction is not posted again.
//!
//! Each proof is checked the way this line checks an unchecked stored proof
//! everywhere (`proof_root_checks::check_unchecked_stored_proof_on`): the
//! tracker is asked with no lock and no write transaction held. Then one
//! write per txid, in which everything is read again (the kind, the
//! request's word, the proof row's height and path, every transaction row
//! at the word it was read at); anything moved, nothing is written and a
//! later pass reads it afresh:
//!
//! - CHECKED (a root-check record for the root its path computes, already
//!   or confirmed now): the record (when new), the completion of every row
//!   (`proof_completion::complete_on_proof`) and of the request, with the
//!   note `invalidRequestProofStands` or `linkedProofCompletesRequest`
//!   where its word moved. A LINKED proof checked before the pass, beside a
//!   `failed` row and an `invalid` request, is left to the unfail task.
//! - REFUTED (the tracker says the root is not at that height): INVALID and
//!   COMPLETED are demoted as every refuted unchecked proof is
//!   (`demote_stale_proof_on`: the live rows that link it `unproven`, the
//!   request `unmined` for a live row, `stale_proofs::live_rows_on`).
//!   LINKED and WAITING (`demote_linked_proof_on`): the proof row and its record go and
//!   the link is cleared, and the row keeps its word. For a live row of the
//!   txid an `invalid` request asks again (`unmined`) and one that asks is
//!   made where the txid holds none; any other request keeps its word.
//! - UNDECIDED (no tracker, a tracker fault, a path that does not parse or
//!   compute), or a path that proves nothing (a held copy of the transaction
//!   is exactly 64 bytes long): no write taken; the same at a later pass.
//!
//! THE BOUNDS of one pass: [`HEADERS_PER_PASS`] header reads, since each is
//! a call to the header service, and [`ROWS_PER_PASS`] proof rows looked at,
//! since a row that can never leave the set (a path that computes no root)
//! costs a read at every pass. The order is the proof row's number, from
//! where the last pass that met a bound stopped and round once
//! (`monitor_state`, `invalid_beside_proof_cursor`), so no candidate holds
//! its place for good: one behind N others is looked at within
//! ceil((N + 1) / 100) passes where each costs a header read. A pass that
//! meets no bound looked at every candidate and leaves the cursor.

use std::fmt::Write as _;

use bsv_rs::transaction::MerklePath;

use super::super::super::abort_recovery::note_request_on;
use super::super::super::monitor_state::{read_review_cursor_on, write_review_cursor_on};
use super::super::super::proof_completion::{complete_on_proof, CheckedProof};
use super::super::super::proof_root_checks::{
    check_unchecked_stored_proof_on, record_root_checked_on, ReadCheck,
};
use super::super::{commit, demote_linked_proof_on, demote_stale_proof_on, Result, StorageSqlx};

/// At most this many header reads a pass.
const HEADERS_PER_PASS: usize = 100;

/// At most this many candidate proof rows looked at a pass.
const ROWS_PER_PASS: usize = 1_000;

/// Candidates read from the store at a time.
const PAGE: usize = 100;

/// Every candidate of the pass (see the module), with its kind, each row
/// decided by indexed reads of its txid alone: a list of txids to narrow by
/// would be built again for every candidate read.
const CANDIDATES: &str = "SELECT * FROM ( \
     SELECT p.txid, p.proven_tx_id, p.height, p.merkle_path, r.status AS word, CASE \
       WHEN r.status = 'invalid' \
        AND EXISTS (SELECT 1 FROM transactions t WHERE t.txid = p.txid) \
        AND NOT EXISTS (SELECT 1 FROM transactions t \
                        WHERE t.txid = p.txid AND t.status = 'failed') THEN 'invalid' \
       WHEN r.status = 'completed' AND r.proven_tx_id = p.proven_tx_id \
        AND EXISTS (SELECT 1 FROM transactions t \
                    WHERE t.txid = p.txid AND t.status <> 'completed') THEN 'completed' \
       WHEN (r.status IS NULL OR r.status NOT IN ('completed', 'unmined', 'unknown', \
              'callback', 'sending', 'unconfirmed', 'unsent', 'unfail')) \
        AND EXISTS (SELECT 1 FROM transactions t \
                    WHERE t.txid = p.txid AND t.status <> 'completed' \
                      AND (t.proven_tx_id = p.proven_tx_id \
                           OR (r.status IS NULL AND t.status = 'unproven'))) THEN 'linked' \
       WHEN r.status IN ('unsent', 'sending', 'nosend') \
        AND (SELECT COUNT(DISTINCT t.user_id) FROM transactions t WHERE t.txid = p.txid) > 1 \
         THEN 'waiting' \
       END AS kind \
     FROM proven_txs p LEFT JOIN proven_tx_reqs r ON r.txid = p.txid \
   ) WHERE kind IS NOT NULL";

/// Why a proof row is a candidate (see the module).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Invalid,
    Completed,
    Linked,
    Waiting,
}

/// One candidate, as read before the tracker is asked.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Candidate {
    kind: Kind,
    txid: String,
    proven_tx_id: i64,
    height: i64,
    path: Vec<u8>,
    /// The request's word, `None` where the txid holds no request.
    word: Option<String>,
    /// Every transaction row of the txid with its word.
    rows: Vec<(i64, String)>,
}

impl Candidate {
    /// The unfail task's: it recovers the `failed` row, and the proof task
    /// then completes every row.
    fn is_the_unfail_tasks(&self) -> bool {
        self.word.as_deref() == Some("invalid") && self.rows.iter().any(|(_, s)| s == "failed")
    }
}

/// What the pass did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(in crate::storage::sqlx::storage_sqlx) struct ProofPass {
    /// Transaction rows completed on a checked proof.
    pub(in crate::storage::sqlx::storage_sqlx) completed: usize,
    /// `invalid` requests completed beside a checked proof.
    pub(in crate::storage::sqlx::storage_sqlx) invalid_stood: usize,
}

/// The candidate `proven_tx_id` as it reads now, on `conn`.
async fn read_candidate(
    conn: &mut sqlx::SqliteConnection,
    proven_tx_id: i64,
) -> Result<Option<Candidate>> {
    type Read = (String, i64, i64, Vec<u8>, Option<String>, String);
    let read: Option<Read> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "{CANDIDATES} AND proven_tx_id = ?"
    )))
    .bind(proven_tx_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((txid, proven_tx_id, height, path, word, kind)) = read else {
        return Ok(None);
    };
    let rows: Vec<(i64, String)> = sqlx::query_as(
        "SELECT transaction_id, status FROM transactions WHERE txid = ? ORDER BY transaction_id",
    )
    .bind(&txid)
    .fetch_all(&mut *conn)
    .await?;
    Ok(Some(Candidate {
        kind: match kind.as_str() {
            "invalid" => Kind::Invalid,
            "completed" => Kind::Completed,
            "waiting" => Kind::Waiting,
            _ => Kind::Linked,
        },
        txid,
        proven_tx_id,
        height,
        path,
        word,
        rows,
    }))
}

/// A candidate as read, the verdict on its proof and the root its path
/// computes.
type Asked = (Candidate, ReadCheck, Option<String>);

/// The request of a candidate whose proof stands, `completed` with the link
/// and a note of its former word; nothing where it reads `completed` or the
/// txid holds none.
async fn complete_request_on(
    conn: &mut sqlx::SqliteConnection,
    read: &Candidate,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    let Some(was) = read.word.as_deref().filter(|w| *w != "completed") else {
        return Ok(());
    };
    let what = match read.kind {
        Kind::Invalid => "invalidRequestProofStands",
        _ => "linkedProofCompletesRequest",
    };
    sqlx::query(
        "UPDATE proven_tx_reqs SET status = 'completed', proven_tx_id = ?, updated_at = ? \
         WHERE txid = ?",
    )
    .bind(read.proven_tx_id)
    .bind(now)
    .bind(&read.txid)
    .execute(&mut *conn)
    .await?;
    note_request_on(
        conn,
        &read.txid,
        serde_json::json!({
            "when": now.to_rfc3339(),
            "what": what,
            "why": "a proof this store checked against its own headers stands against the request's word",
            "was": was,
            "height": read.height,
        }),
    )
    .await?;
    tracing::warn!(
        txid = %read.txid,
        was,
        what,
        marker = "checked_proof_completes_request",
        "review_status: a transaction holds a proof this store checked; its request is completed"
    );
    Ok(())
}

impl StorageSqlx {
    /// The candidate read on a reader and its proof checked the way an
    /// unchecked stored proof is checked everywhere (no writer, no lock held
    /// while the tracker is asked).
    async fn read_and_ask(
        &self,
        tracker: Option<&dyn bsv_rs::transaction::ChainTracker>,
        proven_tx_id: i64,
    ) -> Result<Option<Asked>> {
        let mut conn = self.pool().acquire().await?;
        let Some(read) = read_candidate(&mut conn, proven_tx_id).await? else {
            return Ok(None);
        };
        let Ok(path) = MerklePath::from_binary(&read.path) else {
            return Ok(Some((read, ReadCheck::Undecided, None)));
        };
        let verdict =
            check_unchecked_stored_proof_on(&mut conn, None, tracker, &read.txid, &path, None)
                .await?;
        let root = crate::txid_text::root_text(&path, &read.txid);
        Ok(Some((read, verdict, root)))
    }

    /// The one write: everything read again, then the verdict's writes.
    async fn write_verdict(
        &self,
        (read, verdict, root): Asked,
        log: &mut String,
        done: &mut ProofPass,
    ) -> Result<()> {
        let txid = read.txid.as_str();
        let mut tx = self.write_tx().await?;
        // The time of this write, not of the pass.
        let now = chrono::Utc::now();
        if read_candidate(&mut tx, read.proven_tx_id).await?.as_ref() != Some(&read) {
            return Ok(());
        }
        if verdict == ReadCheck::Demoted {
            // A record written meanwhile makes the proof a checked one: the
            // reorg and review tasks' business.
            if CheckedProof::read_on(&mut tx, txid, read.proven_tx_id)
                .await?
                .is_some()
            {
                return Ok(());
            }
            match read.kind {
                Kind::Linked | Kind::Waiting => demote_linked_proof_on(&mut tx, txid).await?,
                Kind::Invalid | Kind::Completed => demote_stale_proof_on(&mut tx, txid).await?,
            };
            commit(tx).await?;
            let _ = writeln!(
                log,
                "Demoted the unchecked proof of {txid}: the chain tracker refutes its root"
            );
            return Ok(());
        }
        if let (ReadCheck::Confirmed, Some(root)) = (verdict, root) {
            let height = u32::try_from(read.height).unwrap_or_default();
            record_root_checked_on(&mut tx, txid, height, &root).await?;
        }
        let Some(proof) = CheckedProof::read_on(&mut tx, txid, read.proven_tx_id).await? else {
            return Ok(());
        };
        complete_on_proof(&mut tx, &proof, now).await?;
        complete_request_on(&mut tx, &read, now).await?;
        commit(tx).await?;
        done.completed += read.rows.iter().filter(|(_, s)| s != "completed").count();
        done.invalid_stood += usize::from(read.kind == Kind::Invalid);
        Ok(())
    }

    /// The proof held beside `txid`'s request that waits to be sent, checked
    /// ahead of its post. Whether the request waits no more: completed on it.
    /// Refuted, the proof goes; undecided, nothing moves; the request is sent.
    pub(in crate::storage::sqlx::storage_sqlx) async fn check_waiting_proof(
        &self,
        txid: &str,
    ) -> Result<bool> {
        let id: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT proven_tx_id FROM ({CANDIDATES}) WHERE txid = ? AND kind = 'waiting'"
        )))
        .bind(txid)
        .fetch_optional(self.pool())
        .await?;
        let Some(id) = id else {
            return Ok(false);
        };
        let tracker = self.get_chain_tracker().await;
        let Some(asked) = self.read_and_ask(tracker.as_deref(), id).await? else {
            return Ok(false);
        };
        if matches!(asked.1, ReadCheck::Undecided | ReadCheck::ProvesNothing) {
            return Ok(false);
        }
        let mut done = ProofPass::default();
        self.write_verdict(asked, &mut String::new(), &mut done)
            .await?;
        Ok(done.completed > 0)
    }

    /// The pass over held proofs of `review_status_impl` (see the module).
    pub(in crate::storage::sqlx::storage_sqlx) async fn review_held_proofs(
        &self,
        log: &mut String,
    ) -> Result<ProofPass> {
        let cursor = read_review_cursor_on(&mut *self.pool().acquire().await?).await?;
        let tracker = self.get_chain_tracker().await;
        let page_sql = format!(
            "SELECT proven_tx_id FROM ({CANDIDATES}) \
             WHERE proven_tx_id > ? AND proven_tx_id <= ? ORDER BY proven_tx_id LIMIT {PAGE}"
        );
        let mut done = ProofPass::default();
        let (mut headers, mut looked) = (0, 0);
        // From the cursor to the end, then from the start to the cursor.
        for (mut after, end) in [(cursor, i64::MAX), (i64::MIN, cursor)] {
            loop {
                let page: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(page_sql.as_str()))
                    .bind(after)
                    .bind(end)
                    .fetch_all(self.pool())
                    .await?;
                let last_page = page.len() < PAGE;
                for proven_tx_id in page {
                    if headers == HEADERS_PER_PASS || looked == ROWS_PER_PASS {
                        let mut conn = self.writer_conn().await?;
                        write_review_cursor_on(&mut conn, after).await?;
                        return Ok(done);
                    }
                    after = proven_tx_id;
                    looked += 1;
                    let Some(asked) = self.read_and_ask(tracker.as_deref(), proven_tx_id).await?
                    else {
                        continue;
                    };
                    let (read, verdict, root) = &asked;
                    let judged = match verdict {
                        ReadCheck::AlreadyChecked => !read.is_the_unfail_tasks(),
                        ReadCheck::Confirmed | ReadCheck::Demoted => {
                            headers += 1;
                            true
                        }
                        ReadCheck::Undecided => {
                            headers += usize::from(tracker.is_some() && root.is_some());
                            false
                        }
                        ReadCheck::ProvesNothing => false,
                    };
                    if judged {
                        self.write_verdict(asked, log, &mut done).await?;
                    }
                }
                if last_page {
                    break;
                }
            }
        }
        Ok(done)
    }
}
