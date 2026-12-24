use super::super::abort_recovery::note_request_on;
use super::super::proof_completion::CheckedProof;
use super::super::request_words::{self, spellings};
use super::super::unmined_cause::{row_read_on, UnminedCause};
use super::history_off_schedule;
use super::list_outputs::{bind_all, push_page};
use super::{
    append_req_history_note, commit, FindProvenTxReqsArgs, MerklePath, Result, Row, StorageSqlx,
    TableProvenTxReq,
};

/// Upper bound on the proof-less `transactions` rows ONE
/// [`StorageSqlx::adopt_unproven_transactions`] pass turns into
/// `proven_tx_reqs`. A backlog drains over successive passes (every
/// new-header trigger / fallback tick of `CheckForProofs`); the bound keeps
/// a single pass' write burst small and its runtime predictable.
pub const ADOPT_UNPROVEN_TX_LIMIT: i64 = 200;

/// Summary of one [`StorageSqlx::adopt_unproven_transactions`] pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct UnprovenAdoption {
    /// `transactions.proven_tx_id` links written from an EXISTING
    /// `proven_txs` row — the proof was already stored (by any path) and
    /// only the link was missing; no fetch is needed for these.
    pub linked_from_proven_txs: u64,
    /// `proven_tx_reqs` rows created (`'unmined'`) for proof-less
    /// transactions that had NO req at all — the rows every proof path
    /// was blind to.
    pub reqs_created: u64,
}

/// What an adoption rests on: the `word` its transaction reads, or nothing
/// said in a store of one user.
async fn adoption_cause_on(
    conn: &mut sqlx::SqliteConnection,
    word: String,
) -> Result<UnminedCause> {
    Ok(if super::holds_several_users_on(conn).await? {
        UnminedCause::RowRead(word)
    } else {
        UnminedCause::NobodyElse
    })
}

/// A request's `notify` with the ids of `held` (a JSON array) alone, any
/// other key kept; `{}` where nothing is left or it does not read.
pub(in crate::storage::sqlx) fn notify_of(notify: &str, held: &str) -> Result<String> {
    let held: Vec<i64> = serde_json::from_str(held)?;
    let mut stored: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(notify).unwrap_or_default();
    if let Some(ids) = stored.remove("transactionIds") {
        let ids = ids.as_array().into_iter().flatten();
        let own: Vec<i64> = ids
            .filter_map(serde_json::Value::as_i64)
            .filter(|id| held.contains(id))
            .collect();
        if !own.is_empty() {
            stored.insert("transactionIds".into(), own.into());
        }
    }
    Ok(serde_json::Value::Object(stored).to_string())
}

impl StorageSqlx {
    // =========================================================================
    // ProvenTxReq Repository
    // =========================================================================

    /// Every user's proof requests: the store's own passes read it.
    pub async fn find_proven_tx_reqs_internal(
        &self,
        args: &FindProvenTxReqsArgs,
    ) -> Result<Vec<TableProvenTxReq>> {
        self.read_proven_tx_reqs(None, args).await
    }

    /// The proof requests of the transactions `user_id` holds, whatever
    /// their status, each `notify` naming that user's transactions alone.
    pub(super) async fn find_proven_tx_reqs_of(
        &self,
        user_id: i64,
        args: &FindProvenTxReqsArgs,
    ) -> Result<Vec<TableProvenTxReq>> {
        self.read_proven_tx_reqs(Some(user_id), args).await
    }

    async fn read_proven_tx_reqs(
        &self,
        user_id: Option<i64>,
        args: &FindProvenTxReqsArgs,
    ) -> Result<Vec<TableProvenTxReq>> {
        let mut sql = String::from(
            "SELECT proven_tx_req_id, proven_tx_id, txid, status, attempts, history, \
             notified, raw_tx, input_beef, batch, notify, created_at, updated_at",
        );
        // A lookup a request: made only for the user whose ids it cuts to.
        if user_id.is_some() {
            sql.push_str(
                ", (SELECT json_group_array(t.transaction_id) FROM transactions t \
                 WHERE t.txid IN (proven_tx_reqs.txid, upper(proven_tx_reqs.txid)) \
                 AND t.user_id = ?) AS held",
            );
        }
        sql.push_str(" FROM proven_tx_reqs WHERE 1=1");

        if let Some(ref statuses) = args.status {
            if !statuses.is_empty() {
                let placeholders: Vec<&str> = statuses
                    .iter()
                    .flat_map(|s| spellings(*s))
                    .map(|_| "?")
                    .collect();
                sql.push_str(&format!(" AND status IN ({})", placeholders.join(",")));
            }
        }

        if let Some(ref txids) = args.txids {
            if !txids.is_empty() {
                let placeholders: Vec<&str> = txids.iter().map(|_| "?").collect();
                sql.push_str(&format!(" AND txid IN ({})", placeholders.join(",")));
            }
        }

        if args.base.since.is_some() {
            sql.push_str(" AND updated_at > ?");
        }

        if user_id.is_some() {
            sql.push_str(
                " AND EXISTS (SELECT 1 FROM transactions t WHERE t.user_id = ? \
                 AND t.txid IN (proven_tx_reqs.txid, upper(proven_tx_reqs.txid)))",
            );
        }

        // Order
        if args.base.order_descending.unwrap_or(false) {
            sql.push_str(" ORDER BY updated_at DESC");
        } else {
            sql.push_str(" ORDER BY updated_at ASC");
        }

        // Pagination
        let page = push_page(&mut sql, args.base.paged.as_ref());

        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
        if let Some(user_id) = user_id {
            query = query.bind(user_id);
        }

        if let Some(ref statuses) = args.status {
            for word in statuses.iter().flat_map(|s| spellings(*s)) {
                query = query.bind(*word);
            }
        }

        if let Some(ref txids) = args.txids {
            for txid in txids {
                query = query.bind(txid);
            }
        }

        if let Some(ref since) = args.base.since {
            query = query.bind(since);
        }

        if let Some(user_id) = user_id {
            query = query.bind(user_id);
        }
        let rows = bind_all(query, page).fetch_all(&self.reader).await?;

        let mut reqs = Vec::new();
        for row in rows {
            let word: String = row.get("status");

            let notified_val: i32 = row.get("notified");
            let notify: String = row.try_get("notify").unwrap_or_default();

            reqs.push(TableProvenTxReq {
                proven_tx_req_id: row.get("proven_tx_req_id"),
                txid: row.get("txid"),
                status: request_words::read(&word),
                attempts: row.get("attempts"),
                history: row.get("history"),
                notified: notified_val != 0,
                notify: match user_id {
                    Some(_) => notify_of(&notify, &row.try_get::<String, _>("held")?)?,
                    None => notify,
                },
                raw_tx: row.try_get("raw_tx").ok().flatten(),
                input_beef: row.try_get("input_beef").ok().flatten(),
                proven_tx_id: row.get("proven_tx_id"),
                batch: row.try_get("batch").ok(),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            });
        }

        Ok(reqs)
    }
    /// Bring every proof-less spendable transaction back into the
    /// `CheckForProofs` eligible set (the bsv-wallet-cli receive-proof
    /// gap, 2026-08-29).
    ///
    /// ## The gap
    ///
    /// `synchronize_transaction_statuses` walks `proven_tx_reqs` ONLY. A
    /// `transactions` row that is `'completed'` (or `'unproven'`) with
    /// `proven_tx_id IS NULL` and NO req is invisible to it — and to every
    /// other proof path — forever. Before 0.3.52 `internalize_action` wrote
    /// exactly that shape for every internalized coin (status `'completed'`
    /// from `has_proof` alone, no `proven_tx_id`, no req; issue #8), so a
    /// wallet that received coins on those releases carries spendable
    /// outputs whose transactions can never be proven. Measured on the
    /// LOW e2e fleet wallets: dozens of such rows per wallet, still
    /// holding live outputs. The symptom downstream: every BEEF built on
    /// one of those coins drags the whole raw ancestry (no BUMP truncates
    /// it), so BEEF handoffs grow without bound and ARC fee-rejects the
    /// package (the 2026-07 "465 fee too low" incident shape).
    ///
    /// 0.3.52 restored `completed ⇒ proven` for NEW internalizes; this
    /// pass repairs the rows that predate it and any future producer that
    /// slips — a self-healing task rather than a one-shot migration, so a
    /// regression re-heals on the next tick instead of accumulating.
    ///
    /// ## What one pass does (bounded, idempotent, additive)
    ///
    /// 1. **Link.** A `transactions` row whose txid ALREADY has a
    ///    `proven_txs` row this store has CHECKED (`CheckedProof::read_on`:
    ///    the path proves the row's own bytes, never exactly 64 of them,
    ///    BRC-237, and `proof_root_checks` records its root) gets
    ///    `proven_tx_id` linked and `'completed'`; any proof-eligible req
    ///    for it (`unmined`/`unknown`/`callback`/`sending`/`unconfirmed`)
    ///    is completed with the same link so it leaves the eligible set.
    ///    Beside a proof row that is not checked (one a sync merged, one of
    ///    64 bytes) nothing is linked and no word moves: the req asks for
    ///    the proof as any does, and the ingest links it; a `'completed'`
    ///    req that no check can complete on (it names no proof row, or one
    ///    whose path computes no root for the txid) is made to ask again. No
    ///    header is read here.
    /// 2. **Adopt.** For up to [`ADOPT_UNPROVEN_TX_LIMIT`] remaining
    ///    proof-less rows (status `'completed'`/`'unproven'`, a txid, NO
    ///    req), create the req as `'unmined'` with the row's bytes, else the
    ///    held proof row's (with neither, none is created), the row's word
    ///    noted as what it rests on (`unmined_cause`) — "broadcast
    ///    externally, awaiting a proof", the same status the nosend-merge
    ///    path uses for an externally-broadcast tx. From here the ordinary
    ///    triage → fetch → [`StorageSqlx::ingest_merkle_proof`] flow owns
    ///    it: a mined tx gets its BUMP and the link on a later pass; a tx
    ///    the chain never saw is triaged `missing` every pass, exactly as
    ///    an ordinary `'unmined'` req of a never-mined tx is today.
    ///
    /// Statuses are otherwise untouched: a `'completed'` row stays
    /// spendable while its proof is fetched (coin selection accepts both
    /// `completed` and `unproven`), and a row that has ANY req — even a
    /// `'nosend'` one (the release-pin flow) or a terminal `'invalid'` —
    /// is left to that req's owner. `review_status` remains the
    /// tx↔req status-mismatch repair; this pass only covers the case it
    /// cannot see (no req to mismatch against).
    pub async fn adopt_unproven_transactions(&self) -> Result<UnprovenAdoption> {
        let now = chrono::Utc::now();
        let mut out = UnprovenAdoption::default();

        // 1. Link from a checked proof. Rows in the eligible statuses
        //    only — a 'failed'/'nosend' row is not made 'completed' by the
        //    existence of a proof row somebody else wrote for the same txid.
        //    Judged on a reader first, so a pass with nothing to link takes
        //    no write; then again inside the write that completes.
        let beside_a_proof: Vec<(i64, String, i64, Vec<u8>)> = sqlx::query_as(
            r#"
            SELECT t.transaction_id, t.txid, p.proven_tx_id, p.merkle_path
            FROM transactions t
            JOIN proven_txs p ON p.txid = t.txid
            WHERE t.proven_tx_id IS NULL
              AND t.status IN ('completed', 'unproven')
            ORDER BY t.transaction_id ASC
            "#,
        )
        .fetch_all(self.pool())
        .await?;
        let mut checked = Vec::new();
        let mut unchecked = Vec::new();
        if !beside_a_proof.is_empty() {
            let mut conn = self.pool().acquire().await?;
            for (transaction_id, txid, proven_tx_id, merkle_path) in beside_a_proof {
                if CheckedProof::read_on(&mut conn, &txid, proven_tx_id)
                    .await?
                    .is_some()
                {
                    checked.push((transaction_id, txid, proven_tx_id));
                } else {
                    let checkable = MerklePath::from_binary(&merkle_path)
                        .is_ok_and(|path| crate::txid_text::root_text(&path, &txid).is_some());
                    unchecked.push((txid, checkable));
                }
            }
        }
        if !checked.is_empty() {
            let mut wtx = self.write_tx().await?;
            for (transaction_id, txid, proven_tx_id) in &checked {
                if CheckedProof::read_on(&mut wtx, txid, *proven_tx_id)
                    .await?
                    .is_none()
                {
                    continue;
                }
                out.linked_from_proven_txs += sqlx::query(
                    r#"
                    UPDATE transactions
                    SET proven_tx_id = ?, status = 'completed', updated_at = ?
                    WHERE transaction_id = ? AND txid = ?
                      AND proven_tx_id IS NULL
                      AND status IN ('completed', 'unproven')
                    "#,
                )
                .bind(proven_tx_id)
                .bind(now)
                .bind(transaction_id)
                .bind(txid)
                .execute(&mut *wtx)
                .await?
                .rows_affected();
                // Retire the proof-eligible req (if any) with the same link so
                // the next triage does not re-fetch a proof we already hold.
                sqlx::query(
                    r#"
                    UPDATE proven_tx_reqs
                    SET status = 'completed', proven_tx_id = ?, updated_at = ?
                    WHERE txid = ?
                      AND proven_tx_id IS NULL
                      AND status IN ('unmined', 'unknown', 'callback', 'sending', 'unconfirmed')
                    "#,
                )
                .bind(proven_tx_id)
                .bind(now)
                .bind(txid)
                .execute(&mut *wtx)
                .await?;
            }
            commit(wtx).await?;
        }

        // A req that reads 'completed' beside such a row is asked by nobody:
        // where it names no proof row, or the one held has a path that
        // computes no root for the txid (so no check can complete on it), it
        // asks again. One that names a row whose path does is the status
        // review's to check.
        for (txid, checkable) in unchecked {
            const ASKS_AGAIN: &str = "txid = ? AND status = 'completed' \
                 AND (proven_tx_id IS NULL OR NOT ?) \
                 AND EXISTS (SELECT 1 FROM transactions t WHERE t.txid = proven_tx_reqs.txid \
                             AND t.proven_tx_id IS NULL AND t.status IN ('completed', 'unproven'))";
            let found: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT proven_tx_req_id FROM proven_tx_reqs WHERE {ASKS_AGAIN}"
            )))
            .bind(&txid)
            .bind(checkable)
            .fetch_optional(self.pool())
            .await?;
            if found.is_none() {
                continue;
            }
            let mut wtx = self.write_tx().await?;
            let asks = sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE proven_tx_reqs SET status = 'unmined', proven_tx_id = NULL, updated_at = ?, \
                 history = {} WHERE {ASKS_AGAIN}",
                history_off_schedule!()
            )))
            .bind(now)
            .bind(&txid)
            .bind(checkable)
            .execute(&mut *wtx)
            .await?
            .rows_affected();
            if asks > 0 {
                if let Some(word) = row_read_on(&mut wtx, &txid).await? {
                    if let Some(note) = adoption_cause_on(&mut wtx, word).await?.note(now) {
                        note_request_on(&mut wtx, &txid, note).await?;
                    }
                }
            }
            commit(wtx).await?;
        }

        // 2. Adopt the req-less remainder, bounded per pass.
        type Candidate = (i64, String, String, Vec<u8>, Option<Vec<u8>>);
        let candidates: Vec<Candidate> = sqlx::query_as(
            r#"
            SELECT t.transaction_id, t.status, t.txid, COALESCE(t.raw_tx, p.raw_tx), t.input_beef
            FROM transactions t
            LEFT JOIN proven_txs p ON p.txid = t.txid
            WHERE t.proven_tx_id IS NULL
              AND t.txid IS NOT NULL
              AND (t.raw_tx IS NOT NULL OR length(p.raw_tx) > 0)
              AND t.status IN ('completed', 'unproven')
              AND NOT EXISTS (SELECT 1 FROM proven_tx_reqs r WHERE r.txid = t.txid)
            ORDER BY t.transaction_id ASC
            LIMIT ?
            "#,
        )
        .bind(ADOPT_UNPROVEN_TX_LIMIT)
        .fetch_all(self.pool())
        .await?;

        for (transaction_id, word, txid, raw_tx, input_beef) in candidates {
            // The word the request rests on is on its history, and the row
            // still reads it in this write.
            let cause = {
                let mut conn = self.pool().acquire().await?;
                adoption_cause_on(&mut conn, word.clone()).await?
            };
            let history = cause.note(now).map_or_else(
                || "{}".to_string(),
                |note| append_req_history_note("{}", note),
            );
            // `txid` is UNIQUE on proven_tx_reqs, so OR IGNORE makes the
            // adoption atomic against any concurrent creator (a req that
            // appeared since the SELECT keeps its own owner/status).
            let created = sqlx::query(
                r#"
                INSERT OR IGNORE INTO proven_tx_reqs
                    (txid, status, attempts, history, notify, notified, raw_tx, input_beef, created_at, updated_at)
                SELECT ?, 'unmined', 0, ?, '{}', 0, ?, ?, ?, ?
                WHERE EXISTS (SELECT 1 FROM transactions WHERE transaction_id = ? AND status = ?)
                "#,
            )
            .bind(&txid)
            .bind(history)
            .bind(&raw_tx)
            .bind(&input_beef)
            .bind(now)
            .bind(now)
            .bind(transaction_id)
            .bind(&word)
            .execute(&mut *self.writer_conn().await?)
            .await?
            .rows_affected();
            if created > 0 {
                out.reqs_created += 1;
                tracing::debug!(
                    txid = %txid,
                    "adopt_unproven_transactions: created 'unmined' proven_tx_req for a proof-less transaction"
                );
            }
        }

        Ok(out)
    }
}
