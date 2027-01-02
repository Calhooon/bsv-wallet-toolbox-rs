use super::{Result, StorageSqlx, WalletServices, LOCKED_VERDICT_UNKNOWN};
use crate::storage::sqlx::stored_rows::{self, counted, get, one_more};

use super::super::broadcast_seen::{end_words_on, network_rejects_on};
use super::super::competitor_proof::{TakeApplied, TakeRows};
use super::super::end_record::{EndCause, Why};
use super::super::ended_line::{end_on, give_back_on, mark_lost_on, Ended, With};
use super::super::held::{Held, Lost};
use super::super::process_action::AliveCheck;

/// Outcome of `StorageSqlx::retire_undeliverable_tx`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetireOutcome {
    /// The status service says the tx is known/mined after all — promoted to
    /// `unmined`/`unproven`, nothing released.
    Alive,
    /// Retired: req → the given terminal status, tx → `failed`, its own
    /// outputs unspendable. `restored` inputs are free again in that write: its
    /// own on a competitor's checked proof and on nothing else, and those of an
    /// action never signed that ended with it. No explorer's unspent set
    /// releases an input on this path (bsv-wallet-toolbox-rs #42 point 5).
    /// `kept` inputs stay locked, those of what ended with it among them.
    Retired { restored: u32, kept: u32 },
}

/// What a `StorageSqlx::retire_undeliverable_tx` call stands on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetireBasis<'a> {
    /// No chain evidence in hand: a host's or a broadcaster's verdict that
    /// the transaction never reached the network. A status source holding
    /// it (known/mined) outranks the verdict: promoted, nothing retired.
    Undelivered,
    /// A named competitor's bytes spend one of our inputs and its merkle
    /// path met our header (`competitor_is_proven`): the proof is the word,
    /// and no status source's `known` outranks it (bsv-wallet-toolbox-rs
    /// #42 point 1).
    CompetitorProven {
        /// The competitor's txid.
        competitor: &'a str,
        /// The outpoints of ours the competitor's bytes spend (`txid`,
        /// `vout`): lost to it, locked for good (`spent-proven`).
        lost: &'a [(String, u32)],
        /// Its bytes and checked proof, kept in the write that retires
        /// ours (a `proven_txs` row and its root-check record).
        proof: &'a super::competitors::CheckedCompetitorProof,
    },
}

/// The operation `retire_undeliverable_txid`'s refusal names.
const RETIRE_OPERATION: &str = "retire transaction";

/// What `StorageSqlx::retire_rows` writes.
struct RetireRows<'a> {
    txid: &'a str,
    proven_tx_req_id: i64,
    attempts: i64,
    req_status: &'a str,
    /// The operation the held-payment guard names, when the caller retires
    /// only a transaction no broadcaster may hold.
    guard: Option<&'a str>,
    /// The retire stands on evidence about the transaction (a competitor's
    /// checked proof): every row of the txid ends. Otherwise it is a word
    /// and ends the outgoing rows alone, a received row only where the
    /// store holds evidence on record (`word_scope`).
    evidence: bool,
    /// The competitor whose checked proof the retire stands on, with it.
    competitor: Option<(&'a str, &'a super::competitors::CheckedCompetitorProof)>,
    /// The outpoints that proof spends of the retired one's: lost for good.
    lost: &'a [(String, u32)],
    /// The word's ask, made before the write (`word_scope`); empty on
    /// evidence.
    ask: super::super::competitor_proof::WordAsk,
    now: chrono::DateTime<chrono::Utc>,
}

/// A retired transaction's input: `output_id`, source txid, `vout`.
type RetireInput = (i64, String, u32);

impl StorageSqlx {
    /// THE RELEASE RULE (2026-08-29) — the ONE path that may give a
    /// broadcast-failed transaction's inputs back to coin selection.
    ///
    /// Background: `send_waiting_transactions` had three arms that, after a
    /// retry budget or a single broadcaster's "invalid", marked the tx
    /// `failed` and BLINDLY ran `UPDATE outputs SET spendable = 1,
    /// spent_by = NULL WHERE spent_by = ?`. A tx one broadcaster rejects can
    /// be alive in another's orphan pool (a parent broadcast through a
    /// different channel, not yet seen here) and mines the moment that
    /// parent lands — the LOW fleet's 2026-08-29 run A: restored inputs
    /// were re-spent, the earlier copy mined, every later spend became
    /// `UTXO_SPENT` and every child an orphan (that incident's live releaser
    /// was a harness sweep with the same single-source verdict; these arms
    /// are the toolbox's own copies of the defect).
    ///
    /// Rule: an input is released ONLY when
    /// 1. the tx is NOT alive per the status service
    ///    (`reconcile_tx_status_via_services`: known/mined ⇒
    ///    [`RetireOutcome::Alive`], promoted, nothing touched), asked only
    ///    for [`RetireBasis::Undelivered`]: on
    ///    [`RetireBasis::CompetitorProven`] the competitor's checked proof
    ///    is the chain's word and no `known` outranks it, AND
    /// 2. a checked proof of a competing spend shows that the tx can never
    ///    be mined ([`RetireBasis::CompetitorProven`]): an input that proof
    ///    spends is lost, marked `spent-proven` (terminal) in the write that
    ///    ends the tx, and the others, and those of what ends with it, are
    ///    free in that write (`ended_line::give_back_on`, which says which
    ///    are not). No explorer's word releases one here (an unspent
    ///    set is a hint, and a coin a mined competitor spent reads unspent
    ///    at a lagging explorer: bsv-wallet-toolbox-rs #42 point 5): an
    ///    input still held after the write stays locked (`spent_by` intact,
    ///    `spendable = 0`) and is scheduled for the locked-input re-check,
    ///    the descendants' outside inputs the same way.
    ///
    /// The tx's own outputs (change) are marked unspendable and the tx
    /// `failed` so its phantom change never funds — and orphans — a new tx.
    ///
    /// Order (the writer discipline): the alive check asks the status
    /// service before any lock; the req, the own outputs and the `failed`
    /// status are written in one write transaction (`retire_rows`, with the
    /// held-payment guard when `guard` names the operation), and so is the
    /// end of what is built on it (`ended_line`) and of the words by which
    /// services had them, and the return of its coins on a competitor's proof;
    /// the re-check schedule of the inputs still held follows its commit.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn retire_undeliverable_tx(
        &self,
        services: &dyn WalletServices,
        txid: &str,
        proven_tx_req_id: i64,
        attempts: i64,
        req_status: &str,
        basis: RetireBasis<'_>,
        guard: Option<&str>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<RetireOutcome> {
        match basis {
            RetireBasis::Undelivered => {
                let answer = self
                    .promote_if_alive(services, txid, TakeRows::Held)
                    .await?;
                // A question that could not be asked is not an answer, of a
                // status source or of the header service about a stored
                // competitor, and an orphan is held: nothing retired, failed
                // or released; the caller asks again.
                answer.refuse_unless_answered(txid)?;
                if answer.is_alive() {
                    return Ok(RetireOutcome::Alive);
                }
            }
            RetireBasis::CompetitorProven { competitor, .. } => {
                tracing::info!(
                    txid = %txid,
                    competitor = %competitor,
                    "retire on a competitor's checked proof: no status source is asked (a known never outranks the proof)"
                );
            }
        }

        let lost: &[(String, u32)] = match basis {
            RetireBasis::CompetitorProven { lost, .. } => lost,
            RetireBasis::Undelivered => &[],
        };
        let evidence = matches!(basis, RetireBasis::CompetitorProven { .. });
        // On a word, the ask before the write (`word_scope`): an unrecorded
        // stored competitor proof beside a received row of the txid.
        let ask = if evidence {
            super::super::competitor_proof::WordAsk::default()
        } else {
            self.word_ask_for(txid).await?
        };
        let rows = RetireRows {
            txid,
            proven_tx_req_id,
            attempts,
            req_status,
            guard,
            evidence,
            competitor: match basis {
                RetireBasis::CompetitorProven {
                    competitor, proof, ..
                } => Some((competitor, proof)),
                RetireBasis::Undelivered => None,
            },
            lost,
            ask,
            now,
        };
        let Some((ended, inputs, restored)) = self.retire_rows(&rows).await? else {
            return Ok(RetireOutcome::Retired {
                restored: 0,
                kept: 0,
            });
        };

        // Committed. The inputs it still holds: none is released here (an
        // explorer's unspent set releases no coin). Each is asked after
        // later, but one marked lost in the write, whose mark stands.
        for (output_id, source_txid, vout) in &inputs {
            self.schedule_locked_input_check(*output_id, LOCKED_VERDICT_UNKNOWN)
                .await;
            tracing::info!(
                txid = %txid,
                outpoint = %format!("{}:{}", source_txid, vout),
                "retire: input stays LOCKED (no explorer's word releases it)"
            );
        }
        let kept = counted(inputs.len());

        // No services: the outside inputs that what ended with it still holds
        // are kept and scheduled, never released on an explorer's word.
        let settled = self.settle_ended(None, &ended).await;

        Ok(RetireOutcome::Retired {
            restored: restored.saturating_add(settled.restored),
            kept: kept.saturating_add(settled.kept),
        })
    }

    /// The retire's own rows in one write transaction (`BEGIN IMMEDIATE`):
    /// the held-payment guard when `guard` names the operation, the req
    /// at its terminal status (a `doubleSpend` it reads stays), the
    /// transaction's own outputs unspendable, the transaction `failed` with
    /// all that is built on it. An acceptance committed before this lock is
    /// read under it and refuses; one committed after finds the row
    /// `failed`. Nothing awaits a service in here. Returns what ended with it,
    /// the inputs the head still holds (`output_id`, source txid, `vout`) and
    /// how many of them are free again, or `None` when it ends no row of
    /// `txid` (`retired_rows_on`; the req is still written then).
    async fn retire_rows(
        &self,
        rows: &RetireRows<'_>,
    ) -> Result<Option<(Ended, Vec<RetireInput>, u32)>> {
        let mut db_tx = self.write_tx().await?;
        if let Some(operation) = rows.guard {
            if let Some(held) = self.held_request_on(&mut db_tx, rows.txid).await? {
                return Err(held.refusal(operation, rows.txid, "retired"));
            }
        }
        sqlx::query("UPDATE proven_tx_reqs SET status = CASE status WHEN 'doubleSpend' THEN status ELSE ? END, \
             attempts = ?, updated_at = ? WHERE proven_tx_req_id = ?")
            .bind(rows.req_status)
            .bind(rows.attempts)
            .bind(rows.now)
            .bind(rows.proven_tx_req_id)
            .execute(&mut *db_tx)
            .await?;
        let word = (!rows.evidence).then_some(&rows.ask);
        let ended = retired_rows_on(&mut db_tx, rows.txid, word, rows.now).await?;
        // What the head holds now, ahead of a write that may give it back.
        let inputs = match ended.first() {
            Some(head) => retire_inputs(&mut db_tx, *head).await?,
            None => Vec::new(),
        };
        // The competitor's checked proof, kept in this write: its proof row
        // and this store's root-check record for it, the records a checked
        // proof is read from, so every mark this retire writes has its
        // spender on record. Where the competitor is a payment of this store
        // the write that keeps its proof completes it, and ends what it beats.
        if let Some((competitor, proof)) = rows.competitor {
            super::proven_txs::store_validated_proof_on(
                self,
                &mut db_tx,
                &super::proven_txs::ValidatedProofRow {
                    txid: competitor,
                    block_height: proof.height,
                    checked_root: &proof.root,
                    block_hash: "",
                    merkle_root: &proof.root,
                    merkle_path: &proof.merkle_path,
                    idx: proof.idx,
                    raw_tx: Some(&proof.raw_tx),
                },
            )
            .await?;
        }
        let [transaction_id, ..] = ended[..] else {
            super::commit(db_tx).await?;
            return Ok(None);
        };

        if rows.evidence
            && retired_rows_on(&mut db_tx, rows.txid, None, rows.now)
                .await?
                .is_empty()
        {
            let restored = free_again_on(&mut db_tx, &inputs).await?;
            let inputs = retire_inputs(&mut db_tx, transaction_id).await?;
            super::commit(db_tx).await?;
            return Ok(Some((Ended::default(), inputs, restored)));
        }
        // The coins the named competitor's proof spends, at whatever depth:
        // ahead of the end, which gives the others back.
        let named = |source: &str, vout: u32| {
            let same = |(t, v): &(String, u32)| *v == vout && t.eq_ignore_ascii_case(source);
            rows.lost.iter().any(same)
        };
        let lost = inputs
            .iter()
            .filter(|(_, source, vout)| named(source, *vout));
        let lost: Vec<(i64, Lost)> = lost.map(|(id, ..)| (*id, Lost::ToAnother)).collect();
        mark_lost_on(&mut db_tx, &lost).await?;
        // Their own outputs never fund anything again.
        let ended = match rows.competitor {
            Some((competitor, proof)) => {
                self.end_beaten_on(&mut db_tx, &ended, (competitor, proof.height), rows.now)
                    .await?
            }
            None => {
                let why = Why {
                    told: Some(rows.req_status),
                    ..Why::of(EndCause::Retired)
                };
                let (free, with) = ("AND spent_by IS NULL", With::WhatNobodyHolds);
                self.fail_rows_on(&mut db_tx, &ended, free, with, why, rows.now)
                    .await?
            }
        };
        network_rejects_on(&mut db_tx, &[rows.txid]).await?;
        let restored = free_again_on(&mut db_tx, &inputs).await?;
        let inputs = retire_inputs(&mut db_tx, transaction_id).await?;
        super::commit(db_tx).await?;
        Ok(Some((ended, inputs, restored)))
    }

    /// If a status source holds `txid` (known or mined), promote it: the
    /// request `unmined`, the transaction `unproven`. Returns the alive
    /// check's answer; where a source holds it, what the take came to:
    /// [`AliveCheck::Alive`] applied; [`AliveCheck::NotAlive`] refused, since a
    /// competitor's checked proof stands, against it or what it is built on;
    /// [`AliveCheck::CouldNotLook`] neither, since the take waits (a stored
    /// competitor's root is not answered for, or the store lacks the bytes).
    pub(super) async fn promote_if_alive(
        &self,
        services: &dyn WalletServices,
        txid: &str,
        rows: TakeRows,
    ) -> Result<AliveCheck> {
        let answer = super::process_action::reconcile_tx_status_via_services(services, txid).await;
        if answer != AliveCheck::Alive {
            return Ok(answer);
        }
        // The status source's word, through the one write that applies a
        // take: nothing raised while a competitor's checked proof stands.
        let applied = self
            .apply_take(
                txid,
                &[(
                    crate::services::broadcast_memory::BROADCAST_PROVIDER_CHAIN,
                    crate::services::broadcast_memory::BROADCAST_STATUS_SEEN,
                )],
                rows,
            )
            .await?;
        Ok(match applied {
            TakeApplied::Applied | TakeApplied::Short => AliveCheck::Alive,
            TakeApplied::Refused { .. } => AliveCheck::NotAlive,
            TakeApplied::Withheld => AliveCheck::CouldNotLook,
        })
    }

    /// A take observed by the send-waiting task, through the one write that
    /// applies a take (`competitor_proof::apply_take_on`): the request
    /// `unmined` from every word but `completed` (and from no word that
    /// ended it beside rows none of which is live), every row of the txid
    /// neither `failed` nor `completed` `unproven`, each of `takers`
    /// recorded with its word. Returns whether it was applied (a competitor's checked
    /// proof standing raises nothing).
    pub(super) async fn promote_taken(&self, txid: &str, takers: &[(&str, &str)]) -> Result<bool> {
        let applied = self.apply_take(txid, takers, TakeRows::HeldAndOpen).await?;
        Ok(applied.applied())
    }

    /// The competitor lookup, then the one write that applies a take.
    pub(in super::super) async fn apply_take(
        &self,
        txid: &str,
        takers: &[(&str, &str)],
        rows: TakeRows,
    ) -> Result<TakeApplied> {
        let check = self.competitor_check(txid, None).await?;
        let mut tx = self.write_tx().await?;
        // The time of this write, not of the pass that asks for it.
        let now = chrono::Utc::now();
        let applied =
            super::super::competitor_proof::apply_take_on(&mut tx, &check, takers, rows, now)
                .await?;
        super::commit(tx).await?;
        Ok(applied)
    }

    /// THE RELEASE RULE, addressed by txid — for a caller that learned AFTER the
    /// broadcast that the transaction never reached the network (a serving
    /// wallet's asynchronous presence verification coming back definitively
    /// absent; a broadcaster's out-of-band fatal verdict).
    ///
    /// Same path, same guarantees as `Self::retire_undeliverable_tx`: the tx
    /// is alive-checked first (known/mined ⇒ promoted, nothing released), then
    /// every input stays locked and is scheduled for the locked-input
    /// re-check (no explorer's word releases it at retire),
    /// the tx's own outputs go unspendable and the tx is `failed` with its req
    /// at `req_status` (`"invalid"` for a dropped broadcast, `"doubleSpend"`
    /// for a named competitor). The unfail canary keeps re-verifying `invalid`
    /// reqs against the chain, so a false verdict is recoverable.
    ///
    /// Where the alive check could not be settled nothing is written of the
    /// payment's state and the answer is [`crate::Error::RetireUnsettled`]: a
    /// status source did not answer, or a node holds the transaction as an
    /// orphan; or a source holds it beside a stored one that spends its coin,
    /// whose proof no header service answered for. Call again later.
    ///
    /// Returns `Ok(None)` when no proven_tx_req exists for `txid` (nothing was
    /// ever queued for the network under that id); nothing is touched then.
    ///
    /// Retire only a transaction no broadcaster may hold (#165, #944): a
    /// stored acceptance refuses with `InvalidTransactionStatus` before any
    /// service is asked. Inside the write transaction that writes the
    /// retire's rows, after the alive check (`retire_rows`), the whole rule
    /// is read (`held.rs`, the one `abortAction` reads): a post in flight or
    /// not reported, a broadcaster silent, or one built on it that is held
    /// refuses too, and so does an acceptance committed meanwhile.
    pub async fn retire_undeliverable_txid(
        &self,
        services: &dyn WalletServices,
        txid: &str,
        req_status: &str,
    ) -> Result<Option<RetireOutcome>> {
        // Read here so an accepted transaction asks no service; read again
        // under the retire's write lock, where it decides.
        {
            let mut conn = self.pool().acquire().await?;
            let held = self.held_request_on(&mut conn, txid).await?;
            if let Some(held) = held.filter(Held::on_record) {
                return Err(held.refusal(RETIRE_OPERATION, txid, "retired"));
            }
        }
        let req: Option<(i64, i64)> =
            sqlx::query_as("SELECT proven_tx_req_id, attempts FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_optional(self.pool())
                .await?;
        let Some((proven_tx_req_id, attempts)) = req else {
            return Ok(None);
        };
        self.retire_undeliverable_tx(
            services,
            txid,
            proven_tx_req_id,
            i64::from(one_more(attempts)),
            req_status,
            RetireBasis::Undelivered,
            Some(RETIRE_OPERATION),
            chrono::Utc::now(),
        )
        .await
        .map(Some)
    }
}

/// The rows of `txid` a retire ends, read on its write transaction: every
/// `nosend`, `sending` or `unproven` row on evidence (`word` `None`, or evidence the
/// word's read finds, `word` its ask), else the outgoing `sending` and `unproven` ones alone (a word ends the rows of the user
/// whose word it is, `word_scope`). Ordered outgoing before received: the
/// head of the list is the row whose inputs and descendants the retire
/// reads.
async fn retired_rows_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    word: Option<&super::super::competitor_proof::WordAsk>,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<i64>> {
    let candidates: Vec<(i64, String, bool)> = sqlx::query_as(
        "SELECT transaction_id, txid, is_outgoing = 1 FROM transactions \
         WHERE txid = ?1 AND (status IN ('sending', 'unproven') OR (?2 AND status = 'nosend')) \
         ORDER BY is_outgoing DESC, transaction_id",
    )
    .bind(txid)
    .bind(word.is_none())
    .fetch_all(&mut *conn)
    .await?;
    match word {
        None => Ok(candidates.into_iter().map(|(id, ..)| id).collect()),
        Some(ask) => {
            let unchecked = super::super::word_scope::BesideUnchecked::Ends;
            super::super::word_scope::rows_a_word_ends_on(conn, &candidates, ask, unchecked, now)
                .await
        }
    }
}

/// The inputs a retired transaction spends, read on its write transaction. One
/// whose row cannot be read is named and left as it is: closed.
async fn retire_inputs(
    conn: &mut sqlx::SqliteConnection,
    transaction_id: i64,
) -> Result<Vec<RetireInput>> {
    let rows = sqlx::query(
        r#"
        SELECT o.output_id, t.txid AS source_txid, o.vout
        FROM outputs o
        JOIN transactions t ON o.transaction_id = t.transaction_id
        WHERE o.spent_by = ?
        "#,
    )
    .bind(transaction_id)
    .fetch_all(&mut *conn)
    .await?;
    let mut inputs = Vec::new();
    for row in &rows {
        let output_id = get(row, "output_id")?;
        match (get(row, "source_txid"), stored_rows::vout(row)) {
            (Ok(source), Ok(vout)) => inputs.push((output_id, source, vout)),
            (Err(e), _) | (_, Err(e)) => {
                tracing::warn!(output_id, error = %e, "retire: an input stays closed");
            }
        }
    }
    Ok(inputs)
}

/// How many of `inputs`, read before the end, its write has set free.
async fn free_again_on(conn: &mut sqlx::SqliteConnection, inputs: &[RetireInput]) -> Result<u32> {
    let ids: Vec<i64> = inputs.iter().map(|(output_id, ..)| *output_id).collect();
    let free: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM json_each(?) j CROSS JOIN outputs o ON o.output_id = j.value \
         WHERE o.spendable = 1",
    )
    .bind(serde_json::to_string(&ids)?)
    .fetch_one(conn)
    .await?;
    Ok(u32::try_from(free).unwrap_or(u32::MAX))
}

impl StorageSqlx {
    /// `ids`, payments of which `rival`'s checked proof (its txid and the
    /// proof's height) spends a coin, ended with all that is built on them, on
    /// the caller's write, and their other coins given back in it
    /// (`ended_line::give_back_on`): the one end by a competing spend, for a
    /// retire and for the write that completes the rival.
    pub(in crate::storage::sqlx) async fn end_beaten_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
        ids: &[i64],
        rival: (&str, u32),
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Ended> {
        let why = Why {
            rival: Some(rival.0),
            ..Why::of(EndCause::RivalProven)
        };
        let (free, with) = ("AND spent_by IS NULL", With::All);
        let ended = self.fail_rows_on(conn, ids, free, with, why, now).await?;
        give_back_on(conn, ids, &ended, rival.1, now).await?;
        Ok(ended)
    }

    /// `ids` ended with what is built on them (`ended_line::end_on`), each
    /// one's own outputs unspendable (`outputs_clause` narrows which: `AND
    /// spent_by IS NULL` for the retire), on the caller's write.
    pub(super) async fn fail_rows_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
        ids: &[i64],
        outputs_clause: &str,
        with: With,
        why: Why<'_>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Ended> {
        let outputs = format!(
            "UPDATE outputs SET spendable = 0, updated_at = ? \
             WHERE transaction_id IN (SELECT value FROM json_each(?)) {outputs_clause}"
        );
        sqlx::query(sqlx::AssertSqlSafe(outputs))
            .bind(now)
            .bind(serde_json::to_string(ids)?)
            .execute(&mut *conn)
            .await?;
        let mut line = super::super::spends::built_on(conn, ids).await?;
        end_on(self, conn, &mut line, ids, with, why, now).await
    }

    /// A word's ask for `txid` (`word_scope`), read before the write: the
    /// txid asked only where a received row of it is `sending` or
    /// `unproven`, the rows a word on it reads.
    async fn word_ask_for(&self, txid: &str) -> Result<super::super::competitor_proof::WordAsk> {
        let received: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM transactions \
             WHERE txid = ? AND is_outgoing = 0 AND status IN ('sending', 'unproven')",
        )
        .bind(txid)
        .fetch_one(self.pool())
        .await?;
        if received == 0 {
            return Ok(super::super::competitor_proof::WordAsk::default());
        }
        self.word_ask(&[txid.to_string()]).await
    }

    pub(super) async fn mark_transaction_rejected_impl(
        &self,
        txid: &str,
        double_spend: bool,
    ) -> Result<bool> {
        let now = chrono::Utc::now();
        let req_status = if double_spend {
            "doubleSpend"
        } else {
            "invalid"
        };

        // A broadcaster's word ends the rows of the user whose post it
        // answers (the outgoing rows), a received row only on evidence on
        // record (`word_scope`).
        // The word's ask, before the write (`word_scope`).
        let ask = self.word_ask_for(txid).await?;
        let mut tx = self.write_tx().await?;
        // A transaction built on it is proven: the chain holds it, whatever
        // a broadcaster answers, and its request goes on asking its proof.
        if super::super::contested_change::shown_mined_txid_on(&mut tx, txid).await? {
            super::super::contested_change::ask_for_proof_on(&mut tx, txid, now).await?;
            super::commit(tx).await?;
            tracing::warn!(
                txid = %txid,
                "a broadcaster refused it and a transaction built on it is proven: nothing ended"
            );
            return Ok(false);
        }

        // A competitor's root the ask confirmed is on record ahead of the
        // question: it is evidence of a held payment's end too.
        super::super::word_scope::word_evidence_on(&mut tx, txid, &ask).await?;
        // One a broadcaster may hold, itself or through one built on it, is
        // not ended on a word (`held.rs`): the word goes on its history.
        if let Some(held) = self.held_txid_on(&mut tx, txid).await? {
            super::super::abort_recovery::note_request_on(
                &mut tx,
                txid,
                serde_json::json!({
                    "when": now.to_rfc3339(),
                    "what": super::super::abort_recovery::REFUSAL_HINT,
                    "doubleSpend": double_spend,
                }),
            )
            .await?;
            super::commit(tx).await?;
            tracing::warn!(
                txid = %txid,
                why = %held.why(),
                marker = "held_payment_not_ended",
                "a broadcaster refused a payment that one may hold: a hint, nothing ended"
            );
            return Ok(false);
        }

        // Terminal-fatal broadcaster verdict: stop re-broadcasting. Deeper
        // reconciliation (input restoration with UTXO verification, change
        // invalidation) remains with the existing review/cleanup machinery,
        // which keys off these req statuses.
        let req_result = sqlx::query(
            "UPDATE proven_tx_reqs SET status = ?, updated_at = ? \
             WHERE txid = ? AND status NOT IN ('completed', 'doubleSpend', 'invalid', 'failed')",
        )
        .bind(req_status)
        .bind(now)
        .bind(txid)
        .execute(&mut *tx)
        .await?;
        let ended = retired_rows_on(&mut tx, txid, Some(&ask), now).await?;
        // Their outputs never fund anything again: change chained on a
        // rejected transaction is how a wallet poisons itself (2026-09-02).
        // What is built on them ends too, but what a broadcaster may hold:
        // this is a word, and a proof settles those. The inputs are released by
        // the reconcile sweep, which has the services for the per-input chain
        // verification.
        let with = With::WhatNobodyHolds;
        let why = Why {
            told: Some(req_status),
            ..Why::of(EndCause::Refused)
        };
        let with_them = self
            .fail_rows_on(&mut tx, &ended, "", with, why, now)
            .await?;
        let updated = req_result.rows_affected() > 0 || !ended.is_empty();
        if updated {
            // Where no row ended, the request alone did.
            end_words_on(&mut tx, &[txid]).await?;
            network_rejects_on(&mut tx, &[txid]).await?;
        }
        super::commit(tx).await?;
        self.settle_ended(None, &with_them).await;

        if updated {
            tracing::warn!(
                txid = %txid,
                double_spend = double_spend,
                "marked rejected by broadcaster: proven_tx_req → {}, transaction → failed",
                req_status
            );
        }
        Ok(updated)
    }
}
