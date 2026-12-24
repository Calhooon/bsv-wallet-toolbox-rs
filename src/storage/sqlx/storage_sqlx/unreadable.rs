//! THE TWO ENDS OF A PAYMENT WHOSE STORED BYTES CANNOT BE READ (#967), and so
//! of every hold of its user's coins (`unread_bytes`).
//!
//! It stands, so the network may have it: the services are asked for its bytes
//! by its txid. Bytes that hash to the txid are the payment's, whoever sent
//! them. Where no service holds it, and every status source answers that it
//! does not know it, the network does not have it, and this store has nothing
//! to send: it ends as any payment that never reached the network, its own
//! coins locked for their re-check (`locked_inputs`). While one of them cannot
//! answer, nothing is written and the next pass asks again.

use super::super::competitor_proof::TakeRows;
use super::super::unread_bytes::{end_holds_on, read_on, settle_on, ANY_NOTE};
use super::super::{abort_recovery, contested_change, poisoned_chain};
use super::retirement::fail_rows_on;
use super::{Result, StorageSqlx, WalletServices};
use crate::services::cadence::STRANGER_SPEND_LOOKUP_PACE;
use crate::storage::WalletStorageReader;

/// The most payments one pass asks for.
const ASKED_PER_PASS: usize = 20;

impl StorageSqlx {
    /// The unfail task's pass over the unreadable payments that stand. A store
    /// with none pays one read and asks nobody.
    pub(super) async fn see_to_unreadable(&self, now: chrono::DateTime<chrono::Utc>) -> Result<()> {
        if !sqlx::query_scalar(ANY_NOTE).fetch_one(self.pool()).await? {
            return Ok(());
        }
        let mut write = self.write_tx().await?;
        let mut unread = settle_on(&mut write).await?;
        end_holds_on(&mut write).await?;
        super::commit(write).await?;
        if unread.is_empty() {
            return Ok(());
        }
        let services = self.get_services()?;
        // Every one gets its turn, whatever the others answer.
        let turn = (now.timestamp() / 60) as usize % unread.len();
        unread.rotate_left(turn);
        let mut met = Ok(());
        for (at, txid) in unread.iter().take(ASKED_PER_PASS).enumerate() {
            if at > 0 {
                tokio::time::sleep(STRANGER_SPEND_LOOKUP_PACE).await;
            }
            met = met.and(self.read_or_end(services.as_ref(), txid, now).await);
        }
        met
    }

    /// Asks `services` for the bytes of `txid`, and ends it where the network
    /// does not have it.
    async fn read_or_end(
        &self,
        services: &dyn WalletServices,
        txid: &str,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        let waits = |why: String| {
            tracing::warn!(txid = %txid, why, "a payment's stored bytes cannot be read and the services did not settle it: asked again at the next pass");
            Ok(())
        };
        let answer = match services.get_raw_tx(txid, false).await {
            Ok(answer) => answer,
            Err(e) => return waits(e.to_string()),
        };
        let raw = answer.raw_tx.as_deref();
        if let Some(tx) = raw.and_then(|raw| abort_recovery::transaction_of(txid, raw)) {
            let mut write = self.write_tx().await?;
            read_on(&mut write, txid, tx).await?;
            return super::commit(write).await;
        }
        if !answer.is_not_found() {
            return waits("no provider's bytes are the payment's".into());
        }
        let held = self
            .promote_if_alive(services, txid, TakeRows::Held)
            .await?;
        if let Err(e) = held.refuse_unless_answered(txid) {
            return waits(e.to_string());
        }
        if held.is_alive() {
            return waits("a status source holds it".into());
        }
        self.end_absent(txid, now).await
    }

    /// Ends the unreadable payment `txid`, which the network does not have:
    /// every row of it that stands, but for a proven one and one written less
    /// than `DEFAULT_ABSENCE_MINUTES` ago, whose txid the sources may not have
    /// heard of yet.
    async fn end_absent(&self, txid: &str, now: chrono::DateTime<chrono::Utc>) -> Result<()> {
        let mut write = self.write_tx().await?;
        if !settle_on(&mut write).await?.iter().any(|t| t == txid) {
            return super::commit(write).await;
        }
        if contested_change::shown_mined_txid_on(&mut write, txid).await? {
            contested_change::ask_for_proof_on(&mut write, txid, now).await?;
            return super::commit(write).await;
        }
        let rows: Vec<(i64, String, bool)> = sqlx::query_as(
            "SELECT transaction_id, txid, status = 'completed' OR proven_tx_id IS NOT NULL \
                    OR julianday(updated_at) > julianday(?2) FROM transactions \
             WHERE txid IN (?1, upper(?1)) AND status <> 'failed' \
             ORDER BY is_outgoing DESC, transaction_id",
        )
        .bind(txid)
        .bind(now - chrono::Duration::minutes(poisoned_chain::DEFAULT_ABSENCE_MINUTES))
        .fetch_all(&mut *write)
        .await?;
        let (Some((first, txid, _)), false) = (rows.first(), rows.iter().any(|(.., keep)| *keep))
        else {
            return super::commit(write).await;
        };
        let ids: Vec<i64> = rows.iter().map(|(id, ..)| *id).collect();
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = 'invalid', attempts = attempts + 1, updated_at = ? \
             WHERE txid = ? AND status <> 'completed'",
        )
        .bind(now)
        .bind(txid)
        .execute(&mut *write)
        .await?;
        let note = serde_json::json!({ "what": "unreadableAndAbsent", "when": now.to_rfc3339() });
        abort_recovery::note_request_on(&mut write, txid, note).await?;
        fail_rows_on(&mut write, &ids, "AND spent_by IS NULL", now).await?;
        super::commit(write).await?;
        tracing::warn!(
            txid = %txid,
            marker = "unreadable_payment_ended",
            "no service holds a payment whose stored bytes cannot be read: it is ended, its coins locked for their re-check"
        );
        self.mark_broadcast_rejected_quiet(txid).await;
        self.retire_poisoned_descendants_of(None, txid, *first, &ids, now)
            .await?;
        Ok(())
    }
}
