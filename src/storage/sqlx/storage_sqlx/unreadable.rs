//! THE BYTES OF A PAYMENT WHOSE STORED COPIES CANNOT BE READ ARE ASKED FOR
//! (#967), and with them the end of every hold of its user's coins
//! (`unread_bytes`).
//!
//! It stands, so the network may have it: the services are asked for its bytes
//! by its txid. Bytes that hash to the txid are the payment's, whoever sent
//! them. NO ANSWER ENDS IT, however long it lasts: a payment kept with
//! `noSend` was returned to its caller, who may hold a good copy and send it at
//! any time, and one the network forgot may be offered to it again. It ends as
//! any payment does, by the wallet's abort, a competitor's checked proof or the
//! end of a received payment's offers; until then the coins wait. One whose row
//! holds its txid as bytes (`unread_rows`) has no txid to ask by: its user's
//! coins wait for its row, and a pass after it reads opens them.

use super::super::abort_recovery;
use super::super::locked_inputs::LOCKED_VERDICT_BESIDE_UNREADABLE;
use super::super::recovery_records::record_inputs_on;
use super::super::unread_bytes::{end_holds_on, settle_on, ANY_NOTE};
use super::{Result, StorageSqlx, WalletServices};
use crate::proof_leaf::hashes_to;
use crate::services::cadence::STRANGER_SPEND_LOOKUP_PACE;
use crate::storage::WalletStorageReader;

/// The most payments one pass asks for.
const ASKED_PER_PASS: usize = 20;

impl StorageSqlx {
    /// The unfail task's pass over the unreadable payments that stand. A store
    /// with none and no coin held for one pays one read and asks nobody.
    pub(super) async fn see_to_unreadable(&self, now: chrono::DateTime<chrono::Utc>) -> Result<()> {
        let any = format!(
            "{ANY_NOTE} OR EXISTS (SELECT 1 FROM locked_input_checks WHERE last_verdict = ?)"
        );
        let any =
            sqlx::query_scalar(sqlx::AssertSqlSafe(any)).bind(LOCKED_VERDICT_BESIDE_UNREADABLE);
        if !any.fetch_one(self.pool()).await? {
            return Ok(());
        }
        let mut write = self.write_tx().await?;
        let mut unread = settle_on(&mut write).await?.txids;
        end_holds_on(&mut write).await?;
        super::commit(write).await?;
        if unread.is_empty() {
            return Ok(());
        }
        let services = self.get_services()?;
        // Every one gets its turn, whatever the others answer.
        let minute = usize::try_from(now.timestamp() / 60).unwrap_or(0);
        let turn = minute.checked_rem(unread.len()).unwrap_or(0);
        unread.rotate_left(turn);
        let mut met = Ok(());
        for (at, txid) in unread.iter().take(ASKED_PER_PASS).enumerate() {
            if at > 0 {
                tokio::time::sleep(STRANGER_SPEND_LOOKUP_PACE).await;
            }
            met = met.and(self.ask_for_bytes(services.as_ref(), txid).await);
        }
        met
    }

    /// Asks `services` for the bytes of `txid`.
    async fn ask_for_bytes(&self, services: &dyn WalletServices, txid: &str) -> Result<()> {
        let waits = |why: String| {
            tracing::warn!(txid = %txid, why, "a payment's stored bytes cannot be read and no service answered them: asked again at the next pass");
            Ok(())
        };
        let answer = match services.get_raw_tx(txid, false).await {
            Ok(answer) => answer,
            Err(e) => return waits(e.to_string()),
        };
        let raw = answer.raw_tx.as_deref();
        // The bytes stored are the service's own, so it is they that are to hash.
        let own = |raw: &&[u8]| {
            hashes_to(raw, txid) && abort_recovery::transaction_of(txid, raw).is_some()
        };
        if let Some(raw) = raw.filter(own) {
            let mut write = self.write_tx().await?;
            record_inputs_on(&mut write, txid, raw).await?;
            tracing::info!(txid = %txid, "a service has the bytes of a payment that could not be read");
            return super::commit(write).await;
        }
        waits("no provider's bytes are the payment's".into())
    }
}
