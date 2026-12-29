//! THE ENDED PAYMENTS THAT SOMETHING STILL STANDS ON, and the records of what
//! stands there (`contested_change`), read for two callers: the status
//! review's check 4, which ends what nobody holds, and the opening of a store
//! ([`StorageSqlx::record_what_stands_on_the_ended`]), which writes the
//! records alone.
//!
//! This version writes a record in the write that ends a payment or in which
//! one comes to stand. A version from before 0.14 wrote none, and offers the
//! change of a payment built on an ended one, over which no action can be
//! posted. So the opening writes what is missing ahead of the first call.

use std::collections::BTreeMap;

use super::super::super::{abort_action, contested_change, held, spends};
use super::{commit, Result, StorageSqlx};

/// Whether `c`, a transaction that spends a coin of `p`, stands on an ended
/// payment: `p` failed, its request `r` `invalid` or `doubleSpend`, and `c`
/// neither `failed` nor `completed` (one not signed yet among them). The last
/// is spelt as ranges, which the index of the statuses answers.
macro_rules! stands_on_an_ended_one {
    () => {
        "p.status = 'failed' AND p.txid IS NOT NULL AND r.status IN ('invalid', 'doubleSpend') \
         AND (c.status < 'completed' OR (c.status > 'completed' AND c.status < 'failed') \
              OR c.status > 'failed')"
    };
}

/// The ended payments something stands on: by the coin's row, or by its
/// bytes, as the records have it.
const ROOTS: &str = concat!(
    "WITH spent(maker, child) AS ( \
       SELECT o.transaction_id, o.spent_by FROM outputs o WHERE o.spent_by IS NOT NULL \
       UNION ALL \
       SELECT o.transaction_id, json_extract(e.details, '$.transactionId') \
       FROM monitor_events e \
       CROSS JOIN outputs o ON o.output_id = json_extract(e.details, '$.outputId') \
       WHERE e.event = 'inputHeldByAnother' AND json_valid(e.details)) \
     SELECT DISTINCT p.transaction_id, p.txid \
     FROM transactions p \
     JOIN proven_tx_reqs r ON r.txid = p.txid \
     JOIN spent ON spent.maker = p.transaction_id \
     JOIN transactions c ON c.transaction_id = spent.child \
     WHERE ",
    stands_on_an_ended_one!(),
    " ORDER BY p.transaction_id"
);

/// Those of them with a coin whose row names one that stands and that no
/// record does. Every opening asks it, so it reads from the transactions that
/// stand on, which are few however old the store is.
const NOT_RECORDED: &str = concat!(
    "SELECT p.transaction_id, p.txid \
     FROM transactions c \
     CROSS JOIN outputs o ON o.spent_by = c.transaction_id \
     CROSS JOIN transactions p ON p.transaction_id = o.transaction_id \
     CROSS JOIN proven_tx_reqs r ON r.txid = p.txid \
     WHERE ",
    stands_on_an_ended_one!(),
    " AND (c.transaction_id, o.output_id) NOT IN ( \
        SELECT json_extract(details, '$.transactionId'), json_extract(details, '$.outputId') \
        FROM monitor_events WHERE event = 'inputHeldByAnother' AND json_valid(details) \
          AND json_extract(details, '$.transactionId') IS NOT NULL \
          AND json_extract(details, '$.outputId') IS NOT NULL)"
);

impl StorageSqlx {
    /// The ended payments something stands on, each with its txid.
    pub(super) async fn ended_roots(&self) -> Result<Vec<(i64, String)>> {
        Ok(sqlx::query_as(ROOTS).fetch_all(self.pool()).await?)
    }

    /// The chain evidence held for `txid`, but where another transaction's
    /// checked proof has beaten it (`held.rs`).
    async fn standing_evidence_for(&self, txid: &str) -> Result<Option<String>> {
        let evidence = abort_action::chain_evidence_for(self, txid).await?;
        let Some(evidence) = evidence else {
            return Ok(None);
        };
        let mut conn = self.pool().acquire().await?;
        let beaten = held::beaten_at_depth_on(&mut conn, txid).await?;
        Ok((!beaten).then_some(evidence))
    }

    /// Whether the ended payment `txid` is over as far as the store can tell:
    /// not where chain evidence of it is held, or of one built on it (a
    /// broadcaster's mined word, a proof), unless a competitor's proof has
    /// beaten that one, nor where one built on it is `completed`. The chain
    /// then disagrees with its end, the unfail canary judges it, and what is
    /// built on it is left as it is. No service is asked.
    pub(super) async fn root_is_over(&self, txid: &str) -> Result<bool> {
        if let Some(evidence) = self.standing_evidence_for(txid).await? {
            tracing::warn!(
                txid = %txid,
                evidence = %evidence,
                "a failed root with unproven descendants has chain evidence; descendants left"
            );
            return Ok(false);
        }
        let descendants = self.poisoned_descendants(txid).await?;
        if descendants.iter().any(|d| d.status == "completed") {
            tracing::debug!(
                txid = %txid,
                "a failed root has a completed descendant; descendants left"
            );
            return Ok(false);
        }
        for descendant in &descendants {
            if let Some(evidence) = self.standing_evidence_for(&descendant.txid).await? {
                tracing::debug!(
                    txid = %txid,
                    descendant = %descendant.txid,
                    evidence = %evidence,
                    "a descendant of a failed root has chain evidence; descendants left"
                );
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// At an opening: the records an earlier version did not write of what
    /// stands on an ended payment, whose change is withheld from here on. No
    /// payment ends, no coin moves and no service is asked: the review does
    /// the rest. The records themselves say what was written, so the next
    /// opening finds none missing and writes nothing. A store opened read-only
    /// is left as it is.
    pub(in crate::storage::sqlx) async fn record_what_stands_on_the_ended(&self) -> Result<()> {
        let roots: Vec<(i64, String)> = sqlx::query_as(NOT_RECORDED).fetch_all(self.pool()).await?;
        if roots.is_empty() || self.is_read_only().await? {
            return Ok(());
        }
        let mut over = Vec::new();
        // One row a coin: a payment is judged once.
        for (id, txid) in BTreeMap::from_iter(roots) {
            if self.root_is_over(&txid).await? {
                over.push(id);
            }
        }
        if over.is_empty() {
            return Ok(());
        }
        let now = chrono::Utc::now();
        let mut write = self.write_tx().await?;
        for root in over {
            let line = spends::built_on(&mut write, &[root]).await?;
            // Another process may have raised it since it was read.
            if line
                .members
                .get(&root)
                .is_some_and(|m| m.status == "failed")
            {
                contested_change::record_standing_over(&mut write, &line, &[root], now).await?;
            }
        }
        commit(write).await
    }
}
