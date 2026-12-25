//! Poisoned chains: a phantom transaction and everything built on it.
//!
//! When a transaction never reached the network (its broadcaster 202'd an EF
//! child whose parent had not propagated, a definitive `REJECTED`, a
//! presence probe absent from the chain index for long enough), every later
//! transaction of this wallet that spends one of its outputs is a phantom
//! too: change chained on phantom change, an internalized payment whose
//! source never existed (the 10,000 sats of the 2026-09-02 beta incident),
//! and the transactions that spent that payment on. None of them can ever
//! mine, and every input they took from OUTSIDE the phantom set is a coin
//! frozen behind a transaction that will never settle.
//!
//! The poison also runs UP: a phantom's parent that is itself unproven and
//! unknown to the chain index is part of the same poison (the EF child was
//! sent alone because the memory said the parent was seen; the parent never
//! propagated either). [`StorageSqlx::poisoned_root_of`] climbs from a
//! verdict to the topmost absent ancestor, stopping at the first transaction
//! the chain index knows, and [`StorageSqlx::retire_poisoned_chain_from`]
//! retires from there.
//!
//! The climb honours the absence threshold (0.3.60). "Not yet indexed" is
//! not "absent": on 2026-09-03 (beta, fleet w2) a head spend lost its race
//! and Arcade rejected it 45 s after broadcast; the climb asked the chain
//! index about the parent, a live bytes transaction 48 s old, read the 404
//! as absence, retired the parent, and released the five coins it had
//! already spent on the network (34,522 sats). The next two actions spent
//! those coins again, were double spends, and were rejected in turn. A
//! parent younger than `absence_minutes` is never climbed through: the
//! verdict was about the child, and the parent gets the same absence clock
//! every other unproven transaction gets.
//!
//! [`StorageSqlx::retire_poisoned_chain`] retires the root and every
//! descendant not proven under THE RELEASE RULE (`retire_undeliverable_tx`): the root is
//! alive-checked first, an input from outside the poisoned set is released
//! only on its own chain verification (and scheduled for re-checks with
//! backoff when the chain cannot say, see `locked_inputs`), the set's own
//! outputs go unspendable, the transactions turn `failed` with their reqs
//! `invalid`, and the broadcast memory forgets them (`rejected`). A
//! descendant not signed yet ends too: it can never be valid. An input is
//! released only in the write that ends the transaction it was held for. A chain
//! that reaches a proven transaction is refused: a proven descendant means
//! the root is on chain and the verdict was wrong.

use super::storage_sqlx::history_when_taken;
use super::storage_sqlx::WriteOne;
use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::Row;

use crate::error::Result;
use crate::services::broadcast_memory::{
    BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_MINED, BROADCAST_STATUS_SEEN,
};
use crate::services::WalletServices;

use super::kept_script::KeptScripts;
use super::locked_inputs::locked_verdict_label;
use super::storage_sqlx::StorageSqlx;

/// Statuses a parent may be in for the upward climb to pass through it (not
/// proven: a `completed` parent is on chain by definition).
const CLIMBABLE_STATUSES: &[&str] = &["unproven", "sending", "nosend", "failed"];

/// Pause between two chain lookups of a climb (WhatsOnChain's public rate).
const CLIMB_PACE: Duration = Duration::from_millis(350);

/// The longest climb (a wallet's unproven chain is rarely deeper).
const CLIMB_LIMIT: usize = 64;

/// Default minutes an unproven transaction must be old before a chain-index
/// absence counts against it: the reconciler's absence threshold, and the
/// age below which [`StorageSqlx::poisoned_root_of`] never climbs through a
/// parent (a transaction the index has not seen yet is not a phantom).
pub const DEFAULT_ABSENCE_MINUTES: i64 = 30;

/// One transaction of a poisoned chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoisonedTx {
    /// Transaction id.
    pub txid: String,
    /// `transactions.transaction_id`.
    pub transaction_id: i64,
    /// Status before retirement.
    pub status: String,
    /// `false` for a received (internalized) transaction: its outputs are
    /// payments that trace to a phantom source.
    pub is_outgoing: bool,
    /// 0 for the root, 1 for a direct spender of its outputs, and so on.
    pub depth: u32,
}

impl PoisonedTx {
    /// Whether the retire ends this transaction: every one that stands, one
    /// not signed yet too, since what it spends can never exist. A
    /// `completed` one refuses the whole retire.
    pub fn is_retirable(&self) -> bool {
        !matches!(self.status.as_str(), "completed" | "failed")
    }
}

/// An internalized payment invalidated by a poison retirement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalizedPhantom {
    /// The received transaction.
    pub txid: String,
    /// Output index of the payment.
    pub vout: u32,
    /// Its value.
    pub satoshis: i64,
}

/// What [`StorageSqlx::retire_poisoned_chain`] decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PoisonOutcome {
    /// The status service knows the root (mempool or chain): nothing is
    /// poisoned. The root is promoted exactly as `retire_undeliverable_tx`
    /// does; nothing else is touched.
    Alive,
    /// Neither the root nor a spender of its outputs exists in this wallet.
    NotFound,
    /// A transaction of the chain is `completed` (proven): the root is on
    /// chain, the verdict was wrong. Nothing is touched.
    Refused {
        /// The proven transaction that stopped the retire.
        proven_txid: String,
    },
    /// The chain was retired (or, on a dry run, would be).
    Retired,
}

/// The result of one poison retirement (or dry run).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoisonReport {
    /// The txid the retire started from after the upward climb (equals
    /// `origin` when nothing above it was absent).
    pub root: String,
    /// The txid the verdict came from.
    pub origin: String,
    /// The transactions the climb passed through on the way from `origin`
    /// up to `root` (`origin` first; empty when `root == origin`).
    pub climbed: Vec<String>,
    /// The decision.
    pub outcome: PoisonOutcome,
    /// Whether changes were applied (`false` on a dry run or a non-retire
    /// outcome).
    pub executed: bool,
    /// The root (when this wallet holds it) and every descendant, in walk
    /// order (root first, then by depth).
    pub chain: Vec<PoisonedTx>,
    /// Transactions turned `failed`.
    pub failed: u32,
    /// Outside inputs in an explorer's unspent set (a hint) and released.
    pub restored: u32,
    /// Satoshis of the released inputs.
    pub restored_sats: i64,
    /// Outside inputs the chain could not vouch for: kept locked and
    /// scheduled for re-checks.
    pub kept: u32,
    /// Spendable outputs of the set invalidated.
    pub invalidated: u32,
    /// Satoshis of the invalidated outputs.
    pub invalidated_sats: i64,
    /// Internalized payments among the set's outputs.
    pub internalized: Vec<InternalizedPhantom>,
}

impl PoisonReport {
    fn new(root: &str, outcome: PoisonOutcome) -> Self {
        Self {
            root: root.to_string(),
            origin: root.to_string(),
            climbed: Vec::new(),
            outcome,
            executed: false,
            chain: Vec::new(),
            failed: 0,
            restored: 0,
            restored_sats: 0,
            kept: 0,
            invalidated: 0,
            invalidated_sats: 0,
            internalized: Vec::new(),
        }
    }

    /// The txids of the chain that the retire touches (retirable statuses).
    pub fn retirable_txids(&self) -> Vec<String> {
        self.chain
            .iter()
            .filter(|t| t.is_retirable())
            .map(|t| t.txid.clone())
            .collect()
    }
}

/// What the status service (chain index plus mempool: WhatsOnChain, Bitails)
/// knows about a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChainKnowledge {
    /// Mined.
    Mined,
    /// In a node's mempool.
    Known,
    /// The service answered and does not know it.
    Unknown,
    /// The service could not answer: no verdict either way.
    Unavailable,
}

impl ChainKnowledge {
    /// Mined or known: the chain vouches for it.
    pub fn is_known(self) -> bool {
        matches!(self, Self::Mined | Self::Known)
    }
}

/// Ask the status service about `txid` (one `get_status_for_txids`).
pub async fn chain_knowledge(services: &dyn WalletServices, txid: &str) -> ChainKnowledge {
    match services
        .get_status_for_txids(std::slice::from_ref(&txid.to_string()), false)
        .await
    {
        Ok(result) if result.status == "success" => {
            match result.results.iter().find(|d| d.txid == txid) {
                Some(d) if d.status == "mined" => ChainKnowledge::Mined,
                Some(d) if d.status == "known" => ChainKnowledge::Known,
                // Held by a node, not by the network: no verdict.
                Some(d) if d.status == crate::services::traits::TX_STATUS_ORPHAN => {
                    ChainKnowledge::Unavailable
                }
                _ => ChainKnowledge::Unknown,
            }
        }
        Ok(result) => {
            tracing::warn!(txid = %txid, error = ?result.error, "chain knowledge: status service answered with an error");
            ChainKnowledge::Unavailable
        }
        Err(e) => {
            tracing::warn!(txid = %txid, error = %e, "chain knowledge: status service unavailable");
            ChainKnowledge::Unavailable
        }
    }
}

pub use crate::services::traits::UtxoVerdict;

/// Ask the services about `txid:vout`: [`WalletServices::is_utxo`], whose
/// `Spent` is a proof and whose `SpentHint` is two explorers' agreement.
pub async fn utxo_verdict(
    services: &dyn WalletServices,
    txid: &str,
    vout: u32,
    locking_script: &[u8],
) -> UtxoVerdict {
    services.is_utxo(txid, vout, locking_script).await
}

/// [`utxo_verdict`] of a coin of this store: `Unknown` with no services, and
/// with no script to ask with (`StorageSqlx::script_to_ask_with`).
pub(super) async fn coin_verdict(
    services: Option<&dyn WalletServices>,
    txid: &str,
    vout: u32,
    locking_script: Option<&[u8]>,
) -> UtxoVerdict {
    match (services, locking_script) {
        (Some(services), Some(script)) => utxo_verdict(services, txid, vout, script).await,
        _ => UtxoVerdict::Unknown,
    }
}

impl StorageSqlx {
    /// The transactions of this wallet built on `root_txid`: every one whose
    /// bytes spend one of its outputs, recursively, no further than a
    /// `completed` one, in walk order (depth 1 first). The root itself is not
    /// included. Read-only.
    pub async fn poisoned_descendants(&self, root_txid: &str) -> Result<Vec<PoisonedTx>> {
        let found = self.poisoned_descendants_with(root_txid, &[]).await?;
        self.refuse_second().await?;
        Ok(found)
    }

    /// [`StorageSqlx::poisoned_descendants`], walked also from each of
    /// `also` (rows of the root's txid ended with it): every row a checked
    /// proof ended has its own descendants walked.
    async fn poisoned_descendants_with(
        &self,
        root_txid: &str,
        also: &[i64],
    ) -> Result<Vec<PoisonedTx>> {
        let mut conn = self.pool().acquire().await?;
        let mut roots: Vec<i64> =
            sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ? LIMIT 1")
                .bind(root_txid)
                .fetch_all(&mut *conn)
                .await?;
        // A root this wallet holds no row of (a coin received from a
        // transaction it never recorded) is found by its own outputs, and
        // what spends them is the walk's first step.
        let held = !roots.is_empty();
        roots.extend(also);
        if !held {
            roots.extend(super::spends::spenders_of(&mut conn, root_txid).await?);
        }
        let line = super::spends::built_on(&mut conn, &roots).await?;
        let mut walked = line.walk(&roots);
        if !held {
            let first = roots.iter().filter(|id| !also.contains(id));
            walked = first
                .map(|id| (*id, 1))
                .chain(walked.iter().map(|(id, depth)| (*id, depth + 1)))
                .collect();
        }

        let mut chain: Vec<PoisonedTx> = Vec::new();
        for (id, depth) in walked {
            // One ended and given its coins back is walked through and has
            // nothing left to retire.
            let row = sqlx::query(
                "SELECT txid, status, is_outgoing FROM transactions t WHERE transaction_id = ? \
                 AND (status <> 'failed' OR EXISTS \
                      (SELECT 1 FROM outputs o WHERE o.spent_by = t.transaction_id))",
            )
            .bind(id)
            .fetch_optional(&mut *conn)
            .await?;
            let Some(row) = row else {
                continue;
            };
            let is_outgoing: i64 = row.get("is_outgoing");
            chain.push(PoisonedTx {
                txid: row.get::<Option<String>, _>("txid").unwrap_or_default(),
                transaction_id: id,
                status: row.get("status"),
                is_outgoing: is_outgoing != 0,
                depth,
            });
        }
        Ok(chain)
    }

    /// Is `transaction_id` ended on a checked double spend: `failed`, with
    /// a `spent-proven` verdict at an input it spends?
    async fn ended_on_checked_double_spend(&self, transaction_id: i64) -> Result<bool> {
        let ended: Option<(i64,)> = sqlx::query_as(
            "SELECT 1 FROM transactions t \
             WHERE t.transaction_id = ?1 AND t.status = 'failed' \
               AND EXISTS (SELECT 1 FROM outputs o \
                           JOIN locked_input_checks c ON c.output_id = o.output_id \
                           WHERE o.spent_by = ?1 AND c.last_verdict = ?2)",
        )
        .bind(transaction_id)
        .bind(super::LOCKED_VERDICT_SPENT_PROVEN)
        .fetch_optional(self.pool())
        .await?;
        Ok(ended.is_some())
    }

    /// The unproven (or failed) transactions of this wallet whose outputs
    /// `txid` spends: the candidates for the upward climb, each with its
    /// age in minutes.
    async fn climbable_parents(&self, txid: &str) -> Result<Vec<(String, i64)>> {
        let rows = sqlx::query(
            "SELECT DISTINCT t.txid, t.transaction_id FROM outputs o \
             JOIN transactions t ON o.transaction_id = t.transaction_id \
             WHERE o.spent_by = (SELECT transaction_id FROM transactions WHERE txid = ? LIMIT 1) \
               AND t.txid IS NOT NULL ORDER BY t.transaction_id",
        )
        .bind(txid)
        .fetch_all(self.pool())
        .await?;
        let now = Utc::now();
        let mut parents = Vec::new();
        for row in &rows {
            let parent: String = row.get("txid");
            let detail = sqlx::query(
                "SELECT status, CAST(created_at AS TEXT) AS created_at \
                 FROM transactions WHERE transaction_id = ?",
            )
            .bind(row.get::<i64, _>("transaction_id"))
            .fetch_one(self.pool())
            .await?;
            let status: String = detail.get("status");
            if CLIMBABLE_STATUSES.contains(&status.as_str()) {
                let created_at: String = detail.get("created_at");
                let created_at = super::broadcast_seen::parse_db_timestamp(&created_at);
                let age_minutes = (now - created_at).num_minutes().max(0);
                parents.push((parent, age_minutes));
            }
        }
        Ok(parents)
    }

    /// Climb from `txid` to the topmost absent ancestor: while a parent of
    /// the current transaction is in this wallet, not proven, older than
    /// `absence_minutes`, and unknown to the status service, the poison
    /// starts above. The climb stops at the first parent the chain knows
    /// (recorded as chain evidence), at a parent younger than the threshold
    /// (not yet indexed is not absent; the verdict was about the child),
    /// when the status service cannot answer (never climb on silence), or
    /// after `CLIMB_LIMIT` steps. Returns `(root, climbed)`: the root and
    /// the transactions passed on the way up (`txid` first; empty when
    /// `txid` is the root). Read-only apart from the memory rows.
    pub async fn poisoned_root_of(
        &self,
        services: &dyn WalletServices,
        txid: &str,
        absence_minutes: i64,
    ) -> Result<(String, Vec<String>)> {
        self.refuse_second().await?;
        let mut current = txid.to_string();
        let mut climbed: Vec<String> = Vec::new();
        for _ in 0..CLIMB_LIMIT {
            let parents = self.climbable_parents(&current).await?;
            let mut next: Option<String> = None;
            for (parent, age_minutes) in &parents {
                tokio::time::sleep(CLIMB_PACE).await;
                match chain_knowledge(services, parent).await {
                    knowledge @ (ChainKnowledge::Mined | ChainKnowledge::Known) => {
                        let status = if knowledge == ChainKnowledge::Mined {
                            BROADCAST_STATUS_MINED
                        } else {
                            BROADCAST_STATUS_SEEN
                        };
                        self.record_broadcast_status_quiet(
                            parent,
                            BROADCAST_PROVIDER_CHAIN,
                            status,
                        )
                        .await;
                        tracing::debug!(
                            child = %current,
                            parent = %parent,
                            ?knowledge,
                            "poisoned chain: parent is on the chain, the climb stops below it"
                        );
                    }
                    ChainKnowledge::Unknown if *age_minutes < absence_minutes => {
                        tracing::info!(
                            child = %current,
                            parent = %parent,
                            age_minutes,
                            absence_minutes,
                            "poisoned chain: the parent is not in the chain index yet but younger than the absence threshold; not absent, the climb stops below it"
                        );
                    }
                    ChainKnowledge::Unknown => {
                        if next.is_none() {
                            next = Some(parent.clone());
                        } else {
                            tracing::info!(
                                child = %current,
                                parent = %parent,
                                "poisoned chain: another absent parent, left for its own pass"
                            );
                        }
                    }
                    ChainKnowledge::Unavailable => {
                        tracing::warn!(
                            child = %current,
                            parent = %parent,
                            "poisoned chain: status service unavailable, the climb stops here"
                        );
                    }
                }
            }
            match next {
                Some(parent) => {
                    tracing::warn!(
                        child = %current,
                        parent = %parent,
                        "poisoned chain: the parent is absent from the chain too, climbing"
                    );
                    climbed.push(current.clone());
                    current = parent;
                }
                None => break,
            }
        }
        Ok((current, climbed))
    }

    /// [`StorageSqlx::retire_poisoned_chain`] from the topmost absent
    /// ancestor of `txid` ([`StorageSqlx::poisoned_root_of`] with
    /// `absence_minutes`).
    pub async fn retire_poisoned_chain_from(
        &self,
        services: &dyn WalletServices,
        txid: &str,
        req_status: &str,
        execute: bool,
        absence_minutes: i64,
    ) -> Result<PoisonReport> {
        let (root, climbed) = self
            .poisoned_root_of(services, txid, absence_minutes)
            .await?;
        let mut report = self
            .retire_poisoned_chain(services, &root, req_status, execute)
            .await?;
        report.origin = txid.to_string();
        report.climbed = climbed;
        Ok(report)
    }

    /// Retire `root_txid` and every unproven descendant (see the module
    /// docs). `req_status` is the root's proven_tx_req status (`"invalid"`
    /// for a phantom, `"doubleSpend"` for a named competitor); descendants
    /// always get `"invalid"`. With `execute == false` nothing is written:
    /// the report says what would happen (the root's alive check still runs,
    /// so a dry run never proposes retiring a live transaction).
    pub async fn retire_poisoned_chain(
        &self,
        services: &dyn WalletServices,
        root_txid: &str,
        req_status: &str,
        execute: bool,
    ) -> Result<PoisonReport> {
        self.refuse_second().await?;
        let now = Utc::now();
        let root_row = sqlx::query(
            "SELECT transaction_id, status, is_outgoing FROM transactions WHERE txid = ?",
        )
        .bind(root_txid)
        .fetch_optional(self.pool())
        .await?;
        let root = root_row.map(|row| {
            let is_outgoing: i64 = row.get("is_outgoing");
            PoisonedTx {
                txid: root_txid.to_string(),
                transaction_id: row.get("transaction_id"),
                status: row.get("status"),
                is_outgoing: is_outgoing != 0,
                depth: 0,
            }
        });
        let descendants = self.poisoned_descendants(root_txid).await?;
        if root.is_none() && descendants.is_empty() {
            return Ok(PoisonReport::new(root_txid, PoisonOutcome::NotFound));
        }

        // A proven transaction anywhere in the chain means the root is on
        // chain: refuse, loudly.
        if let Some(proven) = root
            .iter()
            .chain(descendants.iter())
            .find(|t| t.status == "completed")
        {
            tracing::error!(
                root = %root_txid,
                proven = %proven.txid,
                "poisoned chain: a transaction of the chain is PROVEN; the verdict on the root is wrong, nothing retired"
            );
            let mut report = PoisonReport::new(
                root_txid,
                PoisonOutcome::Refused {
                    proven_txid: proven.txid.clone(),
                },
            );
            report.chain = root.into_iter().chain(descendants).collect();
            return Ok(report);
        }

        // The alive check: the status service knowing the root promotes it
        // (mempool or chain) and ends the retire.
        let answer =
            super::process_action::reconcile_tx_status_via_services(services, root_txid).await;
        // A question that could not be asked is not an answer, and an orphan
        // is held: nothing of the chain is retired; the caller asks again.
        answer.refuse_unless_answered(root_txid)?;
        if answer.is_alive() {
            // The status service knows it: chain evidence, so no reconciler
            // re-examines the same root every pass.
            self.record_broadcast_status_quiet(
                root_txid,
                BROADCAST_PROVIDER_CHAIN,
                BROADCAST_STATUS_SEEN,
            )
            .await;
            if execute {
                sqlx::query(
                    concat!(
                        "UPDATE proven_tx_reqs SET status = 'unmined', updated_at = ?, history = ",
                        history_when_taken!(),
                        " WHERE txid = ? AND status IN ('unsent', 'sending', 'unknown', 'callback', 'unconfirmed', 'invalid')"
                    ),
                )
                .bind(now)
                .bind(root_txid)
                .write_on(self)
                .await?;
                sqlx::query(
                    "UPDATE transactions SET status = 'unproven', updated_at = ? \
                     WHERE txid = ? AND status IN ('sending', 'unproven')",
                )
                .bind(now)
                .bind(root_txid)
                .write_on(self)
                .await?;
            }
            let mut report = PoisonReport::new(root_txid, PoisonOutcome::Alive);
            report.chain = root.into_iter().chain(descendants).collect();
            return Ok(report);
        }

        let mut report = PoisonReport::new(root_txid, PoisonOutcome::Retired);
        report.chain = root.into_iter().chain(descendants).collect();
        if !execute {
            return Ok(report);
        }

        let poisoned_ids: HashSet<i64> = report.chain.iter().map(|t| t.transaction_id).collect();
        let chain = report.chain.clone();
        for tx in &chain {
            let status = if tx.depth == 0 { req_status } else { "invalid" };
            self.retire_one_poisoned(
                Some(services),
                tx,
                &poisoned_ids,
                root_txid,
                status,
                now,
                &mut report,
            )
            .await?;
        }
        report.executed = true;
        tracing::warn!(
            root = %root_txid,
            txs = report.chain.len(),
            failed = report.failed,
            restored = report.restored,
            restored_sats = report.restored_sats,
            kept_locked = report.kept,
            invalidated = report.invalidated,
            invalidated_sats = report.invalidated_sats,
            internalized = report.internalized.len(),
            "poisoned chain retired"
        );
        Ok(report)
    }

    /// The descendant half of [`StorageSqlx::retire_poisoned_chain`], for a
    /// caller that has just retired the root itself
    /// (`retire_undeliverable_tx`, the broadcast abort). Returns
    /// `(restored, kept)` over the descendants' outside inputs; nothing
    /// happens when a descendant is proven. Without `services` no chain
    /// oracle is available: every outside input stays locked and is
    /// scheduled for the re-checks (an unknown never releases money).
    pub(crate) async fn retire_poisoned_descendants(
        &self,
        services: Option<&dyn WalletServices>,
        root_txid: &str,
        root_transaction_id: i64,
        now: DateTime<Utc>,
    ) -> Result<(u32, u32)> {
        self.retire_poisoned_descendants_of(services, root_txid, root_transaction_id, &[], now)
            .await
    }

    /// [`StorageSqlx::retire_poisoned_descendants`] walked also from each
    /// row of `ended` (every row of the root's txid a competitor's checked
    /// proof ended, the received ones included), so each one's own
    /// descendants are retired with it.
    pub(crate) async fn retire_poisoned_descendants_of(
        &self,
        services: Option<&dyn WalletServices>,
        root_txid: &str,
        root_transaction_id: i64,
        ended: &[i64],
        now: DateTime<Utc>,
    ) -> Result<(u32, u32)> {
        let descendants = self.poisoned_descendants_with(root_txid, ended).await?;
        if descendants.is_empty() {
            return Ok((0, 0));
        }
        if let Some(proven) = descendants.iter().find(|t| t.status == "completed") {
            tracing::error!(
                root = %root_txid,
                proven = %proven.txid,
                "poisoned chain: a descendant is PROVEN; descendants left untouched"
            );
            return Ok((0, 0));
        }
        #[cfg(test)]
        if self.take_busy_next_descendant_retire() {
            return Err(crate::error::Error::StoreBusy {
                reason: crate::error::StoreBusyReason::SqliteBusy { code: 5 },
            });
        }
        let mut poisoned_ids: HashSet<i64> = descendants.iter().map(|t| t.transaction_id).collect();
        poisoned_ids.insert(root_transaction_id);
        poisoned_ids.extend(ended.iter().copied());
        let mut report = PoisonReport::new(root_txid, PoisonOutcome::Retired);
        for tx in &descendants {
            self.retire_one_poisoned(
                services,
                tx,
                &poisoned_ids,
                root_txid,
                "invalid",
                now,
                &mut report,
            )
            .await?;
        }
        tracing::warn!(
            root = %root_txid,
            descendants = descendants.len(),
            failed = report.failed,
            restored = report.restored,
            kept_locked = report.kept,
            invalidated = report.invalidated,
            "poisoned chain: descendants of the retired transaction retired too"
        );
        Ok((report.restored, report.kept))
    }

    /// Retire one transaction of a poisoned set: outside inputs released on
    /// verification (kept ones scheduled for re-checks), own outputs
    /// invalidated, `failed`, req at `req_status`, memory `rejected`. A
    /// non-retirable status (already `failed`) still gets its outputs
    /// invalidated and its locked inputs re-examined. Without `services`
    /// every outside input is kept and scheduled.
    ///
    /// "Not in the unspent set" is a real spend only when the coin's source
    /// is on chain (proven in this wallet, or known to the status service);
    /// a source the index has not seen yet makes the answer `Unknown`, so
    /// the coin is re-checked instead of being written off as spent.
    #[allow(clippy::too_many_arguments)]
    async fn retire_one_poisoned(
        &self,
        services: Option<&dyn WalletServices>,
        tx: &PoisonedTx,
        poisoned_ids: &HashSet<i64>,
        root_txid: &str,
        req_status: &str,
        now: DateTime<Utc>,
        report: &mut PoisonReport,
    ) -> Result<()> {
        // A transaction already ended on a checked double spend (`failed`,
        // a `spent-proven` verdict at one of its inputs) keeps every mark
        // and word that proof wrote: none of its inputs' verdicts and no
        // word of its request is rewritten by a walk that merely does not
        // know. Read now, not from the walk's snapshot, so a row ended
        // after the walk began is kept too. Its own descendants were
        // walked when it was ended; the walk reaches them through it and
        // writes them the same `invalid` word.
        if self
            .ended_on_checked_double_spend(tx.transaction_id)
            .await?
        {
            tracing::info!(
                txid = %tx.txid,
                root = %root_txid,
                marker = "poisoned_walk_kept_checked_double_spend",
                "poisoned chain: a descendant already ended on a checked double spend keeps its marks and its word"
            );
            return Ok(());
        }
        // Inputs: each asked of the chain first, with no lock held, and only
        // a coin from OUTSIDE the poisoned set. What the answers release is
        // written below, in the write that ends the transaction.
        let inputs = sqlx::query(
            "SELECT o.output_id, o.transaction_id AS parent_id, t.txid AS source_txid, \
                    o.vout, o.locking_script, o.satoshis \
             FROM outputs o JOIN transactions t ON o.transaction_id = t.transaction_id \
             WHERE o.spent_by = ?",
        )
        .bind(tx.transaction_id)
        .fetch_all(self.pool())
        .await?;
        // (output, its source, vout, satoshis) an explorer lists unspent.
        let mut unspent: Vec<(i64, String, i64, i64)> = Vec::new();
        let mut scripts = KeptScripts::default();
        for input in &inputs {
            let output_id: i64 = input.get("output_id");
            let parent_id: i64 = input.get("parent_id");
            let source_txid: Option<String> = input.get("source_txid");
            let source_txid = source_txid.unwrap_or_default();
            let vout: i64 = input.get("vout");
            let satoshis: i64 = input.get("satoshis");
            if poisoned_ids.contains(&parent_id) || source_txid == root_txid {
                tracing::debug!(
                    txid = %tx.txid,
                    source = %source_txid,
                    vout,
                    "poisoned chain: input comes from the poisoned set, stays dead"
                );
                continue;
            }
            let script = self
                .script_to_ask_with(&mut scripts, output_id, input.get("locking_script"))
                .await?;
            let verdict =
                coin_verdict(services, &source_txid, vout as u32, script.as_deref()).await;
            match verdict {
                UtxoVerdict::UnspentHint => {
                    unspent.push((output_id, source_txid, vout, satoshis));
                }
                verdict @ (UtxoVerdict::Spent | UtxoVerdict::SpentHint | UtxoVerdict::Unknown) => {
                    report.kept += 1;
                    // Only a proven spend is written as terminal; a hint
                    // and an unknown are asked again on the cadence.
                    let label = locked_verdict_label(verdict);
                    tracing::info!(
                        txid = %tx.txid,
                        source = %source_txid,
                        vout,
                        satoshis,
                        verdict = label,
                        "poisoned chain: outside input in no unspent set, stays LOCKED and is re-checked later"
                    );
                    self.schedule_locked_input_check(output_id, label).await;
                }
            }
        }

        // Own outputs never fund anything again. A received transaction's
        // outputs are internalized payments: every one of them traces to a
        // phantom source, whether still spendable (the balance overstated
        // by it) or already spent by a poisoned child.
        let outputs = sqlx::query(
            "SELECT output_id, vout, satoshis, spendable, spent_by FROM outputs \
             WHERE transaction_id = ? ORDER BY vout",
        )
        .bind(tx.transaction_id)
        .fetch_all(self.pool())
        .await?;
        for output in &outputs {
            let vout: i64 = output.get("vout");
            let satoshis: i64 = output.get("satoshis");
            let spendable: bool = output.get("spendable");
            let spent_by: Option<i64> = output.get("spent_by");
            if spendable {
                report.invalidated += 1;
                report.invalidated_sats += satoshis.max(0);
            }
            if !tx.is_outgoing {
                tracing::warn!(
                    txid = %tx.txid,
                    vout,
                    satoshis,
                    root = %root_txid,
                    was_spendable = spendable,
                    spent_by = ?spent_by,
                    "internalized payment traces to a phantom source transaction; unspendable (the balance overstated by this amount)"
                );
                report.internalized.push(InternalizedPhantom {
                    txid: tx.txid.clone(),
                    vout: vout as u32,
                    satoshis,
                });
            }
        }

        // The req, then the transaction: a retire interrupted between the
        // two leaves an `invalid` req on a live row, which review_status's
        // first check fails and its descendants check then retires from. One
        // proven since the walk, itself or by one built on it, is left whole.
        let mut write = self.write_tx().await?;
        if !self.may_end_on(&mut write, tx).await? {
            write.rollback().await?;
            return Ok(());
        }
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = ?, attempts = attempts + 1, updated_at = ? \
             WHERE txid = ? AND status NOT IN ('completed')",
        )
        .bind(req_status)
        .bind(now)
        .bind(&tx.txid)
        .execute(&mut *write)
        .await?;
        super::storage_sqlx::commit(write).await?;
        #[cfg(test)]
        if self.take_cut_next_retirement() {
            return Err(crate::error::Error::StoreBusy {
                reason: crate::error::StoreBusyReason::SqliteBusy { code: 5 },
            });
        }
        let ended = self.end_poisoned(tx, &unspent, now, report).await?;
        if !ended {
            return Ok(());
        }

        // No provider ever skips it again. (An action not signed has no txid.)
        if !tx.txid.is_empty() {
            self.mark_broadcast_rejected_quiet(&tx.txid).await;
        }

        tracing::warn!(
            txid = %tx.txid,
            depth = tx.depth,
            root = %root_txid,
            was = %tx.status,
            "poisoned chain: transaction retired"
        );
        Ok(())
    }

    /// Whether the walk may still end `tx`: its row is there, not
    /// `completed`, and no transaction built on it shows it in the chain.
    async fn may_end_on(&self, conn: &mut sqlx::SqliteConnection, tx: &PoisonedTx) -> Result<bool> {
        let word: Option<String> =
            sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
                .bind(tx.transaction_id)
                .fetch_optional(&mut *conn)
                .await?;
        let proven = word.is_none_or(|word| word == "completed")
            || !super::contested_change::shown_mined_on(conn, &[tx.transaction_id])
                .await?
                .is_empty();
        if proven {
            tracing::warn!(
                txid = %tx.txid,
                "poisoned chain: proven since the walk, left as it is"
            );
        }
        Ok(!proven)
    }

    /// THE WRITE THAT ENDS ONE OF THE CHAIN, all of it or none: a coin is
    /// freed only in the write that ends the transaction it was held for.
    /// `tx` `failed` (one ended already stays so), its own outputs
    /// unspendable, and each of `unspent` it still holds given back, but one
    /// a checked proof showed spent or another standing transaction spends.
    /// A row `completed` since the walk read it is left whole: `false`.
    async fn end_poisoned(
        &self,
        tx: &PoisonedTx,
        unspent: &[(i64, String, i64, i64)],
        now: DateTime<Utc>,
        report: &mut PoisonReport,
    ) -> Result<bool> {
        let mut write = self.write_tx().await?;
        if !self.may_end_on(&mut write, tx).await? {
            write.rollback().await?;
            return Ok(false);
        }
        let failed = sqlx::query(
            "UPDATE transactions SET status = 'failed', updated_at = ? \
             WHERE transaction_id = ? AND status <> 'failed'",
        )
        .bind(now)
        .bind(tx.transaction_id)
        .execute(&mut *write)
        .await?
        .rows_affected();
        sqlx::query("UPDATE outputs SET spendable = 0, updated_at = ? WHERE transaction_id = ?")
            .bind(now)
            .bind(tx.transaction_id)
            .execute(&mut *write)
            .await?;
        let mut released = Vec::new();
        for (output_id, ..) in unspent {
            // A coin a checked proof showed spent stays locked: an
            // explorer's unspent set never releases it.
            let freed = sqlx::query(
                "UPDATE outputs SET spendable = 1, spent_by = NULL, updated_at = ? \
                 WHERE output_id = ? AND spent_by = ? \
                   AND NOT EXISTS (SELECT 1 FROM locked_input_checks c \
                                   WHERE c.output_id = outputs.output_id AND c.last_verdict = ?)",
            )
            .bind(now)
            .bind(output_id)
            .bind(tx.transaction_id)
            .bind(super::LOCKED_VERDICT_SPENT_PROVEN)
            .execute(&mut *write)
            .await?
            .rows_affected();
            if freed > 0 {
                released.push(*output_id);
            }
        }
        let spent = super::stored_spenders::close_if_spent_here(
            &mut write,
            &released,
            Some(tx.transaction_id),
        )
        .await?;
        super::contested_change::record_ended_on(&mut write, tx.transaction_id, now).await?;
        super::storage_sqlx::commit(write).await?;
        report.failed += failed as u32;
        for (output_id, source_txid, vout, satoshis) in unspent {
            let restored = released.contains(output_id) && !spent.contains(output_id);
            if restored {
                report.restored += 1;
                report.restored_sats += (*satoshis).max(0);
            } else {
                report.kept += 1;
            }
            tracing::warn!(
                txid = %tx.txid,
                source = %source_txid,
                vout,
                satoshis,
                restored,
                "poisoned chain: outside input in an explorer's unspent set (a hint), restored to coin selection unless a proof or another transaction that stands spends it"
            );
        }
        Ok(true)
    }
}
