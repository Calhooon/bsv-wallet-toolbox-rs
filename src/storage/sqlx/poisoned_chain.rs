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
//! descendant not signed yet ends too: it can never be valid. All of the
//! chain ends in one write (`ended_line`), and its outside inputs are asked
//! after once it is committed. A chain
//! that reaches a proven transaction is refused: a proven descendant means
//! the root is on chain and the verdict was wrong.
//!
//! WHAT A BROADCASTER MAY HOLD IS NOT RETIRED (`held.rs`, the rule
//! `abortAction` reads): not a root that is held, itself or through one built
//! on it ([`PoisonOutcome::Held`]), and not a held one built on a root that
//! ended before. The report names each one left and why
//! ([`PoisonReport::left`]), on a dry run too. A checked proof settles them.

use crate::storage::sqlx::amounts::{self, and_held, NotAmounts};
use crate::storage::sqlx::stored_rows::{counted, flag, get, one_more_attempt};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

use chrono::Utc;
use sqlx::SqliteConnection;

use crate::error::Result;
use crate::services::broadcast_memory::{
    BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_MINED, BROADCAST_STATUS_SEEN,
};
use crate::services::WalletServices;

use super::broadcast_seen::network_rejects_on;
use super::competitor_proof::{take_applies_on, TakeRows};
use super::end_record::{EndCause, Why};
use super::ended_line::{double_spends_of, end_rows_on, end_these_on, ending_of, With};
use super::held::{beaten_at_depth_on, Held};
use super::spends::Line;
use super::storage_sqlx::StorageSqlx;

/// Statuses a parent may be in for the upward climb to pass through it (not
/// proven: a `completed` parent is on chain by definition).
const CLIMBABLE_STATUSES: &[&str] = &["unproven", "sending", "nosend", "failed"];

/// Pause between two chain lookups of a climb (WhatsOnChain's public rate).
const CLIMB_PACE: Duration = Duration::from_millis(350);

/// A status source's word of a transaction it holds, as a take is given.
const A_SOURCES_WORD: [(&str, &str); 1] = [(BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN)];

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
    /// Whether a retire can end a transaction of this status: every one that
    /// stands, one not signed yet too, since what it spends can never exist. A
    /// `completed` one refuses the whole retire, and one a broadcaster may
    /// hold is left ([`PoisonReport::left`]).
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
    /// does (not on a dry run, which writes nothing); nothing else is touched.
    Alive,
    /// Neither the root nor a spender of its outputs exists in this wallet.
    NotFound,
    /// A transaction of the chain is `completed` (proven): the root is on
    /// chain, the verdict was wrong. Nothing is touched.
    Refused {
        /// The proven transaction that stopped the retire.
        proven_txid: String,
    },
    /// A broadcaster may hold the root, itself or through a transaction built
    /// on it: nothing is touched, as `abortAction` refuses it. Also where the
    /// status service knows it and that word cannot be applied.
    /// [`PoisonReport::left`] says who is held and why.
    Held,
    /// The chain was retired (or, on a dry run, would be), but those of
    /// [`PoisonReport::left`].
    Retired,
}

/// A transaction of a chain that a retire leaves as it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeftTx {
    /// Transaction id.
    pub txid: String,
    /// `transactions.transaction_id`.
    pub transaction_id: i64,
    /// Why a broadcaster may hold it: its own record, or that of one built on
    /// it, which is named.
    pub why: String,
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
    /// Outside inputs released: in an explorer's unspent set (a hint), or held
    /// by an action never signed, of which nobody is asked.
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
    /// Those of `chain` a broadcaster may hold, in its order: none is retired.
    /// Read where the outcome is [`PoisonOutcome::Held`] or
    /// [`PoisonOutcome::Retired`].
    pub left: Vec<LeftTx>,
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
            left: Vec::new(),
        }
    }

    /// The txids of the chain that the retire touches: those of a retirable
    /// status, but the ones it leaves, and none under a root that is held.
    pub fn retirable_txids(&self) -> Vec<String> {
        if self.outcome == PoisonOutcome::Held {
            return Vec::new();
        }
        let left: HashSet<i64> = self.left.iter().map(|t| t.transaction_id).collect();
        self.chain
            .iter()
            .filter(|t| t.is_retirable() && !left.contains(&t.transaction_id))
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
        poisoned_descendants_on(&mut *self.pool().acquire().await?, root_txid).await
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
            let parent: String = get(row, "txid")?;
            let detail = sqlx::query(
                "SELECT status, CAST(created_at AS TEXT) AS created_at \
                 FROM transactions WHERE transaction_id = ?",
            )
            .bind(get::<i64>(row, "transaction_id")?)
            .fetch_one(self.pool())
            .await?;
            let status: String = get(&detail, "status")?;
            if CLIMBABLE_STATUSES.contains(&status.as_str()) {
                let created_at: String = get(&detail, "created_at")?;
                let created_at = super::broadcast_seen::parse_db_timestamp(&created_at);
                let age_minutes = now.signed_duration_since(created_at).num_minutes().max(0);
                parents.push((parent, age_minutes));
            }
        }
        Ok(parents)
    }

    /// Climb from `txid` to the topmost absent ancestor: while a parent of
    /// the current transaction is in this wallet, not proven, older than
    /// `absence_minutes`, and unknown to the status service, the poison
    /// starts above. The climb stops at the first parent the chain knows
    /// (recorded as chain evidence where the word can be applied), at a
    /// parent younger than the threshold (not yet indexed is not absent; the
    /// verdict was about the child),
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
                        // Recorded only where it would be applied. A fault is a
                        // no: the word is a note, never the climb's error.
                        let applies = self.would_take(parent).await.unwrap_or_else(|e| {
                            tracing::warn!(txid = %parent, error = %e, "poisoned chain: a source's word of a parent was not recorded");
                            false
                        });
                        if applies {
                            let chain = BROADCAST_PROVIDER_CHAIN;
                            self.record_broadcast_status_quiet(parent, chain, status)
                                .await;
                        }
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

    /// Whether a source's word of `txid` would be applied, by the judgement of
    /// the write that applies a take (`competitor_proof`). A header service is
    /// asked of a stored competitor; nothing is written.
    async fn would_take(&self, txid: &str) -> Result<bool> {
        let check = self.competitor_check(txid, None).await?;
        let mut conn = self.pool().acquire().await?;
        take_applies_on(&mut conn, &check, &A_SOURCES_WORD).await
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
    /// for a phantom, `"doubleSpend"` for a named competitor), but one that
    /// reads `doubleSpend` keeps it; descendants
    /// always get `"invalid"`. With `execute == false` nothing is written:
    /// the report's outcome, `chain` and `left` are those a real run would
    /// answer (the root's alive check still runs, and whether the source's
    /// word could be applied is judged, so a dry run never proposes retiring
    /// a live transaction, nor calls one alive that a real run would leave).
    /// Where no status source answers for the root, or a node holds it as an
    /// orphan, nothing is retired and the answer is
    /// [`crate::Error::RetireUnsettled`]; where one holds it and no header
    /// service answers for a stored competitor, [`PoisonOutcome::Held`].
    pub async fn retire_poisoned_chain(
        &self,
        services: &dyn WalletServices,
        root_txid: &str,
        req_status: &str,
        execute: bool,
    ) -> Result<PoisonReport> {
        self.retire_chain(services, root_txid, req_status, execute, None)
            .await
    }

    /// [`StorageSqlx::retire_poisoned_chain`] of exactly the set the caller
    /// judged (#1027). `judged` is the `chain` of a report made with
    /// `execute == false`. The set is read again in the write that retires it,
    /// and where that write would end a transaction `judged` does not name,
    /// one built since, nothing is retired and the answer is
    /// [`crate::Error::ChainNotJudged`], which names the others: list again,
    /// judge again.
    pub async fn retire_judged_chain(
        &self,
        services: &dyn WalletServices,
        root_txid: &str,
        req_status: &str,
        judged: &[PoisonedTx],
    ) -> Result<PoisonReport> {
        self.retire_chain(services, root_txid, req_status, true, Some(judged))
            .await
    }

    /// Asks the status source about `txid` and, where it holds it (mempool or
    /// chain), applies its word as every take is applied
    /// (`competitor_proof::apply_take_on`): the request `unmined`, the row
    /// `unproven`, one the wallet gave up taken back with its coins, the
    /// source on record. Answers whether that was done. `false`: the source
    /// does not hold it, or its word was not applied (another transaction's
    /// checked proof stands against it, or could not be read against the
    /// chain, or the store holds no bytes of one given up); no word is
    /// recorded then, and the request's history says why. Retires nothing,
    /// whatever the answer (#1027); [`crate::Error::RetireUnsettled`] where the
    /// source could not look.
    pub async fn raise_if_held(&self, services: &dyn WalletServices, txid: &str) -> Result<bool> {
        Ok(self.held_by_a_source(services, txid, true).await? == SourceWord::Holds)
    }

    /// The alive check of a root: what the status source says of it, its word
    /// applied where `raise`. Without `raise` the answer is the same, whether
    /// that word would be applied is judged, and nothing is written.
    async fn held_by_a_source(
        &self,
        services: &dyn WalletServices,
        txid: &str,
        raise: bool,
    ) -> Result<SourceWord> {
        let answer = super::process_action::reconcile_tx_status_via_services(services, txid).await;
        // A question that could not be asked is not an answer, and an orphan
        // is held: nothing of the chain is retired; the caller asks again.
        answer.refuse_unless_answered(txid)?;
        if !answer.is_alive() {
            return Ok(SourceWord::DoesNotHold);
        }
        // A source's word is none against the proof that has beaten it.
        let mut conn = self.pool().acquire().await?;
        if beaten_at_depth_on(&mut conn, txid).await? {
            return Ok(SourceWord::DoesNotHold);
        }
        drop(conn);
        let applies = match raise {
            true => self
                .apply_take(txid, &A_SOURCES_WORD, TakeRows::Held)
                .await?
                .applied(),
            false => self.would_take(txid).await?,
        };
        Ok(match applies {
            true => SourceWord::Holds,
            false => SourceWord::NotApplied,
        })
    }

    /// The retire of a chain, of the set `judged` alone where one is given.
    async fn retire_chain(
        &self,
        services: &dyn WalletServices,
        root_txid: &str,
        req_status: &str,
        execute: bool,
        judged: Option<&[PoisonedTx]>,
    ) -> Result<PoisonReport> {
        let (chain, held) = {
            let mut conn = self.pool().acquire().await?;
            let chain = chain_on(&mut conn, root_txid).await?;
            if let Some(report) = chain.not_to_retire(root_txid) {
                return Ok(report);
            }
            let held = chain.held_on(self, &mut conn).await?;
            (chain, held)
        };
        // The alive check: the status service knowing the root promotes it
        // (mempool or chain) and ends the retire.
        match self.held_by_a_source(services, root_txid, execute).await? {
            SourceWord::Holds => return Ok(chain.report(root_txid, PoisonOutcome::Alive)),
            SourceWord::NotApplied => return Ok(chain.report_not_applied(root_txid)),
            SourceWord::DoesNotHold => {}
        }
        if !execute {
            let outcome = match chain.root_is_held(&held) {
                true => PoisonOutcome::Held,
                false => PoisonOutcome::Retired,
            };
            return Ok(chain.report_with(root_txid, outcome, &held));
        }

        // The set as this write finds it: one built on it since the read
        // above ends with it, or refuses the retire of a set judged without it.
        let now = Utc::now();
        let mut write = self.write_tx().await?;
        let mut chain = chain_on(&mut write, root_txid).await?;
        if let Some(report) = chain.not_to_retire(root_txid) {
            write.rollback().await?;
            return Ok(report);
        }
        let held = chain.held_on(self, &mut write).await?;
        if chain.root_is_held(&held) {
            write.rollback().await?;
            let report = chain.report_with(root_txid, PoisonOutcome::Held, &held);
            tracing::warn!(
                root = %root_txid,
                left = ?report.left,
                marker = "held_payment_not_ended",
                "poisoned chain: a broadcaster may hold the root, itself or through one built on it; nothing retired"
            );
            return Ok(report);
        }
        if let Some(judged) = judged {
            let others = chain.not_named_in(judged, &held);
            if !others.is_empty() {
                write.rollback().await?;
                return Err(crate::Error::ChainNotJudged {
                    root: root_txid.to_string(),
                    others,
                });
            }
        }
        let mut report = chain.report_with(root_txid, PoisonOutcome::Retired, &held);
        // One ended on a checked double spend keeps every mark and word that
        // proof wrote.
        let over = report.chain.iter().filter(|tx| tx.status == "failed");
        let over: Vec<i64> = over.map(|tx| tx.transaction_id).collect();
        let shown = double_spends_of(&mut write, &over).await?;
        let mut touched = report.chain.clone();
        touched.retain(|tx| {
            !shown.contains(&tx.transaction_id) && !held.contains_key(&tx.transaction_id)
        });
        report.failed = counted(touched.iter().filter(|tx| tx.is_retirable()).count());
        invalidated_on(&mut write, &touched, root_txid, &mut report).await?;
        let root = touched.iter().find(|tx| tx.depth == 0);
        let roots: Vec<i64> = root.map(|tx| tx.transaction_id).into_iter().collect();
        if let Some(root) = root {
            sqlx::query(
                "UPDATE outputs SET spendable = 0, updated_at = ? \
                 WHERE transaction_id = ? AND spendable = 1",
            )
            .bind(now)
            .bind(root.transaction_id)
            .execute(&mut *write)
            .await?;
            sqlx::query(concat!(
                "UPDATE proven_tx_reqs SET status = ?, ",
                one_more_attempt!(),
                ", updated_at = ? \
                 WHERE txid = ? AND status NOT IN ('completed', 'doubleSpend')"
            ))
            .bind(req_status)
            .bind(now)
            .bind(root_txid)
            .execute(&mut *write)
            .await?;
        }
        let (line, with) = (&mut chain.line, With::WhatNobodyHolds);
        let why = Why {
            told: Some(req_status),
            root: Some(root_txid),
            ..Why::of(EndCause::Retired)
        };
        let these = (&roots[..], &chain.walked[..]);
        let mut ended = end_these_on(self, &mut write, line, these, with, why, now).await?;
        if root.is_some() {
            network_rejects_on(&mut write, &[root_txid]).await?;
        }
        super::storage_sqlx::commit(write).await?;

        ended.and_dead(root_txid);
        if let Some(root) = root {
            ended.and_itself(root.transaction_id);
        }
        let settled = self.settle_ended(Some(services), &ended).await;
        report.restored = settled.restored;
        report.restored_sats = settled.restored_sats;
        report.kept = settled.kept;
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

    /// Ends what is built on the transaction `root`, which ended before (an
    /// older store's, or one whose descendants a sync brought), in one write,
    /// but what a broadcaster may hold (`held.rs`), whose change is withheld
    /// from here on; how many ended. The outside inputs are asked after its
    /// commit: without `services` every one stays locked and is scheduled for
    /// the re-checks. Nothing where one built on it is `completed`, or where
    /// `root` no longer reads `failed`.
    pub(crate) async fn retire_poisoned_descendants(
        &self,
        services: Option<&dyn WalletServices>,
        root: i64,
    ) -> Result<usize> {
        let mut write = self.write_tx().await?;
        let mut line = super::spends::built_on(&mut write, &[root]).await?;
        let word = line.members.get(&root).map(|m| m.status.as_str());
        if word != Some("failed") {
            write.rollback().await?;
            return Ok(0);
        }
        let now = Utc::now();
        let built: Vec<i64> = line.walk(&[root]).into_iter().map(|(id, _)| id).collect();
        let with = With::WhatNobodyHolds;
        let ending = ending_of(self, &mut write, &line, &[root], &built, with).await?;
        if ending.standing.is_empty() {
            // Met at every pass until a proof settles what is held: nothing
            // is written again.
            super::contested_change::record_ended_with(&mut write, &line, &[root], now).await?;
            super::storage_sqlx::commit(write).await?;
            return Ok(0);
        }
        // Of `root` nothing is written: it ended before.
        let why = Why::of(EndCause::NotKnown);
        let ended = end_rows_on(&mut write, &mut line, &[root], ending, why, now).await?;
        super::storage_sqlx::commit(write).await?;
        let settled = self.settle_ended(services, &ended).await;
        tracing::warn!(
            root,
            descendants = ended.with_it.len(),
            restored = settled.restored,
            kept_locked = settled.kept,
            "poisoned chain: descendants of an ended transaction ended too"
        );
        Ok(ended.with_it.len())
    }
}

/// What a status source's word came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SourceWord {
    /// It holds the transaction, and its word is applied (on a dry run, would
    /// be).
    Holds,
    /// It holds the transaction, and its word is refused or withheld.
    NotApplied,
    /// It does not hold it, or a checked proof has beaten it.
    DoesNotHold,
}

/// A transaction and what is built on it, as one read finds them.
struct Chain {
    line: Line,
    /// Its row, where the store holds one.
    root: Option<PoisonedTx>,
    /// Every transaction built on it, the nearest first.
    walked: Vec<i64>,
    /// Those of `walked` a retire has something to do with: one that ended and
    /// holds no coin is walked through and has nothing left to retire.
    built: Vec<PoisonedTx>,
}

impl Chain {
    fn report(&self, root_txid: &str, outcome: PoisonOutcome) -> PoisonReport {
        let mut report = PoisonReport::new(root_txid, outcome);
        report.chain = self.root.iter().chain(&self.built).cloned().collect();
        report
    }

    /// The report of a chain whose root a status source holds, where its word
    /// was not applied: nothing is retired, and nothing is recorded that would
    /// hold the root.
    fn report_not_applied(&self, root_txid: &str) -> PoisonReport {
        let mut report = self.report(root_txid, PoisonOutcome::Held);
        let root = report.chain.iter().filter(|tx| tx.depth == 0);
        let left = root.map(|root| LeftTx {
            txid: root.txid.clone(),
            transaction_id: root.transaction_id,
            why: "a status source holds it, and its word cannot be applied: a real run notes why in the request's history".to_string(),
        });
        report.left = left.collect();
        report
    }

    /// [`Self::report`], with those of `held` it leaves.
    fn report_with(
        &self,
        root_txid: &str,
        outcome: PoisonOutcome,
        held: &HashMap<i64, Held>,
    ) -> PoisonReport {
        let mut report = self.report(root_txid, outcome);
        let left = report.chain.iter().filter_map(|tx| {
            Some(LeftTx {
                txid: tx.txid.clone(),
                transaction_id: tx.transaction_id,
                why: held.get(&tx.transaction_id)?.why(),
            })
        });
        report.left = left.collect();
        report
    }

    /// Those of the chain a broadcaster may hold.
    async fn held_on(
        &self,
        storage: &StorageSqlx,
        conn: &mut SqliteConnection,
    ) -> Result<HashMap<i64, Held>> {
        let root = self.root.iter().map(|root| root.transaction_id);
        let ids: Vec<i64> = root.chain(self.walked.iter().copied()).collect();
        storage.held_on(conn, &self.line, &ids).await
    }

    /// Whether the root stands and is held. One that ended before does not
    /// stand, whatever holds what is built on it.
    fn root_is_held(&self, held: &HashMap<i64, Held>) -> bool {
        self.root
            .as_ref()
            .is_some_and(|root| root.status != "failed" && held.contains_key(&root.transaction_id))
    }

    /// The report of a chain no retire may end: there is none, or one of it
    /// is proven, so that the verdict on the root is wrong.
    fn not_to_retire(&self, root_txid: &str) -> Option<PoisonReport> {
        if self.root.is_none() && self.built.is_empty() {
            return Some(PoisonReport::new(root_txid, PoisonOutcome::NotFound));
        }
        let mut chain = self.root.iter().chain(&self.built);
        let proven_txid = chain.find(|t| t.status == "completed")?.txid.clone();
        tracing::error!(
            root = %root_txid,
            proven = %proven_txid,
            "poisoned chain: a transaction of the chain is PROVEN; the verdict on the root is wrong, nothing retired"
        );
        Some(self.report(root_txid, PoisonOutcome::Refused { proven_txid }))
    }

    /// Those a retire would end that `judged` does not name: by txid, or by
    /// row for an action not signed yet.
    fn not_named_in(&self, judged: &[PoisonedTx], held: &HashMap<i64, Held>) -> Vec<String> {
        let judged: HashSet<i64> = judged.iter().map(|t| t.transaction_id).collect();
        let chain = self.root.iter().chain(&self.built);
        chain
            .filter(|t| t.is_retirable() && !judged.contains(&t.transaction_id))
            .filter(|t| !held.contains_key(&t.transaction_id))
            .map(|t| match t.txid.as_str() {
                "" => format!("unsigned action (transaction_id {})", t.transaction_id),
                txid => txid.to_string(),
            })
            .collect()
    }
}

/// [`StorageSqlx::poisoned_descendants`], read on `conn`.
pub(super) async fn poisoned_descendants_on(
    conn: &mut SqliteConnection,
    root_txid: &str,
) -> Result<Vec<PoisonedTx>> {
    Ok(chain_on(conn, root_txid).await?.built)
}

/// [`Chain`] of `root_txid`, read on `conn`.
async fn chain_on(conn: &mut SqliteConnection, root_txid: &str) -> Result<Chain> {
    let root: Option<i64> =
        sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ? LIMIT 1")
            .bind(root_txid)
            .fetch_optional(&mut *conn)
            .await?;
    // A root this wallet holds no row of (a coin received from a transaction
    // it never recorded) is found by its own outputs, and what spends them is
    // the walk's first step.
    let from = match root {
        Some(root) => vec![root],
        None => super::spends::spenders_of(conn, root_txid).await?,
    };
    let line = super::spends::built_on(conn, &from).await?;
    let mut walked = line.walk(&from);
    if root.is_none() {
        let first = from.iter().map(|id| (*id, 1));
        walked = first
            .chain(
                walked
                    .iter()
                    .map(|(id, depth)| (*id, depth.saturating_add(1))),
            )
            .collect();
    }
    let mut built = Vec::new();
    for (id, depth) in &walked {
        built.extend(poisoned_on(conn, *id, *depth).await?);
    }
    let root = match root {
        Some(id) => poisoned_on(conn, id, 0).await?,
        None => None,
    };
    Ok(Chain {
        line,
        root,
        walked: walked.into_iter().map(|(id, _)| id).collect(),
        built,
    })
}

/// The row `id` as one of a chain at `depth`; `None` for one built on the root
/// that ended and holds no coin.
async fn poisoned_on(
    conn: &mut SqliteConnection,
    id: i64,
    depth: u32,
) -> Result<Option<PoisonedTx>> {
    let row = sqlx::query(
        "SELECT txid, status, is_outgoing FROM transactions t WHERE transaction_id = ?1 \
         AND (?2 = 0 OR status <> 'failed' OR EXISTS \
              (SELECT 1 FROM outputs o WHERE o.spent_by = t.transaction_id))",
    )
    .bind(id)
    .bind(depth)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some(PoisonedTx {
        txid: get::<Option<String>>(&row, "txid")?.unwrap_or_default(),
        transaction_id: id,
        status: get(&row, "status")?,
        is_outgoing: flag(&row, "is_outgoing")?,
        depth,
    }))
}

/// What the retire of `chain` closes, into `report`, read ahead of its writes.
/// A received transaction's outputs are internalized payments: every one of
/// them traces to a phantom source, whether still spendable (the balance
/// overstated by it) or already spent by a poisoned child.
async fn invalidated_on(
    conn: &mut SqliteConnection,
    chain: &[PoisonedTx],
    root_txid: &str,
    report: &mut PoisonReport,
) -> Result<()> {
    let mut no_amounts = NotAmounts::default();
    for tx in chain {
        let outputs = sqlx::query(
            "SELECT output_id, vout, satoshis, spendable FROM outputs WHERE transaction_id = ? ORDER BY vout",
        )
        .bind(tx.transaction_id)
        .fetch_all(&mut *conn)
        .await?;
        for row in &outputs {
            let Some((vout, satoshis)) = no_amounts.read(row)? else {
                continue;
            };
            let satoshis = amounts::signed("an output", satoshis)?;
            let spendable = flag(row, "spendable")?;
            if spendable {
                report.invalidated = report.invalidated.saturating_add(1);
                report.invalidated_sats = and_held(report.invalidated_sats, satoshis);
            }
            if !tx.is_outgoing {
                tracing::warn!(
                    txid = %tx.txid,
                    vout,
                    satoshis,
                    root = %root_txid,
                    was_spendable = spendable,
                    "internalized payment traces to a phantom source transaction; unspendable (the balance overstated by this amount)"
                );
                report.internalized.push(InternalizedPhantom {
                    txid: tx.txid.clone(),
                    vout,
                    satoshis,
                });
            }
        }
    }
    no_amounts.warn("retire of a chain");
    Ok(())
}
