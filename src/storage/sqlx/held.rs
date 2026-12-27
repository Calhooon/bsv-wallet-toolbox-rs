//! WHAT A BROADCASTER HOLDS, AND WHAT SHOWS IT DEAD (#944). One definition,
//! read by `abortAction` and by every road that writes a transaction `failed`.
//!
//! HELD. A broadcaster may hold a payment where the store has a take of it
//! on record ([`super::abort_action::stored_accepting_word`]: the status a
//! take writes, a word in its history, a broadcaster's or a tracker's row, a
//! proof), or where its post record does not say that every broadcaster keeps
//! nothing of it (`PostRecord::left`: in flight, not reported, a word short
//! of a refusal). A payment one that is held is built on is held with it: the
//! post of the one carried the other whole.
//!
//! DEAD. A held payment is over on a checked proof of another transaction
//! that spends a coin it spends, or a coin something it is built on spends,
//! at the depth this store asks of every proof (`monitor_state`, the proof
//! gate). Nothing else is evidence: no broadcaster's word, no status source's
//! not knowing it, no request that reads `invalid`, no host's word, no age
//! and no count.
//!
//! So a held payment ends on that evidence alone, whatever road asks for its
//! end, and does not end because what it is built on ended.

use std::collections::{BTreeSet, HashMap, HashSet};

use sqlx::SqliteConnection;

use super::abort_action::stored_accepting_word;
use super::spends::Line;
use super::storage_sqlx::StorageSqlx;
use crate::error::{Error, Result};

/// Why a broadcaster may hold a transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HeldWord {
    /// A take, or a proof, on record.
    Accepted(String),
    /// The post record cannot say that no broadcaster has it.
    MayHaveLeft(String),
}

impl HeldWord {
    /// The word itself.
    pub fn word(&self) -> &str {
        match self {
            Self::Accepted(word) | Self::MayHaveLeft(word) => word,
        }
    }
}

/// A transaction of a line that a broadcaster may hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Held {
    pub word: HeldWord,
    /// The transaction built on it whose word this is, where it is not its
    /// own.
    pub through: Option<String>,
}

impl Held {
    /// Held by its own record.
    pub fn itself(word: HeldWord) -> Self {
        Self {
            word,
            through: None,
        }
    }

    /// The reason, for a report and a log.
    pub fn why(&self) -> String {
        let said = match &self.word {
            HeldWord::Accepted(word) => format!("has a recorded acceptance ({word})"),
            HeldWord::MayHaveLeft(word) => format!("was {word}"),
        };
        match &self.through {
            None => format!("it {said}"),
            Some(txid) => format!("transaction {txid}, built on it, {said}"),
        }
    }

    /// The refusal of `operation` on `txid`; `what` is what the operation
    /// does to a transaction ("aborted").
    pub fn refusal(&self, operation: &str, txid: &str, what: &str) -> Error {
        Error::InvalidTransactionStatus(match (&self.word, &self.through) {
            (HeldWord::Accepted(word), None) => format!(
                "cannot {operation}: transaction {txid} has a recorded acceptance ({word}); only a transaction never accepted can be retired"
            ),
            (HeldWord::MayHaveLeft(word), None) => format!(
                "cannot {operation}: transaction {txid} was {word}; only a transaction every broadcaster keeps nothing of can be {what}"
            ),
            (_, Some(_)) => format!(
                "cannot {operation}: transaction {txid} is held: {}; only a transaction every broadcaster keeps nothing of can be {what}",
                self.why()
            ),
        })
    }
}

impl StorageSqlx {
    /// Whether a broadcaster may hold `txid` itself, and why.
    pub(super) async fn held_word_on(
        &self,
        conn: &mut SqliteConnection,
        txid: &str,
    ) -> Result<Option<HeldWord>> {
        if let Some(word) = stored_accepting_word(conn, txid).await? {
            return Ok(Some(HeldWord::Accepted(word)));
        }
        let record = self.post_record_on(conn, txid).await?;
        Ok(record.left().map(HeldWord::MayHaveLeft))
    }

    /// Which of `ids` and of what is built on them is held and not shown
    /// dead: each itself, or through one built on it. `line` holds them all
    /// (`spends::built_on`). One that ended before is not held, and an action
    /// not signed yet has no bytes to hold.
    pub(super) async fn held_on(
        &self,
        conn: &mut SqliteConnection,
        line: &Line,
        ids: &[i64],
    ) -> Result<HashMap<i64, Held>> {
        let walked = line.walk(ids);
        let mut asked: BTreeSet<i64> = ids.iter().copied().collect();
        asked.extend(walked.iter().map(|(id, _)| *id));
        let mut held: HashMap<i64, Held> = HashMap::new();
        for id in &asked {
            let Some(member) = line.members.get(id).filter(|m| m.status != "failed") else {
                continue;
            };
            let Some(txid) = member.txid.as_deref().filter(|txid| !txid.is_empty()) else {
                continue;
            };
            let Some(word) = self.held_word_on(conn, txid).await? else {
                continue;
            };
            if member.status != "completed" && beaten_at_depth_on(conn, txid).await? {
                continue;
            }
            held.insert(*id, Held::itself(word));
        }
        if held.is_empty() {
            return Ok(held);
        }
        // What each is built on, within the line.
        let mut makers: HashMap<i64, Vec<i64>> = HashMap::new();
        for (maker, _, by) in &line.spends {
            makers.entry(*by).or_default().push(*maker);
        }
        let mut next: Vec<i64> = held.keys().copied().collect();
        next.sort_unstable();
        while let Some(id) = next.pop() {
            let through = match &held[&id].through {
                None => line.members[&id].txid.clone(),
                through => through.clone(),
            };
            let word = held[&id].word.clone();
            for maker in makers.get(&id).into_iter().flatten() {
                if !held.contains_key(maker) {
                    let (word, through) = (word.clone(), through.clone());
                    held.insert(*maker, Held { word, through });
                    next.push(*maker);
                }
            }
        }
        held.retain(|id, _| line.members[id].status != "failed");
        Ok(held)
    }

    /// [`Self::held_on`] of every row of `txid`, the first of them that is
    /// held: for a road that would end a payment on a word.
    pub(super) async fn held_txid_on(
        &self,
        conn: &mut SqliteConnection,
        txid: &str,
    ) -> Result<Option<Held>> {
        let rows: Vec<i64> = sqlx::query_scalar(
            "SELECT transaction_id FROM transactions WHERE txid = ? ORDER BY transaction_id",
        )
        .bind(txid)
        .fetch_all(&mut *conn)
        .await?;
        let line = super::spends::built_on(conn, &rows).await?;
        let mut held = self.held_on(conn, &line, &rows).await?;
        Ok(rows.iter().find_map(|id| held.remove(id)))
    }
}

/// Another transaction spends a coin of `?1` (`[txid, vout]` each), on a
/// proof this store checked, no higher than `?3`; `?2` is the spender asked
/// for.
fn beaten_sql() -> String {
    format!(
        "SELECT EXISTS (SELECT 1 FROM json_each(?1) coin \
           CROSS JOIN tx_inputs i ON i.source_txid = coin.value ->> 0 \
             AND i.source_vout = coin.value ->> 1 AND i.vin IS NOT NULL AND i.txid <> ?2 \
           CROSS JOIN {} WHERE p.txid = i.txid AND p.height <= ?3)",
        super::held_receipts::CHECKED_PROOF_JOIN
    )
}

/// Whether a checked proof, at the depth this store asks, shows that `txid`
/// can never be mined: one of another transaction that spends a coin it
/// spends, or a coin that something it is built on spends, no further up than
/// a `completed` one. Read from the bytes the store holds and its own proofs;
/// a coin marked spent with no such proof is no evidence, and nobody is asked.
pub(crate) async fn beaten_at_depth_on(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let gate = super::monitor_state::read_proof_gate_on(conn).await?;
    if gate == 0 {
        return Ok(false);
    }
    let mut seen: HashSet<String> = HashSet::new();
    let mut next = vec![txid.to_ascii_lowercase()];
    while let Some(txid) = next.pop() {
        if !seen.insert(txid.clone()) {
            continue;
        }
        let Some(tx) = super::abort_recovery::held_transaction_on(conn, &txid).await? else {
            continue;
        };
        let coins = super::competitor_proof::inputs_of(&tx);
        let sources = serde_json::to_string(&coins)?;
        let beaten: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(beaten_sql()))
            .bind(&sources)
            .bind(&txid)
            .bind(i64::from(gate))
            .fetch_one(&mut *conn)
            .await?;
        if beaten {
            return Ok(true);
        }
        let parents: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT lower(t.txid) FROM json_each(?) coin \
             CROSS JOIN transactions t ON t.txid IN (coin.value ->> 0, upper(coin.value ->> 0)) \
             WHERE t.status <> 'completed'",
        )
        .bind(&sources)
        .fetch_all(&mut *conn)
        .await?;
        next.extend(parents);
    }
    Ok(false)
}
