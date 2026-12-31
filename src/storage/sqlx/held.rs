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
use super::amounts::IS_INDEX;
use super::broadcast_seen::service_of;
use super::contested_change::shown_mined_txid_on;
use super::held_receipts::{HELD_WORDS, REPLACED_BLOCK};
use super::spends::Line;
use super::storage_sqlx::StorageSqlx;
use crate::error::{Error, Result};
use crate::services::broadcast_memory::{BROADCAST_PROVIDER_CHAIN, BROADCAST_PROVIDER_NETWORK};
use crate::storage::sent::{shown_name, SentBecause};

/// The word for a transaction that a mined one built on it shows in the chain.
const SHOWN_WORD: &str = "a transaction built on it is proven";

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

    /// Whether a take or a proof of the transaction itself is on record: no
    /// service is asked of one that is.
    pub fn on_record(&self) -> bool {
        self.through.is_none() && matches!(self.word, HeldWord::Accepted(_))
    }

    /// Whether it is held because the chain shows it, by one built on it.
    fn is_shown(&self) -> bool {
        matches!(&self.word, HeldWord::Accepted(word) if word == SHOWN_WORD)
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
    async fn held_word_on(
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
        let shown = line.shown();
        let mut beaten = Beaten::default();
        for id in &asked {
            let Some(member) = line.members.get(id).filter(|m| m.status != "failed") else {
                continue;
            };
            let Some(txid) = member.txid.as_deref().filter(|txid| !txid.is_empty()) else {
                continue;
            };
            let in_chain = line.shown_by_another(*id, &shown);
            let word = match self.held_word_on(conn, txid).await? {
                Some(HeldWord::Accepted(word)) => HeldWord::Accepted(word),
                // The chain's word goes ahead of what the post record cannot
                // say.
                _ if in_chain => HeldWord::Accepted(SHOWN_WORD.to_string()),
                Some(word) => word,
                None => continue,
            };
            let settled = in_chain || member.status == "completed";
            if settled || !beaten.of(conn, txid).await? {
                held.insert(*id, Held::itself(word));
            }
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

    /// Why `held`, the answer of [`Self::held_on`] of `txid`, keeps its abort
    /// closed, for the person who sent it: a post of it that is out, the
    /// services that may hold it, or what is built on it. `carried` where the
    /// wallet never sent it by itself and one built on it is held: its bytes
    /// left with that one's.
    pub(super) async fn closed_by_on(
        &self,
        conn: &mut SqliteConnection,
        txid: &str,
        held: &Held,
        carried: bool,
    ) -> Result<SentBecause> {
        if carried || held.through.is_some() || held.is_shown() {
            return Ok(SentBecause::BuiltOnItMayBeHeld);
        }
        let taken = matches!(held.word, HeldWord::Accepted(_));
        if !taken && self.posts_in_flight.holds(txid) {
            return Ok(SentBecause::PostOut);
        }
        let by = self.holders_on(conn, txid, taken).await?;
        Ok(SentBecause::MayBeHeld { by })
    }

    /// The services that may hold `txid`, by the name each is shown by and in
    /// that order: those whose word of it is short of "keeps nothing"; where
    /// it is `taken`, those that took it; and where no post of it that was out
    /// alone has reported, those a post is still out to, or, where the record
    /// names none, every one on it, whoever else holds it.
    async fn holders_on(
        &self,
        conn: &mut SqliteConnection,
        txid: &str,
        taken: bool,
    ) -> Result<Vec<String>> {
        let record = self.post_record_on(conn, txid).await?;
        let said = super::heard::said_on(conn, txid).await?;
        let shown = |name: &str| shown_name(name).into_owned();
        let answers = record.answers.iter();
        let holding = answers.clone().filter(|answer| !answer.keeps_nothing);
        let mut by: BTreeSet<String> = holding.map(|answer| shown(&answer.broadcaster)).collect();
        if taken {
            let took: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT provider FROM broadcast_seen WHERE txid = ? \
                 AND status IN ({HELD_WORDS}, 'handed')"
            )))
            .bind(txid)
            .fetch_all(&mut *conn)
            .await?;
            // A row under one of these names is no service's own.
            let nobody = [
                BROADCAST_PROVIDER_NETWORK,
                BROADCAST_PROVIDER_CHAIN,
                REPLACED_BLOCK,
            ];
            let took = took.iter().map(|name| service_of(name));
            let took = took.filter(|name| !nobody.contains(name));
            by.extend(took.map(shown));
            let took = said.iter().filter(|service| service.last_take.is_some());
            by.extend(took.map(|service| service.service.clone()));
        }
        if record.unreported {
            let out = said.iter().filter(|service| service.out);
            by.extend(out.map(|service| service.service.clone()));
            if !said.iter().any(|service| service.out) {
                by.extend(said.iter().map(|service| service.service.clone()));
                by.extend(answers.map(|answer| shown(&answer.broadcaster)));
            }
        }
        Ok(by.into_iter().collect())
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

    /// [`Self::held_txid_on`] for a host's retire, which ends the request of
    /// `txid` and those rows of it that were sent. Where a row stands that the
    /// retire does not end (one that reads as never sent), what is on record
    /// of it holds it whatever has beaten it: its request is not ended beside
    /// it. Where no row stands, by what is on record of it.
    pub(super) async fn held_request_on(
        &self,
        conn: &mut SqliteConnection,
        txid: &str,
    ) -> Result<Option<Held>> {
        let held = self.held_txid_on(conn, txid).await?;
        let (stands, sent): (bool, bool) = sqlx::query_as(
            "SELECT COUNT(*) > 0, COALESCE(SUM(status IN ('sending', 'unproven')), 0) > 0 \
             FROM transactions WHERE txid = ? AND status <> 'failed'",
        )
        .bind(txid)
        .fetch_one(&mut *conn)
        .await?;
        if held.is_some() || sent {
            return Ok(held);
        }
        if stands {
            return Ok(self.held_word_on(conn, txid).await?.map(Held::itself));
        }
        let word = match stored_accepting_word(conn, txid).await? {
            Some(word) => word,
            None if shown_mined_txid_on(conn, txid).await? => SHOWN_WORD.to_string(),
            None => return Ok(None),
        };
        let beaten = beaten_at_depth_on(conn, txid).await?;
        Ok((!beaten).then(|| Held::itself(HeldWord::Accepted(word))))
    }
}

/// The place in `?1` (`[txid, vout]` each) of each coin another transaction
/// than `?2` spends, on a proof this store checked, no higher than `?3`.
fn lost_sql() -> String {
    format!(
        "SELECT coin.key FROM json_each(?1) coin \
           CROSS JOIN tx_inputs i ON i.source_txid = coin.value ->> 0 \
             AND i.source_vout = coin.value ->> 1 AND i.vin IS NOT NULL AND i.txid <> ?2 \
           CROSS JOIN {} WHERE p.txid = i.txid AND p.height <= ?3",
        super::held_receipts::CHECKED_PROOF_JOIN
    )
}

/// [`Beaten::of`] of `txid` alone.
pub(crate) async fn beaten_at_depth_on(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    Beaten::default().of(conn, txid).await
}

/// Which transactions a checked proof, at the depth this store asks, shows
/// can never be mined, as `conn` reads the store: each is looked at once,
/// however many that are built on it are asked of. For one read of the store:
/// it is not kept past a write.
#[derive(Debug, Default)]
struct Beaten {
    /// The depth, once read: no proof higher than it is evidence.
    gate: Option<u32>,
    /// By txid in lower case, whether it can never be mined.
    known: HashMap<String, bool>,
}

impl Beaten {
    /// Whether the proof of another transaction shows it of `txid`: one that
    /// spends a coin it spends, or a coin that something it is built on
    /// spends, no further up than a `completed` one. Read from the bytes the
    /// store holds and its own proofs; a coin marked spent with no such proof
    /// is no evidence, and nobody is asked.
    async fn of(&mut self, conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
        let gate = match self.gate {
            Some(gate) => gate,
            None => super::monitor_state::read_proof_gate_on(conn).await?,
        };
        self.gate = Some(gate);
        if gate == 0 {
            return Ok(false);
        }
        // The way up from `txid`, each with those it is built on that were
        // not looked at yet. No way comes back to itself: the bytes hash.
        let mut way: Vec<(String, Vec<String>)> = Vec::new();
        let mut next = Some(txid.to_ascii_lowercase());
        loop {
            if let Some(txid) = next.take() {
                let above = match self.known.get(&txid) {
                    Some(false) => Some(Vec::new()),
                    Some(true) => None,
                    None => not_beaten_itself_on(conn, &txid, gate).await?,
                };
                let is_beaten = above.is_none();
                way.push((txid, above.unwrap_or_default()));
                if is_beaten {
                    // So is each on the way, which is built on it.
                    self.known
                        .extend(way.into_iter().map(|(txid, _)| (txid, true)));
                    return Ok(true);
                }
            }
            let Some((_, above)) = way.last_mut() else {
                return Ok(false);
            };
            next = above.pop();
            if next.is_none() {
                self.known.extend(way.pop().map(|(txid, _)| (txid, false)));
            }
        }
    }
}

/// None where the checked proof of another transaction, no higher than
/// `gate`, spends a coin that `txid` (lower case) itself spends; else the
/// transactions it is built on, but for the `completed` ones.
async fn not_beaten_itself_on(
    conn: &mut SqliteConnection,
    txid: &str,
    gate: u32,
) -> Result<Option<Vec<String>>> {
    let Some(tx) = super::abort_recovery::held_transaction_on(conn, txid).await? else {
        return Ok(Some(Vec::new()));
    };
    let coins = super::competitor_proof::inputs_of(&tx);
    let sources = serde_json::to_string(&coins)?;
    let beaten = format!("SELECT EXISTS ({})", lost_sql());
    let is_beaten: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(beaten))
        .bind(&sources)
        .bind(txid)
        .bind(i64::from(gate))
        .fetch_one(&mut *conn)
        .await?;
    if is_beaten {
        return Ok(None);
    }
    let above = sqlx::query_scalar(
        "SELECT DISTINCT lower(t.txid) FROM json_each(?) coin \
         CROSS JOIN transactions t ON t.txid IN (coin.value ->> 0, upper(coin.value ->> 0)) \
         WHERE t.status <> 'completed'",
    )
    .bind(&sources)
    .fetch_all(&mut *conn)
    .await?;
    Ok(Some(above))
}

/// Whether `txid`, a payment that ended, can never be mined as the store
/// reads now ([`beaten_at_depth_on`]). Where the store holds its own checked
/// proof too, or one built on it is shown in the chain, the evidence is not
/// one, and it is not said.
pub(super) async fn beaten_for_good_on(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    if !beaten_at_depth_on(conn, txid).await? {
        return Ok(false);
    }
    let own = super::held_receipts::checked_proof_condition("lower(?)");
    let own: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {own}")))
        .bind(txid)
        .fetch_one(&mut *conn)
        .await?;
    Ok(!own && !shown_mined_txid_on(conn, txid).await?)
}

/// Why a coin an ended transaction spent is no coin to give back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Lost {
    /// Another transaction spends it, on the evidence that ends a payment.
    ToAnother,
    /// What makes it is shown dead on that evidence.
    NeverMade,
}

/// Which of `outputs`, the coins the transaction `txid` spent, are not to be
/// given back when it ends. What makes them is read where `makers`, for a
/// payment that was sent.
pub(super) async fn lost_on(
    conn: &mut SqliteConnection,
    txid: &str,
    outputs: &[i64],
    makers: bool,
) -> Result<Vec<(i64, Lost)>> {
    let gate = super::monitor_state::read_proof_gate_on(conn).await?;
    if gate == 0 || outputs.is_empty() {
        return Ok(Vec::new());
    }
    let coins: Vec<(i64, String, i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT o.output_id, lower(COALESCE(NULLIF(o.txid, ''), m.txid)), o.vout, m.status \
         FROM json_each(?) asked CROSS JOIN outputs o ON o.output_id = asked.value \
         CROSS JOIN transactions m ON m.transaction_id = o.transaction_id \
         WHERE m.txid IS NOT NULL AND {IS_INDEX}",
    )))
    .bind(serde_json::to_string(outputs)?)
    .fetch_all(&mut *conn)
    .await?;
    let outpoints: Vec<(&str, i64)> = coins.iter().map(|(_, t, v, _)| (t.as_str(), *v)).collect();
    let spent: HashSet<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(lost_sql()))
        .bind(serde_json::to_string(&outpoints)?)
        .bind(txid.to_ascii_lowercase())
        .bind(i64::from(gate))
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .collect();
    let mut lost = Vec::new();
    let mut dead: HashMap<&str, bool> = HashMap::new();
    for (at, (output, maker, _, status)) in (0i64..).zip(&coins) {
        if spent.contains(&at) {
            lost.push((*output, Lost::ToAnother));
            continue;
        }
        if !makers || status == "completed" {
            continue;
        }
        let is_dead = match dead.get(maker.as_str()) {
            Some(is_dead) => *is_dead,
            None => beaten_at_depth_on(conn, maker).await?,
        };
        dead.insert(maker, is_dead);
        if is_dead {
            lost.push((*output, Lost::NeverMade));
        }
    }
    Ok(lost)
}

#[cfg(test)]
#[path = "held_tests.rs"]
mod tests;
