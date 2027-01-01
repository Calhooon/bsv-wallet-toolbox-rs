//! A payment a broadcaster took, while no proof has settled it: when the
//! proof pass reads its status, when it asks again, and the offer of one no
//! status source knows any more. When is `services::cadence::next_act`'s to
//! say; this module keeps what it is asked with.
//!
//! A received payment that is held and that no node has taken is asked about
//! at the same pace, from the first new block the pass meets it at: a status
//! source that holds it takes it. It is not offered here, the send-waiting
//! pass posts it (`offers.rs`), and no answer here ends it.
//!
//! Kept on the payment's request, in its history under [`REASKS_KEY`]
//! ([`Reasks`]). The request's own `attempts` and `updated_at` move at every
//! pass and cannot say it.
//!
//! Nothing here lowers a count: a word that the network holds the payment
//! starts the wait again and leaves the count. The count goes when the
//! payment leaves the schedule ([`history_off_schedule!`]).
//!
//! Who took the payment last, and whether that broadcaster has pushed its
//! word since, is beside it under [`LAST_TAKE_KEY`] ([`LastTake`]), written
//! by the write that applies a take and by a push alone.
//!
//! An offer changes no status but upward. Taken, the one write that applies
//! a take is made again and names the taker. Refused, the payment keeps its
//! word and the record that a broadcaster took it; the refusal is a note.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};

use super::offers::{has_waited, without_offer_note, OFFERED_AGAIN_NOTE};
use super::send_waiting::{append_req_history_note, history_object, post_beef_words};
use super::{
    commit, FindProvenTxReqsArgs, Result, StorageSqlx, TableProvenTxReq, WalletServices,
    WalletStorageReader,
};
use crate::lock_utils::{lock_read, lock_write};
use crate::services::broadcast_memory::{
    is_global_provider, BroadcastSeenRecord, BroadcastStatus, BROADCAST_PROVIDER_CHAIN,
    BROADCAST_STATUS_SEEN,
};
use crate::services::cadence::{next_act, NextAct, OfferPace, Standing, Whose};
use crate::services::post_answer::ByIdAnswer;
use crate::services::{GetStatusForTxidsResult, TxStatusDetail};
use crate::storage::sent::{memory_name, HeardWord};
use crate::storage::sqlx::beaten::beaten_condition;
use crate::storage::sqlx::broadcast_seen::{
    latest_word_condition, one_word_a_service, parse_db_timestamp,
};
use crate::storage::sqlx::heard;
use crate::storage::sqlx::held_receipts::{
    node_or_proof_condition, taken_condition, REPLACED_BLOCK,
};
use crate::storage::sqlx::internalize_answer::{answered, named_competitors, takes_of};
use crate::storage::sqlx::post_record::{hear_on, PostStart};
use crate::storage::sqlx::process_action::AliveCheck;
use crate::storage::sqlx::stored_rows::{get, readable};

/// The key of a request's history that holds its [`Reasks`].
pub(super) const REASKS_KEY: &str = "reasks";

/// The key of a request's history that holds its [`LastTake`].
const LAST_TAKE_KEY: &str = "lastTake";

/// "The request is that of a received payment that is held and that no node
/// has taken": an expression over `proven_tx_reqs`.
const HELD_AND_NOT_TAKEN: &str = "proven_tx_reqs.status = 'unsent' \
     AND EXISTS (SELECT 1 FROM transactions t WHERE t.txid = proven_tx_reqs.txid \
       AND t.status = 'sending' AND t.is_outgoing = 0)";

/// How long a re-ask that could not be made waits: a source or the
/// broadcasters did not answer.
const UNANSWERED_REASK_MINUTES: i64 = 10;

/// `history` for a request that leaves the schedule: its counts go.
macro_rules! history_off_schedule {
    () => {
        "CASE WHEN json_valid(history) THEN json_remove(history, '$.offers', '$.reasks', '$.lastTake') ELSE history END"
    };
}
/// `history` for a request a take raises: a payment already waiting for its
/// proof keeps its counts.
macro_rules! history_when_taken {
    () => {
        "CASE WHEN status NOT IN ('unmined', 'unknown', 'callback', 'unconfirmed') AND json_valid(history) THEN json_remove(history, '$.offers', '$.reasks', '$.lastTake') ELSE history END"
    };
}
pub(in crate::storage::sqlx) use {history_off_schedule, history_when_taken};

/// The host's pace and when the next re-ask is due, shared by every handle
/// of a store.
#[derive(Default)]
pub(super) struct OfferClock {
    pace: std::sync::RwLock<OfferPace>,
    /// No re-ask is due before it; `None` until a pass has looked.
    next_reask: std::sync::RwLock<Option<DateTime<Utc>>>,
}

/// What the schedule knows of one payment a broadcaster took.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Reasks {
    /// The re-asks that settled nothing.
    reasks: u32,
    /// The first new block since the last take; `None` until a pass meets
    /// it.
    from: Option<u32>,
    /// When it was last asked after, or a source last held it.
    last_at: Option<DateTime<Utc>>,
    /// When it was last offered, answered or not.
    tried_at: Option<DateTime<Utc>>,
    /// Someone said it is in a block and no proof is stored: read by every
    /// pass until one is, or until every source answers that it is absent.
    in_block: bool,
}

/// The last take of a payment that waits for its proof. `broadcast_seen`
/// cannot say it: its row for a broadcaster outlives a later take by
/// another, and a status read writes the same `seen` there as a push.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct LastTake {
    /// The broadcasters that took it; none where the take named none.
    by: Vec<String>,
    /// The one of them that has pushed its word to this host since.
    pushed_by: Option<String>,
}

impl LastTake {
    /// `kept` after the words of one take: broadcasters that took the
    /// payment, on whichever word, or one's push that it is seen (`pushed`).
    /// A push with no take on record is the take. `None` where nothing
    /// changes: a status source's word, a push by another than the last
    /// takers, a push repeated.
    fn after(kept: Option<&Self>, words: &[(&str, &str)], pushed: bool) -> Option<Self> {
        let by: Vec<String> = words
            .iter()
            .filter(|(provider, _)| !is_global_provider(provider))
            .map(|(provider, _)| provider.to_string())
            .collect();
        if !pushed {
            return (words.is_empty() || !by.is_empty()).then_some(Self {
                by,
                pushed_by: None,
            });
        }
        let pusher = by.first()?;
        let mut take = kept.cloned().unwrap_or_else(|| Self {
            by: vec![pusher.clone()],
            pushed_by: None,
        });
        if take.pushed_by.is_some() || !take.by.iter().any(|p| p == pusher) {
            return None;
        }
        take.pushed_by = Some(pusher.clone());
        Some(take)
    }
}

/// What a request's history holds of both, read in one parse.
#[derive(Default, serde::Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Kept {
    reasks: Reasks,
    last_take: Option<LastTake>,
    /// The rest is parsed as [`history_object`] parses it, so both ways of
    /// [`Self::read`] take the same text for a JSON object.
    #[serde(flatten)]
    _rest: HashMap<String, serde_json::Value>,
}

impl Kept {
    fn read(history: &str) -> Self {
        // Most requests have neither: no parse for them.
        if !history.contains(REASKS_KEY) && !history.contains(LAST_TAKE_KEY) {
            return Self::default();
        }
        // Straight into their types; where one of the two is not in its
        // form, each is read by itself and the other stands.
        serde_json::from_str(history).unwrap_or_else(|_| {
            let mut object = history_object(history);
            Self {
                reasks: read_key(&mut object, REASKS_KEY).unwrap_or_default(),
                last_take: read_key(&mut object, LAST_TAKE_KEY),
                ..Self::default()
            }
        })
    }
}

fn read_key<T: serde::de::DeserializeOwned>(
    object: &mut serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Option<T> {
    serde_json::from_value(object.remove(key)?).ok()
}

/// Write down what the words of one take, `(provider, word)` each, say of
/// the last take of `txid`, on the write that records them. The new blocks
/// are counted again from a broadcaster's acceptance. Only a request that
/// waits for its proof, and whose history is a JSON object, holds it.
/// `pushed`: the words are a broadcaster's push, not the answer to a post.
pub(in crate::storage::sqlx) async fn record_last_take_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    words: &[(&str, &str)],
    pushed: bool,
) -> Result<()> {
    let history: Option<String> = sqlx::query_scalar(
        "SELECT history FROM proven_tx_reqs \
         WHERE txid = ? AND status IN ('unmined', 'unknown', 'callback', 'unconfirmed')",
    )
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(history) = history else {
        return Ok(());
    };
    let kept = Kept::read(&history);
    let Some(take) = LastTake::after(kept.last_take.as_ref(), words, pushed) else {
        return Ok(());
    };
    if take.pushed_by.is_none() && kept.reasks.from.is_some() {
        patch_reasks_on(conn, txid, &serde_json::json!({ "from": null })).await?;
    }
    // Replaced whole: `by` is a list.
    patch_history_on(conn, txid, &serde_json::json!({ LAST_TAKE_KEY: take })).await
}

/// One payment on the schedule, in one pass.
struct Scheduled {
    /// The state its history held when the pass read it.
    before: Reasks,
    state: Reasks,
    /// What its wait runs from.
    last: DateTime<Utc>,
    wait: std::time::Duration,
    reask_due: bool,
    /// The send-waiting pass posts it: here it is asked about alone.
    asked_alone: bool,
}

impl Scheduled {
    /// A re-ask was made at `now`, or a source holds the payment: the wait
    /// runs from now.
    fn heard(&mut self, now: DateTime<Utc>) {
        self.last = now;
        self.state.last_at = Some(now);
        if self.reask_due {
            self.state.reasks = self.state.reasks.saturating_add(1);
            self.reask_due = false;
        }
    }

    /// It was tried at `now` and no broadcaster answered for it, though the
    /// broadcasters are not silent: the wait runs from now, the count stays.
    fn unanswered(&mut self, now: DateTime<Utc>) {
        self.last = now;
        self.state.last_at = Some(now);
    }
}

/// When one pass is made: what its schedule is asked with beside a payment.
struct Turn {
    pace: OfferPace,
    now: DateTime<Utc>,
    /// The processed height, and whether no pass has asked at it yet.
    gate: u32,
    new_block: bool,
}

impl Turn {
    /// A payment kept as `before`, made at `created_at`, that a source last
    /// said it holds at `hint`, by [`next_act`], and whether this pass asks
    /// after it. `pushes`: its last taker tells this host of it by itself.
    fn of(
        &self,
        before: Reasks,
        pushes: bool,
        hint: Option<DateTime<Utc>>,
        created_at: DateTime<Utc>,
    ) -> (Scheduled, bool) {
        let mut state = before;
        // The first new block of a payment met now: this one, or the next.
        let first_block = self.gate.saturating_add(u32::from(!self.new_block));
        let from = *state.from.get_or_insert(first_block);
        let last = state.last_at.max(hint).unwrap_or(created_at);
        let act = next_act(
            &self.pace,
            Whose::Own,
            Standing::Taken {
                pushes,
                // Those before the one this pass may be made at.
                blocks_since_take: self.gate.saturating_sub(from),
                reasks_made: state.reasks,
            },
        );
        let (wait, read_now) = match act {
            NextAct::ReadStatusAtNextBlockOrReask { wait } => (wait, self.new_block),
            NextAct::Reask { wait } | NextAct::OfferAgain { wait } => (wait, false),
            // Never said of a payment with this standing.
            NextAct::EndHold => (self.pace.cap, false),
        };
        let reask_due = has_waited(last, wait, self.now);
        let is_asked = reask_due || read_now || state.in_block;
        let payment = Scheduled {
            before,
            state,
            last,
            wait,
            reask_due,
            asked_alone: false,
        };
        (payment, is_asked)
    }
}

/// The payments of one pass that are on the schedule, by txid.
pub(super) struct ReaskPass {
    scheduled: HashMap<String, Scheduled>,
    /// When the pass was made, ahead of what it asks.
    made_at: DateTime<Utc>,
}

impl StorageSqlx {
    pub(super) fn offer_pace(&self) -> Result<OfferPace> {
        Ok(*lock_read(&self.offer_clock.pace)?)
    }

    pub(super) fn set_offer_pace_impl(&self, pace: OfferPace) -> Result<()> {
        pace.check()?;
        *lock_write(&self.offer_clock.pace)? = pace;
        *lock_write(&self.offer_clock.next_reask)? = None;
        Ok(())
    }

    /// Is a re-ask due? Answered from memory: the last pass said when.
    pub(super) fn reask_is_due(&self) -> bool {
        lock_read(&self.offer_clock.next_reask)
            .map(|next| next.is_none_or(|next| next <= Utc::now()))
            .unwrap_or(true)
    }

    /// Of `reqs`, the ones this pass asks after: every request that is no
    /// taken payment waiting for its proof, and of those, and of the received
    /// payments that are held, the ones [`next_act`] names. `gate` is the
    /// processed height, `new_block` whether a pass has not asked at it yet.
    pub(super) async fn on_schedule(
        &self,
        reqs: Vec<TableProvenTxReq>,
        gate: u32,
        new_block: bool,
    ) -> Result<(Vec<TableProvenTxReq>, ReaskPass)> {
        let turn = Turn {
            pace: self.offer_pace()?,
            now: Utc::now(),
            gate,
            new_block,
        };
        let mut taken = self.taken_and_unproven().await?;
        let mut asked = Vec::with_capacity(reqs.len());
        let mut scheduled = HashMap::with_capacity(taken.len());
        for req in reqs {
            let Some((hint, seen_by)) = taken.remove(&req.proven_tx_req_id) else {
                asked.push(req);
                continue;
            };
            // Read beside this store's own record of the word: a history
            // synced from another store tells of pushes to that one's host.
            let kept = Kept::read(&req.history);
            let pushed_by = kept.last_take.and_then(|take| take.pushed_by);
            let pushes = pushed_by.is_some_and(|by| seen_by.iter().any(|p| p == memory_name(&by)));
            let (payment, is_asked) = turn.of(kept.reasks, pushes, hint, req.created_at);
            if is_asked {
                asked.push(req.clone());
            }
            scheduled.insert(req.txid, payment);
        }
        let mut held = Vec::new();
        for (txid, history, created_at) in self.held_and_not_taken().await? {
            let kept = Kept::read(&history);
            let (mut payment, is_asked) = turn.of(kept.reasks, false, None, created_at);
            payment.asked_alone = true;
            if is_asked {
                held.push(txid.clone());
            }
            scheduled.insert(txid, payment);
        }
        if !held.is_empty() {
            let of_these = FindProvenTxReqsArgs {
                txids: Some(held),
                ..Default::default()
            };
            asked.extend(self.find_proven_tx_reqs(of_these).await?);
        }
        let made_at = turn.now;
        Ok((asked, ReaskPass { scheduled, made_at }))
    }

    /// The requests, not taken by a node yet, of received payments that are
    /// held: txid, history, and when each was made.
    async fn held_and_not_taken(&self) -> Result<Vec<(String, String, DateTime<Utc>)>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT proven_tx_req_id, txid, history, created_at FROM proven_tx_reqs WHERE {HELD_AND_NOT_TAKEN}"
        )))
        .fetch_all(self.pool())
        .await?;
        readable(&rows, |row| {
            let txid = get(row, "txid")?;
            Ok((txid, get(row, "history")?, get(row, "created_at")?))
        })
    }

    /// The payments a broadcaster took that wait for their proof, by the id
    /// of their request: when one last said it holds the payment, and those
    /// whose word here is that it is seen, each by its one name. One no broadcaster
    /// has taken is the send-waiting pass's. A received payment a node holds
    /// that waits, held, for its proof is among them. What the store kept of a
    /// block that left the chain, and a word kept from before a service's
    /// latest one, are nobody's word of now. Grouped in the order
    /// of the status index, so SQLite sorts nothing.
    pub(super) async fn taken_and_unproven(
        &self,
    ) -> Result<HashMap<i64, (Option<DateTime<Utc>>, Vec<String>)>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT r.proven_tx_req_id, r.txid, \
               json_group_array(json_array(s.provider, s.status, CAST(s.seen_at AS TEXT))) \
                 FILTER (WHERE s.txid IS NOT NULL) AS words \
             FROM proven_tx_reqs r \
             LEFT JOIN broadcast_seen s ON s.txid = r.txid \
               AND s.provider NOT IN ('network', '{REPLACED_BLOCK}') AND {} \
             WHERE r.status IN ('unmined', 'unknown', 'callback', 'unconfirmed') \
               AND EXISTS (SELECT 1 FROM transactions t WHERE t.txid = r.txid \
                 AND (t.status = 'unproven' OR (t.status = 'sending' AND t.is_outgoing = 0))) \
             GROUP BY r.status, r.proven_tx_req_id",
            latest_word_condition("s.provider")
        )))
        .fetch_all(self.pool())
        .await?;
        let taken = readable(&rows, |row| {
            let id = get(row, "proven_tx_req_id")?;
            let words: Vec<(String, String, String)> =
                serde_json::from_str(&get::<String>(row, "words")?)?;
            let txid: String = get(row, "txid")?;
            let words = words
                .into_iter()
                .map(|(provider, status, at)| BroadcastSeenRecord {
                    txid: txid.clone(),
                    provider,
                    status,
                    seen_at: parse_db_timestamp(&at),
                });
            let mut words = one_word_a_service(words.collect());
            words.retain(|word| {
                let said = word.ladder_status();
                said.is_some_and(BroadcastStatus::says_it_is_held)
            });
            let last = words.iter().map(|word| word.seen_at).max();
            words.retain(|word| {
                word.status == BROADCAST_STATUS_SEEN && word.provider != BROADCAST_PROVIDER_CHAIN
            });
            let seen_by = words.into_iter().map(|word| word.provider).collect();
            Ok((id, (last, seen_by)))
        })?;
        Ok(taken.into_iter().collect())
    }

    /// What `answer` said of the payments asked after, written down, and the
    /// re-ask of each that is due: one that is absent ([`AliveCheck::of`]) is
    /// offered to the broadcasters again. Nothing more is asked of a status
    /// source.
    pub(super) async fn follow_schedule(
        &self,
        mut pass: ReaskPass,
        asked: &[TableProvenTxReq],
        answer: &Result<GetStatusForTxidsResult>,
        services: &dyn WalletServices,
    ) -> Result<()> {
        let now = Utc::now();
        let mut details: HashMap<&str, &TxStatusDetail> = HashMap::new();
        for detail in answer.iter().flat_map(|a| &a.results) {
            details.entry(detail.txid.as_str()).or_insert(detail);
        }
        let mut heard = Vec::new();
        let mut alive = Vec::new();
        let mut absent = Vec::new();
        for req in asked {
            let detail = details.get(req.txid.as_str()).copied();
            let said = AliveCheck::from_detail(answer, detail);
            let Some(payment) = pass.scheduled.get_mut(&req.txid) else {
                if said == AliveCheck::Alive {
                    alive.push(req.txid.as_str());
                }
                continue;
            };
            match said {
                AliveCheck::CouldNotLook => {}
                AliveCheck::Alive => {
                    alive.push(req.txid.as_str());
                    payment.heard(now);
                    payment.state.in_block |= detail.is_some_and(|d| d.status == "mined");
                }
                // An orphan lacks its ancestors, which an offer carries.
                AliveCheck::NotAlive | AliveCheck::Orphan => {
                    payment.state.in_block = false;
                    if payment.reask_due && payment.asked_alone {
                        payment.heard(now);
                    } else if payment.reask_due {
                        absent.push(req.txid.as_str());
                    }
                }
            }
            if payment.state != payment.before {
                heard.push((req.txid.as_str(), payment.before, payment.state));
            }
        }
        let words = said_by_id(asked, answer, pass.made_at);
        self.write_reasks(&heard, &words).await?;
        let offered = self
            .offer_absent(&mut pass.scheduled, absent, services)
            .await;
        self.set_next_reask(&pass, now)?;
        self.record_first_node_word(&alive).await?;
        offered
    }

    /// A status source holds each of `alive`: the word of a node, for a
    /// received payment that has none on record (held on a broadcaster's
    /// receipt, taken by an earlier version, or come by a sync), or that is
    /// held though a word on record takes it. Through the one write that
    /// applies a take, so a held one is counted from this pass on.
    async fn record_first_node_word(&self, alive: &[&str]) -> Result<()> {
        if alive.is_empty() {
            return Ok(());
        }
        let wanting: HashSet<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT t.txid FROM transactions t WHERE t.status IN ('unproven', 'sending') \
             AND t.is_outgoing = 0 AND t.txid IS NOT NULL AND NOT {} \
             AND (NOT {} OR (t.status = 'sending' AND {}))",
            beaten_condition("t.txid"),
            node_or_proof_condition("t.txid"),
            taken_condition("t.txid")
        )))
        .fetch_all(self.pool())
        .await?
        .into_iter()
        .collect();
        for txid in alive.iter().filter(|txid| wanting.contains(**txid)) {
            let word = (BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN);
            self.promote_taken(txid, &[word]).await?;
        }
        Ok(())
    }

    /// When the next re-ask is due, for [`Self::reask_is_due`]. A payment
    /// taken after this pass waits at least the threshold.
    pub(super) fn set_next_reask(&self, pass: &ReaskPass, now: DateTime<Utc>) -> Result<()> {
        let pace = self.offer_pace()?;
        let after = |from: DateTime<Utc>, wait: std::time::Duration| {
            chrono::Duration::from_std(wait)
                .ok()
                .and_then(|wait| from.checked_add_signed(wait))
                .unwrap_or(DateTime::<Utc>::MAX_UTC)
        };
        let soonest = pass
            .scheduled
            .values()
            .map(|payment| {
                let due = after(payment.last, payment.wait);
                if due <= now {
                    now.checked_add_signed(chrono::Duration::minutes(UNANSWERED_REASK_MINUTES))
                        .unwrap_or(due)
                } else {
                    due
                }
            })
            .min();
        let bound = after(now, pace.threshold.min(pace.cap));
        *lock_write(&self.offer_clock.next_reask)? =
            Some(soonest.map_or(bound, |due| due.min(bound)));
        Ok(())
    }

    /// Offer the payments `absent`, least recently offered first.
    async fn offer_absent(
        &self,
        scheduled: &mut HashMap<String, Scheduled>,
        mut absent: Vec<&str>,
        services: &dyn WalletServices,
    ) -> Result<()> {
        let now = Utc::now();
        if absent.is_empty() || !self.broadcasters_due(now).await? {
            return Ok(());
        }
        absent.sort_by_key(|txid| {
            scheduled
                .get(*txid)
                .map(|p| p.state.tried_at.or(Some(p.last)))
        });

        let mut heard = false;
        for txid in absent {
            let Some(payment) = scheduled.get_mut(txid) else {
                continue;
            };
            payment.state.tried_at = Some(now);
            let (beef, carried) = match self.beef_to_announce(txid).await {
                Ok(built) => built,
                Err(e) => {
                    // Nothing to post, and so no answer to count. It waits
                    // again, so its ancestors are not looked for at every
                    // pass.
                    tracing::warn!(txid = %txid, error = %e, "a forgotten payment could not be put together to be offered again");
                    payment.unanswered(now);
                    self.write_offer(txid, payment.state, None).await?;
                    continue;
                }
            };
            // A store that cannot take the record ends the pass: nothing was
            // tried, and the payment stays due.
            // In flight until this offer's words are written.
            let in_flight = self.in_flight(&carried);
            let own = in_flight.own();
            if let PostStart::Refused(ended) =
                self.start_post(own, &[txid.to_string()], &carried).await?
            {
                // Ended since this pass read it: nothing is offered, and it
                // waits again as one that could not be put together.
                tracing::warn!(txid = %txid, ended = %ended, marker = "ended_payment_not_offered", "a forgotten payment carries a transaction that has ended: not offered");
                payment.unanswered(now);
                self.write_offer(txid, payment.state, None).await?;
                continue;
            }
            let words = services.post_beef(&beef, &[txid.to_string()]).await;
            let words = words.unwrap_or_else(|e| {
                tracing::warn!(txid = %txid, error = %e, "the offer of a forgotten payment reached no broadcaster");
                Vec::new()
            });
            self.record_post_answers(own, txid, &words).await;
            let was_answered = answered(&words, txid);
            if was_answered && !heard {
                self.broadcasters_answered().await?;
                heard = true;
            }
            // With another payment answered in this same pass, silence is
            // about this one: it waits again, uncounted.
            if was_answered {
                payment.heard(now);
            } else if heard {
                payment.unanswered(now);
            }
            let takers = takes_of(&words, txid);
            let state = payment.state;
            if !takers.is_empty() {
                // The take counts the new blocks again; nothing lowers the
                // count of re-asks.
                self.write_offer(txid, state, None).await?;
                self.promote_taken(txid, &takers).await?;
                tracing::info!(txid = %txid, takers = ?takers, reasks = state.reasks, marker = "forgotten_payment_taken_again", "a payment no node held was offered again and taken");
            } else if was_answered {
                let note = serde_json::json!({
                    "when": now.to_rfc3339(),
                    "what": OFFERED_AGAIN_NOTE,
                    "words": post_beef_words(&words),
                });
                self.write_offer(txid, state, Some(note)).await?;
                self.queue_competitors(txid, &named_competitors(&words))
                    .await?;
                tracing::warn!(txid = %txid, reasks = state.reasks, marker = "forgotten_payment_refused", "a payment no node holds was offered again and refused: it keeps its word, and the next offer stands");
            } else {
                self.write_offer(txid, state, None).await?;
                if !heard {
                    self.broadcasters_were_silent(now).await?;
                    break;
                }
            }
        }
        Ok(())
    }

    /// Write each payment's new state, and beside them the `words` that the
    /// record of what each service said keeps, all in one write. Only the fields
    /// that changed: a word pushed meanwhile stands. A request that left the
    /// schedule meanwhile is not touched.
    async fn write_reasks(
        &self,
        states: &[(&str, Reasks, Reasks)],
        words: &[SaidById<'_>],
    ) -> Result<()> {
        if states.is_empty() && words.is_empty() {
            return Ok(());
        }
        let mut tx = self.write_tx().await?;
        for (txid, before, after) in states {
            patch_reasks_on(&mut tx, txid, &changed(before, after)?).await?;
        }
        for said in words {
            hear_on(&mut tx, said.txid, |history| said.kept_in(history)).await?;
        }
        commit(tx).await
    }

    /// Write one offered payment's state, with `note` in place of its older
    /// one.
    async fn write_offer(
        &self,
        txid: &str,
        state: Reasks,
        note: Option<serde_json::Value>,
    ) -> Result<()> {
        self.rewrite_req_history(txid, |history| {
            let mut object = history_object(history);
            object.insert(REASKS_KEY.to_string(), serde_json::json!(state));
            let history = serde_json::Value::Object(object).to_string();
            match note {
                None => history,
                Some(note) => append_req_history_note(&without_offer_note(&history), txid, note),
            }
        })
        .await?;
        Ok(())
    }

    /// `txid` was said to be in a block: every pass asks for its proof until
    /// one is stored.
    pub(super) async fn ask_for_proof_next_impl(&self, txid: &str) -> Result<()> {
        // Read first: a word about a transaction that waits for no proof
        // here, or a word heard twice, takes no writer.
        let history: Option<String> = sqlx::query_scalar(
            "SELECT history FROM proven_tx_reqs \
             WHERE txid = ? AND status IN ('unmined', 'unknown', 'callback', 'unconfirmed')",
        )
        .bind(txid)
        .fetch_optional(self.pool())
        .await?;
        if history.is_none_or(|history| Kept::read(&history).reasks.in_block) {
            return Ok(());
        }
        let mut tx = self.write_tx().await?;
        patch_reasks_on(&mut tx, txid, &serde_json::json!({ "inBlock": true })).await?;
        super::commit(tx).await
    }
}

/// What one service answered to the pass, asked by the id.
struct SaidById<'a> {
    txid: &'a str,
    instance: &'a str,
    word: HeardWord,
    /// The question was put after it.
    asked: DateTime<Utc>,
}

impl SaidById<'_> {
    /// `history` with the word on its record; `None` where nothing changes.
    fn kept_in(&self, history: &str) -> Option<String> {
        heard::asked(history, self.instance, &self.word, self.asked)
    }
}

/// Of the answers each service gave of `reqs` by the id, those that are news
/// on the record of their payment, as the pass read it. `made_at`: when the
/// pass was made, ahead of its question.
fn said_by_id<'a>(
    reqs: &'a [TableProvenTxReq],
    answer: &'a Result<GetStatusForTxidsResult>,
    made_at: DateTime<Utc>,
) -> Vec<SaidById<'a>> {
    let histories: HashMap<&str, &str> = reqs
        .iter()
        .map(|req| (req.txid.as_str(), req.history.as_str()))
        .collect();
    let now = Utc::now();
    let answers = answer.iter().flat_map(|answer| &answer.heard);
    answers
        .filter(|heard| heard.answer != ByIdAnswer::CannotSay)
        .filter_map(|heard| {
            let history = histories.get(heard.txid.as_str())?;
            let word = HeardWord::of_question(&heard.instance, &heard.txid, &heard.answer, now);
            let said = SaidById {
                txid: &heard.txid,
                instance: &heard.instance,
                word,
                asked: made_at,
            };
            said.kept_in(history).is_some().then_some(said)
        })
        .collect()
}

/// The fields of `after` that differ from `before`.
fn changed(before: &Reasks, after: &Reasks) -> Result<serde_json::Value> {
    let before = serde_json::to_value(before)?;
    let mut after = serde_json::to_value(after)?;
    if let Some(fields) = after.as_object_mut() {
        fields.retain(|key, value| before.get(key) != Some(value));
    }
    Ok(after)
}

/// Merge `fields` into the kept [`Reasks`] of `txid` ([`patch_history_on`]).
async fn patch_reasks_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    fields: &serde_json::Value,
) -> Result<()> {
    patch_history_on(conn, txid, &serde_json::json!({ REASKS_KEY: fields })).await
}

/// Merge `patch` into the history of `txid`'s request, where it waits for
/// its proof or is held ([`HELD_AND_NOT_TAKEN`]). A history that is no JSON
/// object is left as it is.
async fn patch_history_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    patch: &serde_json::Value,
) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE proven_tx_reqs \
         SET history = json_patch(CASE WHEN history = '' THEN '{{}}' ELSE history END, ?) \
         WHERE txid = ? \
           AND (status IN ('unmined', 'unknown', 'callback', 'unconfirmed') OR ({HELD_AND_NOT_TAKEN})) \
           AND CASE WHEN history = '' THEN 1 WHEN json_valid(history) \
                 THEN json_type(history) = 'object' ELSE 0 END"
    )))
    .bind(patch.to_string())
    .bind(txid)
    .execute(&mut *conn)
    .await?;
    Ok(())
}
