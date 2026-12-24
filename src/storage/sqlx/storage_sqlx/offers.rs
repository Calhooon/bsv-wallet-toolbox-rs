//! Offering a payment no broadcaster has taken again: the state the schedule
//! (`services::cadence::next_act`) is asked with, the end of a received
//! payment's hold, and how long silent broadcasters are left alone.
//!
//! What is kept, with no column of its own:
//!
//! - on the payment's request, in its history under [`OFFERS_KEY`]: how many
//!   posts of it a broadcaster answered, what its wait runs from, and when
//!   it was last tried ([`Offers`]). Counted there and not in `attempts`,
//!   which silence moves too.
//! - for the broadcasters together, in `monitor_state`: how many tries in a
//!   row none of them answered, and when the last was. Silence is theirs,
//!   not a payment's: while they are left alone nothing is offered but a
//!   payment never yet tried, and one payment is tried after each pause.
//!
//! A payment a broadcaster took is `reasks.rs`'s.

use chrono::{DateTime, Utc};

use super::retirement::fail_rows_on;
use super::send_waiting::{append_req_history_note, history_object};
use super::{
    commit, hashing_copy_on, holds_several_users_on, parse_input_txids, rebuild_beef_for_post,
    Error, Result, StorageSqlx, TableProvenTxReq, WalletServices,
};
use crate::services::broadcast_memory::{BROADCAST_PROVIDER_CHAIN, BROADCAST_STATUS_SEEN};
use crate::services::cadence::{
    next_act, send_waiting_reask_minutes, NextAct, OfferPace, Standing, Whose,
};
use crate::storage::sqlx::held_receipts::was_taken;
use crate::storage::sqlx::process_action::{reconcile_tx_status_via_services, AliveCheck};
use crate::storage::sqlx::recovery_records::{carried_whole, record_posted_on};
use crate::storage::sqlx::unmined_cause::UnminedCause;

/// The key of a request's history that holds its [`Offers`].
const OFFERS_KEY: &str = "offers";

/// The `what` of the note a refused offer leaves, one a request: the newest
/// replaces the one before.
pub(crate) const OFFERED_AGAIN_NOTE: &str = "offeredAgain";

/// The `what` of the note that says why a received payment ended.
pub(crate) const HOLD_ENDED_NOTE: &str = "holdEnded";
/// Its `why`: every offer was made and no broadcaster took it.
const WHY_NOBODY_TOOK_IT: &str = "noBroadcasterTookIt";

/// The row of `monitor_state` that says how long the broadcasters have been
/// silent: `value` the tries in a row, `updated_at` the time of the last.
const SILENCE_KEY: &str = "broadcasters_silent";

/// Has `wait` passed at `now` since `last`?
pub(super) fn has_waited(
    last: DateTime<Utc>,
    wait: std::time::Duration,
    now: DateTime<Utc>,
) -> bool {
    (now - last).to_std().is_ok_and(|passed| passed >= wait)
}

/// What the schedule knows of one payment no broadcaster has taken.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct Offers {
    /// Posts some broadcaster answered and none took, the opening one among
    /// them.
    posts: u32,
    /// What its wait runs from: the last of them, or a later post that met
    /// silence while the broadcasters answered for others. `None` before
    /// either: it is offered as soon as the broadcasters may be asked.
    #[serde(rename = "lastAt", skip_serializing_if = "Option::is_none")]
    last: Option<DateTime<Utc>>,
    /// The last post, answered or not: whose turn it is.
    #[serde(rename = "triedAt", skip_serializing_if = "Option::is_none")]
    tried: Option<DateTime<Utc>>,
    /// When [`StorageSqlx::end_hold`] last found that it may not end yet.
    #[serde(rename = "endAskedAt", skip_serializing_if = "Option::is_none")]
    end_asked: Option<DateTime<Utc>>,
}

/// How the broadcasters met one post that none of them took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::storage::sqlx) enum Met {
    /// One at least answered for this payment.
    Answer,
    /// None answered for it, though one answered in the same pass: the
    /// silence is about this payment. It waits again; its count stays.
    SilenceBesideAnswers,
    /// None answered at all: the broadcasters are left alone, and nothing
    /// moves on the payment.
    Silence,
}

impl Met {
    /// `answered` for this payment, else whether any was `heard` in the pass.
    pub(super) fn of(answered: bool, heard: bool) -> Self {
        match (answered, heard) {
            (true, _) => Self::Answer,
            (false, true) => Self::SilenceBesideAnswers,
            (false, false) => Self::Silence,
        }
    }
}

impl Offers {
    /// The state `history` keeps, or that of a payment never posted.
    fn read(history: &str) -> Self {
        history_object(history)
            .remove(OFFERS_KEY)
            .and_then(|kept| serde_json::from_value(kept).ok())
            .unwrap_or_default()
    }

    /// The state after a post at `now` that `met` this.
    fn after(self, met: Met, now: DateTime<Utc>) -> Self {
        Self {
            posts: self.posts.saturating_add(u32::from(met == Met::Answer)),
            last: if met == Met::Silence {
                self.last
            } else {
                Some(now)
            },
            tried: Some(now),
            end_asked: self.end_asked,
        }
    }

    /// The offers since the opening post.
    fn offers_nobody_took(&self) -> u32 {
        self.posts.saturating_sub(1)
    }

    /// What is next. Its wait runs from `last`.
    fn next(&self, pace: &OfferPace, whose: Whose) -> NextAct {
        next_act(
            pace,
            whose,
            Standing::Untaken {
                offers_nobody_took: self.offers_nobody_took(),
            },
        )
    }

    /// May its end be asked for at `now`? At once after its last offer; where
    /// it could not end then, after each wait an own payment would have.
    fn end_is_due(&self, pace: &OfferPace, now: DateTime<Utc>) -> bool {
        let Some(asked) = self.end_asked else {
            return true;
        };
        match self.next(pace, Whose::Own) {
            NextAct::OfferAgain { wait }
            | NextAct::Reask { wait }
            | NextAct::ReadStatusAtNextBlockOrReask { wait } => has_waited(asked, wait, now),
            NextAct::EndHold => true,
        }
    }

    fn write(self, history: &str) -> String {
        let mut object = history_object(history);
        object.insert(OFFERS_KEY.to_string(), serde_json::json!(self));
        serde_json::Value::Object(object).to_string()
    }
}

/// What a post of a payment no broadcaster has taken leaves on its request.
pub(super) struct WaitingAfterPost {
    /// The history with the post counted.
    pub(super) history: String,
    /// Minutes to the payment's own next offer, a begun one whole; `None`
    /// when there is none: its hold is over.
    pub(super) next_minutes: Option<u64>,
}

/// `history` after a post at `now` that nobody took and that `met` this.
/// `whose` is whose payment it is.
pub(super) fn waiting_after_post(
    history: &str,
    pace: &OfferPace,
    whose: Whose,
    met: Met,
    now: DateTime<Utc>,
) -> WaitingAfterPost {
    let after = Offers::read(history).after(met, now);
    WaitingAfterPost {
        history: after.write(history),
        next_minutes: match after.next(pace, whose) {
            // Offered as soon as the broadcasters may be asked.
            _ if after.last.is_none() => Some(0),
            NextAct::OfferAgain { wait }
            | NextAct::Reask { wait }
            | NextAct::ReadStatusAtNextBlockOrReask { wait } => Some(wait.as_secs().div_ceil(60)),
            NextAct::EndHold => None,
        },
    }
}

/// Whose payment `txid` is while no broadcaster has taken it: received when
/// every live row of it is one a payer gave the wallet.
pub(super) async fn whose_on(conn: &mut sqlx::SqliteConnection, txid: &str) -> Result<Whose> {
    let received: Option<bool> = sqlx::query_scalar(
        "SELECT MAX(is_outgoing) = 0 FROM transactions WHERE txid = ? AND status <> 'failed'",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?;
    Ok(if received == Some(true) {
        Whose::Received
    } else {
        Whose::Own
    })
}

/// One payment the send-waiting pass acts on now.
pub(super) enum WaitingAct {
    Offer(TableProvenTxReq),
    EndHold(TableProvenTxReq),
}

/// The broadcasters' own back-off.
impl StorageSqlx {
    /// How many tries in a row no broadcaster answered, and the last of them.
    async fn broadcasters_silence(&self) -> Result<Option<(u32, DateTime<Utc>)>> {
        let row: Option<(i64, DateTime<Utc>)> =
            sqlx::query_as("SELECT value, updated_at FROM monitor_state WHERE key = ?")
                .bind(SILENCE_KEY)
                .fetch_optional(self.pool())
                .await?;
        Ok(row.map(|(silences, at)| (u32::try_from(silences).unwrap_or(u32::MAX), at)))
    }

    /// May the broadcasters be asked at `now`, or are they left alone?
    pub(super) async fn broadcasters_due(&self, now: DateTime<Utc>) -> Result<bool> {
        Ok(match self.broadcasters_silence().await? {
            None => true,
            Some((silences, at)) => {
                now - at >= chrono::Duration::minutes(send_waiting_reask_minutes(silences))
            }
        })
    }

    /// No broadcaster answered: they are left alone, longer each time.
    pub(super) async fn broadcasters_were_silent(&self, now: DateTime<Utc>) -> Result<()> {
        let silences = self.broadcasters_silence().await?.map_or(0, |(n, _)| n);
        sqlx::query(
            "INSERT INTO monitor_state (key, value, updated_at) VALUES (?, ?, ?) \
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
        )
        .bind(SILENCE_KEY)
        .bind(i64::from(silences.saturating_add(1)))
        .bind(now)
        .execute(&mut *self.writer_conn().await?)
        .await?;
        Ok(())
    }

    /// A broadcaster answered: the road is open again.
    pub(super) async fn broadcasters_answered(&self) -> Result<()> {
        if self.broadcasters_silence().await?.is_some() {
            sqlx::query("DELETE FROM monitor_state WHERE key = ?")
                .bind(SILENCE_KEY)
                .execute(&mut *self.writer_conn().await?)
                .await?;
        }
        Ok(())
    }

    /// Of `reqs`, the payments no broadcaster has taken, what is due at
    /// `now`: the ends to ask for, whether or not the broadcasters are left
    /// alone, then the offers, least recently tried first. One never
    /// tried by this pass is due a minute after a door last wrote it (its own
    /// post may still be out), also while the broadcasters are left alone.
    pub(super) async fn waiting_due(
        &self,
        reqs: Vec<TableProvenTxReq>,
        now: DateTime<Utc>,
    ) -> Result<Vec<WaitingAct>> {
        let open = self.broadcasters_due(now).await?;
        let pace = self.offer_pace()?;
        let mut ended = Vec::new();
        let mut due = Vec::new();
        for req in reqs {
            let offers = Offers::read(&req.history);
            let is_due = if offers.tried.is_none() {
                let doors = send_waiting_reask_minutes(u32::from(req.attempts > 0));
                req.updated_at + chrono::Duration::minutes(doors) <= now
            } else {
                let whose = {
                    let mut conn = self.pool().acquire().await?;
                    whose_on(&mut conn, &req.txid).await?
                };
                match offers.next(&pace, whose) {
                    NextAct::EndHold => {
                        if offers.end_is_due(&pace, now) {
                            ended.push(WaitingAct::EndHold(req));
                        }
                        continue;
                    }
                    NextAct::OfferAgain { wait }
                    | NextAct::Reask { wait }
                    | NextAct::ReadStatusAtNextBlockOrReask { wait } => {
                        open && offers.last.is_none_or(|last| has_waited(last, wait, now))
                    }
                }
            };
            if is_due {
                // Least recently tried first.
                due.push((offers.tried.unwrap_or(req.updated_at), req));
            }
        }
        due.sort_by_key(|(turn, _)| *turn);
        ended.extend(due.into_iter().map(|(_, req)| WaitingAct::Offer(req)));
        Ok(ended)
    }

    /// Every offer of the received payment `txid` was made. Its hold ends
    /// when, at this moment, every status source answers that it does not
    /// know it and the store has no record that it was taken: its rows are
    /// `failed` and no longer listed, and its request is `invalid` with the
    /// reason on its history (`unmined` where another user's own word keeps
    /// that user's row `unproven`). Where a source holds it, it is taken. Else (a
    /// source could not look, a node holds it as an orphan, a take is on
    /// record) nothing ends: it is asked again after its wait
    /// ([`Offers::end_is_due`]) and not offered meanwhile. Answers the
    /// payment's word then.
    ///
    /// Nothing of the wallet's own is released: a received payment spends
    /// none of its coins. Its bytes stay, so one that is mined after all is
    /// recovered as any `failed` transaction is.
    pub(super) async fn end_hold(
        &self,
        txid: &str,
        services: &dyn WalletServices,
    ) -> Result<&'static str> {
        // Not `promote_if_alive`: a source that holds it is no absence, also
        // where a competitor's proof keeps the take from being applied.
        let alive = reconcile_tx_status_via_services(services, txid).await;
        if alive.is_alive() {
            let chain = [BROADCAST_PROVIDER_CHAIN];
            let taken = self.promote_taken(txid, &chain, BROADCAST_STATUS_SEEN);
            if taken.await? {
                return Ok("unproven");
            }
        }
        let now = Utc::now();
        let mut tx = self.write_tx().await?;
        // Read again in this write: a take or an own row written meanwhile
        // keeps the payment.
        let current: Option<String> = sqlx::query_scalar(
            "SELECT history FROM proven_tx_reqs WHERE txid = ? AND status IN ('unsent', 'sending')",
        )
        .bind(txid)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(history) = current else {
            return Ok("sending");
        };
        let mut state = Offers::read(&history);
        let whose = whose_on(&mut tx, txid).await?;
        if state.next(&self.offer_pace()?, whose) != NextAct::EndHold {
            return Ok("sending");
        }
        if alive != AliveCheck::NotAlive || was_taken(&mut tx, txid).await? {
            state.end_asked = Some(now);
            sqlx::query("UPDATE proven_tx_reqs SET history = ?, updated_at = ? WHERE txid = ?")
                .bind(state.write(&history))
                .bind(now)
                .bind(txid)
                .execute(&mut *tx)
                .await?;
            commit(tx).await?;
            tracing::warn!(txid = %txid, ?alive, marker = "received_hold_not_ended", "a received payment no broadcaster took is not ended: not every status source answered that it is absent, or a take of it is on record; asked again later");
            return Ok("sending");
        }
        let offers = state.offers_nobody_took();
        let ids: Vec<i64> = sqlx::query_scalar(
            "SELECT transaction_id FROM transactions \
             WHERE txid = ? AND status = 'sending' AND is_outgoing = 0",
        )
        .bind(txid)
        .fetch_all(&mut *tx)
        .await?;
        // Another user's row that reads `unproven` on that user's own word
        // (a success that named no taker) keeps the request, as that word
        // alone would have left it: asked for its proof.
        let kept: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM transactions k JOIN transactions e \
             ON e.txid = k.txid AND e.user_id <> k.user_id \
             WHERE k.txid = ? AND k.status = 'unproven' AND e.status = 'sending')",
        )
        .bind(txid)
        .fetch_one(&mut *tx)
        .await?;
        fail_rows_on(&mut tx, &ids, now).await?;
        let mut history = append_req_history_note(
            &history,
            serde_json::json!({
                "when": now.to_rfc3339(),
                "what": HOLD_ENDED_NOTE,
                "why": WHY_NOBODY_TOOK_IT,
                "offers": offers,
            }),
        );
        if kept {
            let cause = UnminedCause::RowRead("unproven".to_string());
            history = without_offers(&history);
            if let Some(note) = cause.note(now) {
                history = append_req_history_note(&history, note);
            }
        }
        sqlx::query(
            "UPDATE proven_tx_reqs SET status = ?, history = ?, updated_at = ? WHERE txid = ?",
        )
        .bind(if kept { "unmined" } else { "invalid" })
        .bind(history)
        .bind(now)
        .bind(txid)
        .execute(&mut *tx)
        .await?;
        commit(tx).await?;
        tracing::warn!(txid = %txid, offers, marker = "received_hold_ended", "a received payment no broadcaster took: its hold is over and it is no longer listed");
        Ok("failed")
    }

    /// `txid`'s stored bytes with the unproven ancestors the store holds, as
    /// they are posted, and the transactions those bytes carry whole.
    pub(super) async fn beef_to_announce(&self, txid: &str) -> Result<(Vec<u8>, Vec<String>)> {
        // Beside other users only a copy that hashes to the txid is it; one
        // user's store posts what its request holds, else its row.
        let mut conn = self.pool().acquire().await?;
        let raw = if holds_several_users_on(&mut conn).await? {
            let copy = hashing_copy_on(&mut conn, txid, None).await?;
            copy.map(|copy| copy.raw_tx)
        } else {
            sqlx::query_scalar(
                "SELECT raw_tx FROM proven_tx_reqs WHERE txid = ?1 AND raw_tx IS NOT NULL \
                 UNION ALL SELECT raw_tx FROM transactions WHERE txid = ?1 AND raw_tx IS NOT NULL \
                 LIMIT 1",
            )
            .bind(txid)
            .fetch_optional(&mut *conn)
            .await?
        };
        let Some(raw_tx) = raw else {
            return Err(Error::NotFound {
                entity: "transaction bytes".to_string(),
                id: txid.to_string(),
            });
        };
        let input_txids = parse_input_txids(&raw_tx)?;
        let mut beef =
            rebuild_beef_for_post(&mut conn, self.writer(), txid, &input_txids, self).await?;
        drop(conn);
        beef.merge_raw_tx(raw_tx, None)?;
        crate::proof_leaf::unlink_unprovable(&mut beef);
        Ok((beef.to_binary()?, carried_whole(&beef)))
    }

    /// `carried` is about to be given to a broadcaster: committed before the
    /// bytes leave, and where it is not, they do not.
    pub(super) async fn record_posted(&self, carried: &[String]) -> Result<()> {
        let mut tx = self.write_tx().await?;
        record_posted_on(&mut tx, carried).await?;
        commit(tx).await
    }
}

/// `history` of a request that leaves the schedule of offers.
fn without_offers(history: &str) -> String {
    let mut object = history_object(history);
    object.remove(OFFERS_KEY);
    serde_json::Value::Object(object).to_string()
}

/// `history` without the note of the last refused offer.
pub(super) fn without_offer_note(history: &str) -> String {
    let mut object = history_object(history);
    if let Some(serde_json::Value::Array(notes)) = object.get_mut("notes") {
        notes.retain(|n| n.get("what").and_then(|w| w.as_str()) != Some(OFFERED_AGAIN_NOTE));
    }
    serde_json::Value::Object(object).to_string()
}
