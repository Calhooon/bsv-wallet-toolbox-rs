//! Offering a payment to the broadcasters again: the state the schedule
//! (`services::cadence::next_offer`) is asked with, and the offer of a
//! payment a broadcaster once took that no status source knows any more.
//!
//! What is kept, with no column of its own:
//!
//! - on the payment's request, in its history under [`OFFERS_KEY`]: how many
//!   answered posts it had, when the last one was, and when it was last
//!   tried ([`Offers`]). The request's own `attempts` and `updated_at` move
//!   at every block and cannot say it.
//! - for the broadcasters together, in `monitor_state`: how many tries in a
//!   row none of them answered, and when the last was. Silence is theirs,
//!   not a payment's: while they are left alone nothing is offered but a
//!   payment never yet tried, and one payment is tried after each pause.
//!
//! An offer changes no status but upward. Taken, the one write that applies
//! a take is made again and names the taker. Refused, the payment keeps its
//! word and the record that a broadcaster took it; the refusal is a note.

use chrono::{DateTime, Utc};

use super::send_waiting::{append_req_history_note, history_object, post_beef_words};
use super::{
    parse_input_txids, rebuild_beef_for_broadcast, Error, Result, StorageSqlx, TableProvenTxReq,
    WalletServices,
};
use crate::services::broadcast_memory::BROADCAST_STATUS_ACCEPTED;
use crate::services::cadence::{next_offer, send_waiting_reask_minutes, NextOffer, Standing};
use crate::services::GetStatusForTxidsResult;
use crate::storage::sqlx::internalize_answer::{accepting_instances, answered, named_competitors};
use crate::storage::sqlx::process_action::AliveCheck;

/// The key of a request's history that holds its [`Offers`].
const OFFERS_KEY: &str = "offers";

/// The `what` of the note a refused offer leaves, one a request: the newest
/// replaces the one before.
pub(crate) const OFFERED_AGAIN_NOTE: &str = "offeredAgain";

/// The row of `monitor_state` that says how long the broadcasters have been
/// silent: `value` the tries in a row, `updated_at` the time of the last.
const SILENCE_KEY: &str = "broadcasters_silent";

/// What the schedule knows of one payment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct Offers {
    /// Kept for a payment a broadcaster took (else for one none has): the
    /// two are counted apart, and a take starts afresh.
    taken: bool,
    /// Posts some broadcaster answered (`next_offer`'s `posts`).
    posts: u32,
    /// When the last of them was; with none, when a node last held it.
    #[serde(rename = "lastAt")]
    last: DateTime<Utc>,
    /// The last post, answered or not: whose turn it is.
    #[serde(rename = "triedAt")]
    tried: Option<DateTime<Utc>>,
}

impl Offers {
    fn read(history: &str, taken: bool) -> Option<Self> {
        let history: serde_json::Value = serde_json::from_str(history).ok()?;
        serde_json::from_value::<Self>(history.get(OFFERS_KEY)?.clone())
            .ok()
            .filter(|o| o.taken == taken)
    }

    /// A payment no broadcaster has taken, its request first written or last
    /// posted by a door at `at`.
    fn waiting(req: &TableProvenTxReq) -> Self {
        Self::read(&req.history, false).unwrap_or(Self {
            taken: false,
            posts: 0,
            last: req.updated_at,
            tried: None,
        })
    }

    /// The state after a post at `now` that some broadcaster `answered`.
    fn after(self, answered: bool, now: DateTime<Utc>) -> Self {
        Self {
            posts: self.posts.saturating_add(u32::from(answered)),
            last: if answered { now } else { self.last },
            tried: Some(now),
            ..self
        }
    }

    fn next(&self, standing: Standing, now: DateTime<Utc>) -> NextOffer {
        next_offer(standing, self.posts, (now - self.last).num_minutes())
    }

    /// Least recently tried first.
    fn turn(&self) -> DateTime<Utc> {
        self.tried.unwrap_or(self.last)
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
    /// Minutes to the payment's own next offer; `None` when there is none.
    pub(super) next_minutes: Option<i64>,
}

/// `history` after a post at `now` that some broadcaster `answered` and none
/// took. `standing` is whose payment it is.
pub(super) fn waiting_after_post(
    history: &str,
    standing: Standing,
    answered: bool,
    now: DateTime<Utc>,
) -> WaitingAfterPost {
    let before = Offers::read(history, false).unwrap_or(Offers {
        taken: false,
        posts: 0,
        last: now,
        tried: None,
    });
    let after = before.after(answered, now);
    WaitingAfterPost {
        history: after.write(history),
        next_minutes: match after.next(standing, now) {
            NextOffer::Now => Some(0),
            NextOffer::InMinutes(minutes) => Some(minutes),
            NextOffer::NotAgain => None,
        },
    }
}

/// Whose payment `txid` is while no broadcaster has taken it: received when
/// every live row of it is one a payer gave the wallet.
pub(super) async fn waiting_standing_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
) -> Result<Standing> {
    let received: Option<bool> = sqlx::query_scalar(
        "SELECT MAX(is_outgoing) = 0 FROM transactions WHERE txid = ? AND status <> 'failed'",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?;
    Ok(if received == Some(true) {
        Standing::ReceivedUntaken
    } else {
        Standing::OwnUntaken
    })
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
    async fn broadcasters_due(&self, now: DateTime<Utc>) -> Result<bool> {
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

    /// Of `reqs`, the payments no broadcaster has taken, those due at `now`,
    /// least recently tried first. One never tried by this pass is due a
    /// minute after a door last wrote it (its own post may still be out),
    /// also while the broadcasters are left alone.
    pub(super) async fn waiting_due(
        &self,
        reqs: Vec<TableProvenTxReq>,
        now: DateTime<Utc>,
    ) -> Result<Vec<TableProvenTxReq>> {
        let open = self.broadcasters_due(now).await?;
        let mut due = Vec::new();
        for req in reqs {
            let offers = Offers::waiting(&req);
            let is_due = if offers.tried.is_none() {
                let doors = send_waiting_reask_minutes(u32::from(req.attempts > 0));
                req.updated_at + chrono::Duration::minutes(doors) <= now
            } else {
                let standing = {
                    let mut conn = self.pool().acquire().await?;
                    waiting_standing_on(&mut conn, &req.txid).await?
                };
                open && offers.next(standing, now) == NextOffer::Now
            };
            if is_due {
                due.push((offers.turn(), req));
            }
        }
        due.sort_by_key(|(turn, _)| *turn);
        Ok(due.into_iter().map(|(_, req)| req).collect())
    }
}

/// The offer of a payment a broadcaster took and no node holds.
impl StorageSqlx {
    /// The check made at each block, read for the payments a broadcaster
    /// took: one a status source holds starts its schedule afresh, one that
    /// is absent ([`AliveCheck::of`]) and due is offered again. `reqs` and
    /// `answer` are the pass's own: nothing more is asked of a status source.
    pub(super) async fn offer_forgotten(
        &self,
        reqs: &[TableProvenTxReq],
        answer: &Result<GetStatusForTxidsResult>,
        services: &dyn WalletServices,
    ) -> Result<()> {
        let now = Utc::now();
        let mut due = Vec::new();
        for req in reqs {
            match AliveCheck::of(answer, &req.txid) {
                AliveCheck::CouldNotLook => {}
                AliveCheck::Alive => self.forget_offers(req).await?,
                AliveCheck::NotAlive => {
                    if !self.is_taken_and_unproven(&req.txid).await? {
                        continue;
                    }
                    let offers = match Offers::read(&req.history, true) {
                        Some(offers) => offers,
                        // The pass before this one wrote the request while a
                        // node still held it, or the take did.
                        None => {
                            let first = Offers {
                                taken: true,
                                posts: 0,
                                last: req.updated_at,
                                tried: None,
                            };
                            self.write_offers(&req.txid, first, None).await?;
                            first
                        }
                    };
                    if offers.next(Standing::Taken, now) == NextOffer::Now {
                        due.push((req.txid.as_str(), offers));
                    }
                }
            }
        }
        if due.is_empty() || !self.broadcasters_due(now).await? {
            return Ok(());
        }
        due.sort_by_key(|(_, offers)| offers.turn());

        let mut heard = false;
        for (txid, offers) in due {
            let beef = match self.beef_to_announce(txid).await {
                Ok(beef) => beef,
                Err(e) => {
                    // Nothing to post. Paced as an offer that was made, so
                    // its ancestors are not looked for at every block.
                    tracing::warn!(txid = %txid, error = %e, "a forgotten payment could not be put together to be offered again");
                    self.write_offers(txid, offers.after(true, now), None)
                        .await?;
                    continue;
                }
            };
            let words = services.post_beef(&beef, &[txid.to_string()]).await;
            let words = words.unwrap_or_else(|e| {
                tracing::warn!(txid = %txid, error = %e, "the offer of a forgotten payment reached no broadcaster");
                Vec::new()
            });
            let was_answered = answered(&words, txid);
            if was_answered && !heard {
                self.broadcasters_answered().await?;
                heard = true;
            }
            // With another payment answered in this same pass, silence is
            // about this one: it takes its place in the schedule.
            let after = offers.after(was_answered || heard, now);
            let takers = accepting_instances(&words, txid);
            if !takers.is_empty() {
                self.write_offers(txid, after, None).await?;
                self.promote_taken(txid, &takers, BROADCAST_STATUS_ACCEPTED)
                    .await?;
                tracing::info!(txid = %txid, takers = ?takers, offers = after.posts, marker = "forgotten_payment_taken_again", "a payment no node held was offered again and taken");
            } else if was_answered {
                let note = serde_json::json!({
                    "when": now.to_rfc3339(),
                    "what": OFFERED_AGAIN_NOTE,
                    "words": post_beef_words(&words),
                });
                self.write_offers(txid, after, Some(note)).await?;
                self.queue_competitors(txid, &named_competitors(&words))
                    .await?;
                tracing::warn!(txid = %txid, offers = after.posts, marker = "forgotten_payment_refused", "a payment no node holds was offered again and refused: it keeps its word, and the next offer stands");
            } else {
                self.write_offers(txid, after, None).await?;
                if !heard {
                    self.broadcasters_were_silent(now).await?;
                    break;
                }
            }
        }
        Ok(())
    }

    /// Does the store hold `txid` as a payment a broadcaster took, waiting
    /// for its proof? One no broadcaster has taken is the send-waiting
    /// pass's.
    async fn is_taken_and_unproven(&self, txid: &str) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM proven_tx_reqs r JOIN transactions t ON t.txid = r.txid \
             WHERE r.txid = ? AND r.status NOT IN ('unsent', 'sending') AND t.status = 'unproven')",
        )
        .bind(txid)
        .fetch_one(self.pool())
        .await?)
    }

    /// Write `offers` on `txid`'s request, with `note` in place of the
    /// offers' older one.
    async fn write_offers(
        &self,
        txid: &str,
        offers: Offers,
        note: Option<serde_json::Value>,
    ) -> Result<()> {
        self.rewrite_req_history(txid, |history| {
            let history = offers.write(history);
            match note {
                None => history,
                Some(note) => append_req_history_note(&without_offer_note(&history), note),
            }
        })
        .await?;
        Ok(())
    }

    /// A node holds it: the schedule starts afresh, for a payment nobody
    /// had taken too.
    async fn forget_offers(&self, req: &TableProvenTxReq) -> Result<()> {
        if !history_object(&req.history).contains_key(OFFERS_KEY) {
            return Ok(());
        }
        self.rewrite_req_history(&req.txid, |history| {
            let mut object = history_object(history);
            object.remove(OFFERS_KEY);
            serde_json::Value::Object(object).to_string()
        })
        .await?;
        Ok(())
    }

    /// `txid`'s stored bytes with the unproven ancestors the store holds, as
    /// they are posted.
    pub(super) async fn beef_to_announce(&self, txid: &str) -> Result<Vec<u8>> {
        let raw: Option<(Vec<u8>,)> = sqlx::query_as(
            "SELECT raw_tx FROM proven_tx_reqs WHERE txid = ? AND raw_tx IS NOT NULL \
             UNION ALL SELECT raw_tx FROM transactions WHERE txid = ? AND raw_tx IS NOT NULL LIMIT 1",
        )
        .bind(txid)
        .bind(txid)
        .fetch_optional(self.pool())
        .await?;
        let Some((raw_tx,)) = raw else {
            return Err(Error::NotFound {
                entity: "transaction bytes".to_string(),
                id: txid.to_string(),
            });
        };
        let input_txids = parse_input_txids(&raw_tx)?;
        let mut beef = {
            let mut conn = self.pool().acquire().await?;
            rebuild_beef_for_broadcast(&mut conn, self.writer(), &input_txids, Some(self)).await?
        };
        beef.merge_raw_tx(raw_tx, None)?;
        crate::proof_leaf::unlink_unprovable(&mut beef);
        Ok(beef.to_binary()?)
    }
}

/// `history` without the note of the last refused offer.
fn without_offer_note(history: &str) -> String {
    let mut object = history_object(history);
    if let Some(serde_json::Value::Array(notes)) = object.get_mut("notes") {
        notes.retain(|n| n.get("what").and_then(|w| w.as_str()) != Some(OFFERED_AGAIN_NOTE));
    }
    serde_json::Value::Object(object).to_string()
}
