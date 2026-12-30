//! What the internalize door answers for a held presentation (the owner's
//! ruling of 2026-11-17, DECISIONS 29.1, and the keeper's readings 1 and 10
//! of section 30).
//!
//! The door posts a held presentation once to each named instance. Each
//! instance's answer is one of three: it TOOK the transaction (an
//! acceptance), it SAID NO (a refusal: a definitive rejection, an invalid
//! word or a double-spend word, possibly naming a competitor), or it DID NOT
//! ANSWER (a transport fault, a service error, an orphan-mempool hold, a
//! word that is neither). Taken by any instance, or held by a status source
//! after a refusal: `accepted: true`. Taken by none, the transaction stays
//! held (`sending`) and the storage result carries:
//!
//! - `send_with_results`: the txid with `sending` (never `failed` at this
//!   door: no broadcaster's word writes `failed`);
//! - `not_delayed_results`: the txid with `doubleSpend` when any refusal
//!   named a competitor (the competitors in `competing_txs`), `invalidTx`
//!   only when every named instance said no and none named a competitor,
//!   otherwise `serviceError` (no instance answered, or some said no and
//!   some did not answer).
//!
//! What the post was answered is not yet the call's answer: THE ANSWER FOLLOWS
//! THE STORE ([`as_the_store_holds`]). Whatever road the call took, the payment
//! is answered as taken when, and only when, the store holds it as taken once
//! the call's last write is over.
//!
//! The wallet raises the review-actions refusal from these two fields.

// The refusal predicate stays beside the door (`internalize_action.rs`),
// where the architecture ratchet counts its two text sites.
use super::contested_change::WaitsFor;
use super::internalize_action::is_refusal;
use super::StorageSqlx;
use crate::services::PostBeefResult;
use crate::storage::broadcast::named_double_spend;
use crate::storage::traits::{ReviewActionResult, ReviewActionResultStatus, SendWithResult};
use crate::storage::ReceivedAnswer;
use crate::Result;

/// How the door writes its answer; [`crate::storage::StorageInternalizeActionResult::answer`]
/// reads it back.
impl ReceivedAnswer {
    /// No instance answered (the post faulted, or no services to post to).
    pub(crate) fn no_answer() -> Self {
        Self::Held {
            status: ReviewActionResultStatus::ServiceError,
            competitors: Vec::new(),
        }
    }

    /// The checked proof of another transaction stands against the payment:
    /// `competitor`, none where the store keeps the proof's verdict alone.
    pub(crate) fn refuted(competitor: Option<String>) -> Self {
        Self::Failed {
            status: ReviewActionResultStatus::DoubleSpend,
            competitors: competitor.into_iter().collect(),
        }
    }

    /// The storage result's two fields: `None` for a take, else the send
    /// result, `sending` or `failed`, and the review result for `txid`.
    pub(crate) fn results(
        &self,
        txid: &str,
    ) -> (Option<Vec<SendWithResult>>, Option<Vec<ReviewActionResult>>) {
        let (word, status, competitors) = match self {
            Self::Taken => return (None, None),
            Self::Held {
                status,
                competitors,
            } => ("sending", status, competitors),
            Self::Failed {
                status,
                competitors,
            } => ("failed", status, competitors),
        };
        (
            Some(vec![SendWithResult {
                txid: txid.to_string(),
                status: word.to_string(),
            }]),
            Some(vec![ReviewActionResult {
                txid: txid.to_string(),
                status: *status,
                competing_txs: (!competitors.is_empty()).then(|| competitors.clone()),
                competing_beef: None,
            }]),
        )
    }
}

/// THE CALL'S ANSWER about the received payment `txid`, the row
/// `transaction_id`, once its last write is over: `heard`, what the road was
/// answered, held to what the store then holds. Taken there, it is taken. Not
/// taken there, it is held on what was heard; where that was a take, on the
/// double spend of the transactions whose checked proof has beaten the
/// payment, by their names, and on a service fault where there is none.
///
/// One the store withholds (`contested_change`) is not taken: where another
/// transaction holds a coin it, or what it is built on, spends, it is held on
/// that double spend, by the other's txid, or by none of one that is not
/// signed. So is one no node has yet that nobody answered for, since a node's
/// word would not take it. It is taken once the other ends or its own proof is
/// checked. Under one that ended it is held on a service fault.
///
/// A read that fails is no word of the store's, and only that word is a yes:
/// the payment is held.
pub(super) async fn as_the_store_holds(
    storage: &StorageSqlx,
    (user_id, transaction_id): (i64, i64),
    txid: &str,
    heard: ReceivedAnswer,
) -> ReceivedAnswer {
    let said = async {
        let mut conn = storage.pool().acquire().await?;
        let (taken, recorded) =
            super::received_standing::is_taken_on(&mut conn, transaction_id).await?;
        let withheld = match recorded {
            true => storage.withheld_change_of(user_id).await?,
            false => Default::default(),
        };
        let withheld = withheld.makers.get(&transaction_id);
        if taken && withheld.is_none() {
            return Ok(ReceivedAnswer::Taken);
        }
        let nobody_said = heard == ReceivedAnswer::no_answer();
        let beside = match withheld {
            Some(WaitsFor::Another(txid)) => Some(txid),
            Some(WaitsFor::AnEnded) | None => None,
        };
        if !taken && heard != ReceivedAnswer::Taken && !(nobody_said && beside.is_some()) {
            return Ok(heard);
        }
        let mut competitors = super::beaten::beaten_by_on(&mut conn, txid).await?;
        if competitors.is_empty() {
            competitors.extend(beside.cloned().flatten());
        }
        if competitors.is_empty() && beside.is_none() {
            return Ok(ReceivedAnswer::no_answer());
        }
        Ok(ReceivedAnswer::Held {
            status: ReviewActionResultStatus::DoubleSpend,
            competitors,
        })
    };
    let said: Result<ReceivedAnswer> = said.await;
    said.unwrap_or_else(|e| {
        tracing::warn!(
            txid = %txid,
            error = %e,
            marker = "received_state_not_read",
            "internalize: what the store holds of the payment could not be read: it is answered as held"
        );
        ReceivedAnswer::no_answer()
    })
}

/// One instance's answer to the door's post.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InstanceWord {
    Took,
    SaidNo { named_competitor: bool },
    NoAnswer,
}

/// The word of a review status, as the request's history records the
/// door's outcome: the history's word and the answer's status are one.
pub(crate) fn status_word(status: ReviewActionResultStatus) -> &'static str {
    match status {
        ReviewActionResultStatus::Success => "success",
        ReviewActionResultStatus::DoubleSpend => "doubleSpend",
        ReviewActionResultStatus::InvalidTx => "invalidTx",
        ReviewActionResultStatus::ServiceError => "serviceError",
    }
}

/// The instances whose word in `words` accepted `txid`: a result entry that
/// names `txid` and carries an accepting word. A bundle's overall success,
/// or an entry about another transaction of the bundle, takes nothing of
/// `txid`, and an entry of any instance naming `txid` a double spend leaves
/// none ([`named_double_spend`]). The one reader of a take in an instance's answer: the door, the
/// wallet's own post (`process_action`), the send-waiting task and
/// [`instance_word`] read it.
pub(crate) fn accepting_instances<'a>(words: &'a [PostBeefResult], txid: &str) -> Vec<&'a str> {
    if named_double_spend(words, txid) {
        return Vec::new();
    }
    words
        .iter()
        .filter(|w| takes(w, txid))
        .map(|w| w.name.as_str())
        .collect()
}

/// The takes of `txid` in `words`, `(instance, word)` as `broadcast_seen`
/// keeps them: each of [`accepting_instances`] with the word its own answer
/// is (`accepted`, `seen` or `mined`).
pub(crate) fn takes_of<'a>(
    words: &'a [PostBeefResult],
    txid: &str,
) -> Vec<(&'a str, &'static str)> {
    if named_double_spend(words, txid) {
        return Vec::new();
    }
    words
        .iter()
        .filter_map(|w| Some((w.name.as_str(), w.taken_by(txid)?.memory_word())))
        .collect()
}

/// Did `result` take `txid` ([`accepting_instances`]'s rule)?
fn takes(result: &PostBeefResult, txid: &str) -> bool {
    result
        .txid_results
        .iter()
        .any(|r| r.txid == txid && r.is_success())
}

/// Did an instance answer success overall while carrying no entry for
/// `txid` (a bundle accepted with no word about this transaction), or send
/// nothing at all (every transaction of the bundle proven)? The caller then
/// reads `txid`'s own status once.
pub(crate) fn unnamed_success(words: &[PostBeefResult], txid: &str) -> bool {
    words.iter().any(|w| {
        (w.is_success() || w.sent_nothing()) && !w.txid_results.iter().any(|r| r.txid == txid)
    })
}

/// Did any broadcaster answer the post of `txid`, whatever it said: a take, a
/// refusal, a parent it does not hold, an acceptance with no word about it?
/// None did when each one faulted, timed out or could not serve: that is no
/// word about the payment.
pub(crate) fn answered(words: &[PostBeefResult], txid: &str) -> bool {
    unnamed_success(words, txid)
        || words.iter().any(|w| {
            w.txid_results
                .iter()
                .any(|r| r.txid == txid && is_refusal(r))
        })
        || !matches!(
            crate::storage::broadcast::classify_for_txid(words, txid),
            crate::storage::BroadcastOutcome::ServiceError { .. }
        )
}

/// One instance's word on `txid`.
pub(crate) fn instance_word(result: &PostBeefResult, txid: &str) -> InstanceWord {
    if takes(result, txid) {
        return InstanceWord::Took;
    }
    let refusals: Vec<_> = result
        .txid_results
        .iter()
        .filter(|tr| is_refusal(tr))
        .collect();
    if refusals.is_empty() {
        return InstanceWord::NoAnswer;
    }
    InstanceWord::SaidNo {
        named_competitor: refusals
            .iter()
            .any(|tr| tr.competing_txs.as_ref().is_some_and(|c| !c.is_empty())),
    }
}

/// The review status of a post no instance took (reading 10): `doubleSpend`
/// when any refusal named a competitor; `invalidTx` only when every named
/// instance said no; otherwise `serviceError`.
pub(crate) fn held_status(results: &[PostBeefResult], txid: &str) -> ReviewActionResultStatus {
    let words: Vec<_> = results.iter().map(|r| instance_word(r, txid)).collect();
    if words.iter().any(|w| {
        matches!(
            w,
            InstanceWord::SaidNo {
                named_competitor: true
            }
        )
    }) {
        ReviewActionResultStatus::DoubleSpend
    } else if !words.is_empty()
        && words
            .iter()
            .all(|w| matches!(w, InstanceWord::SaidNo { .. }))
    {
        ReviewActionResultStatus::InvalidTx
    } else {
        ReviewActionResultStatus::ServiceError
    }
}

/// Whether any instance said no (the door then asks the status sources).
pub(crate) fn any_refusal(results: &[PostBeefResult], txid: &str) -> bool {
    results
        .iter()
        .any(|r| matches!(instance_word(r, txid), InstanceWord::SaidNo { .. }))
}

/// The competitors the refusals named, each once, in order.
pub(crate) fn named_competitors(results: &[PostBeefResult]) -> Vec<String> {
    let mut named = Vec::new();
    for tr in results
        .iter()
        .flat_map(|r| r.txid_results.iter())
        .filter(|tr| is_refusal(tr))
    {
        for competitor in tr.competing_txs.iter().flatten() {
            if !named.contains(competitor) {
                named.push(competitor.clone());
            }
        }
    }
    named
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::StorageInternalizeActionResult;

    /// One instance's word on one txid: `status`, a double-spend word
    /// naming `competitor` when given, a service error for `serviceError`.
    fn answer(
        name: &str,
        status: &str,
        double_spend: bool,
        competitor: Option<&str>,
    ) -> PostBeefResult {
        let mut r =
            crate::services::mock::double_spend_post_beef_result(name, &"aa".repeat(32), "cc");
        r.status = if status == "success" {
            "success"
        } else {
            "error"
        }
        .to_string();
        let tr = &mut r.txid_results[0];
        tr.status = status.to_string();
        tr.double_spend = double_spend;
        tr.competing_txs = competitor.map(|c| vec![c.to_string()]);
        tr.service_error = status == "serviceError";
        r
    }

    /// WHAT A FAULT MEETS, and a verdict does not. It is no broadcaster's
    /// answer (the end of a received payment's hold comes no nearer), the
    /// receive door asks no status source after it, and the services put the
    /// provider that gave it last.
    #[tokio::test]
    #[allow(deprecated)] // the classic mode is named by its deprecated option
    async fn a_fault_is_no_answer_and_a_verdict_is_one() {
        use crate::services::providers::http_client::{LoopbackAnswer, LoopbackTable};
        use crate::services::services::PostBeefMode;
        use crate::services::{Chain, Services, ServicesOptions, WalletServices};
        let (beef, txid, _) = crate::services::already_known_tests::one();
        let word =
            |code: u16| format!(r#"{{"txid":"{txid}","txStatus":"REJECTED","status":{code}}}"#);
        let error = |code: u16| format!(r#"{{"status":{code},"detail":"why"}}"#);
        let late = r#"{"status":461,"title":"timed out"}"#.to_string();
        for (arcade, http, body, verdict) in [
            (true, 400, late.clone(), false),
            (true, 400, "Bad Request".to_string(), false),
            (true, 422, error(422), false),
            (true, 465, error(465), false),
            (false, 461, late, false),
            (true, 400, error(465), true),
            (true, 200, word(0), true),
            (false, 422, error(422), true),
            (false, 471, error(471), true),
            (false, 472, error(472), true),
            (false, 473, error(473), true),
            (false, 200, word(476), true),
        ] {
            let table = LoopbackTable::new();
            let path = if arcade { "/tx" } else { "/v1/tx" };
            table.on(
                "POST",
                "first.test",
                path,
                LoopbackAnswer::status(http, body.as_str()),
            );
            let taken = LoopbackAnswer::json(201, &serde_json::json!([{"txid": txid}]));
            table.on("POST", "api.bitails.io", "/tx/broadcast/multi", taken);
            let options = ServicesOptions::mainnet().without_bananablocks();
            let options = if arcade {
                options.with_arcade("http://first.test", None)
            } else {
                options.with_classic_arc("http://first.test", None)
            };
            let services = table.building(|| Services::with_options(Chain::Main, options));
            let mut services = services.unwrap();
            services.post_beef_mode = PostBeefMode::UntilSuccess;
            let first = services.post_instances().unwrap()[0].name.clone();
            let named = std::slice::from_ref(&txid);
            let results = services.post_beef(&beef, named).await.unwrap();
            let about = format!("{http} {body}: {results:?}");
            assert_eq!(results[0].name, first, "{about}");
            assert_eq!(answered(&results[..1], &txid), verdict, "{about}");
            assert_eq!(any_refusal(&results[..1], &txid), verdict, "{about}");
            let order = services.post_instances().unwrap();
            let place = order.iter().position(|i| i.name == first).unwrap();
            assert_eq!(place, if verdict { 0 } else { order.len() - 1 }, "{about}");
        }
    }

    /// ARC's double spend of ANOTHER transaction says nothing of the one that
    /// was posted: no reader of the results takes it for an answer about it,
    /// a refusal of it or a rival of it.
    #[tokio::test]
    async fn a_double_spend_of_another_transaction_is_no_word_of_this_one() {
        use crate::services::providers::http_client::{LoopbackAnswer, LoopbackTable};
        use crate::storage::broadcast::classify_broadcast_results;
        use crate::storage::BroadcastOutcome::ServiceError;
        let (beef, txid, _) = crate::services::already_known_tests::one();
        let (other, rival) = ("bb".repeat(32), "cc".repeat(32));
        let table = LoopbackTable::new();
        let word = serde_json::json!({"txid": other, "txStatus": "DOUBLE_SPEND_ATTEMPTED",
            "competingTxs": [rival]});
        table.on(
            "POST",
            "arc.test",
            "/v1/tx",
            LoopbackAnswer::json(200, &word),
        );
        let gone = LoopbackAnswer::json(404, &serde_json::json!({}));
        table.on("GET", "arc.test", &format!("/v1/tx/{txid}"), gone);
        let arc = table.building(|| crate::services::Arc::new("http://arc.test", None, None));
        let named = std::slice::from_ref(&txid);
        let words = [arc.unwrap().post_beef(&beef, named).await.unwrap()];
        let read = [
            ("answered", answered(&words, &txid)),
            ("any_refusal", any_refusal(&words, &txid)),
            (
                "held_status",
                held_status(&words, &txid) != ReviewActionResultStatus::ServiceError,
            ),
            ("named_competitors", !named_competitors(&words).is_empty()),
            (
                "classify_for_txid",
                !matches!(
                    crate::storage::broadcast::classify_for_txid(&words, &txid),
                    ServiceError { .. }
                ),
            ),
            (
                "classify_broadcast_results",
                !matches!(classify_broadcast_results(&words), ServiceError { .. }),
            ),
        ];
        let took_it = read.iter().filter(|(_, read)| *read).map(|(who, _)| *who);
        assert_eq!(took_it.collect::<Vec<_>>(), [""; 0], "{words:?}");
    }

    #[test]
    fn the_three_arms_of_the_held_status() {
        use ReviewActionResultStatus::*;
        let no = answer("a", "rejected", false, None);
        let rival = answer("b", "error", true, Some("cc"));
        let silent = answer("c", "serviceError", false, None);
        assert_eq!(
            held_status(&[no.clone(), rival.clone()], &"aa".repeat(32)),
            DoubleSpend
        );
        assert_eq!(
            held_status(&[silent.clone(), rival], &"aa".repeat(32)),
            DoubleSpend
        );
        assert_eq!(
            held_status(&[no.clone(), no.clone()], &"aa".repeat(32)),
            InvalidTx
        );
        assert_eq!(
            held_status(&[no, silent.clone()], &"aa".repeat(32)),
            ServiceError
        );
        assert_eq!(held_status(&[silent], &"aa".repeat(32)), ServiceError);
        assert_eq!(held_status(&[], &"aa".repeat(32)), ServiceError);
        // A double-spend word that names nobody is a no, not a competitor.
        let unnamed = answer("d", "error", true, None);
        assert_eq!(
            held_status(&[unnamed.clone(), unnamed], &"aa".repeat(32)),
            InvalidTx
        );
    }

    #[test]
    fn the_history_word_is_the_answer_status() {
        let txid = "aa".repeat(32);
        let unnamed = answer("d", "error", true, None);
        let no = answer("a", "rejected", false, None);
        let silent = answer("c", "serviceError", false, None);
        // An unnamed double-spend word and a mix of refusals and silence:
        // the two arms where the history's word once differed.
        assert_eq!(status_word(held_status(&[unnamed], &txid)), "invalidTx");
        assert_eq!(
            status_word(held_status(&[no, silent], &txid)),
            "serviceError"
        );
    }

    #[test]
    fn a_held_answer_is_sending_never_failed() {
        let (send, review) = ReceivedAnswer::no_answer().results("ab");
        assert_eq!(send.unwrap()[0].status, "sending");
        assert_eq!(
            review.unwrap()[0].status,
            ReviewActionResultStatus::ServiceError
        );
        assert_eq!(ReceivedAnswer::Taken.results("ab").0.map(|v| v.len()), None);
    }

    /// Every answer the door can write, for every txid: read back by the call
    /// a host reads, here and after the storage wire's JSON.
    #[test]
    fn what_the_door_writes_is_read_back_whole() {
        use ReviewActionResultStatus::*;
        let named = |n: usize| -> Vec<String> { (0..n).map(|i| format!("{i:064x}")).collect() };
        let mut answers = vec![ReceivedAnswer::Taken, ReceivedAnswer::no_answer()];
        for status in [Success, DoubleSpend, ServiceError, InvalidTx] {
            for n in 0..4 {
                let competitors = named(n);
                answers.push(ReceivedAnswer::Held {
                    status,
                    competitors: competitors.clone(),
                });
                answers.push(ReceivedAnswer::Failed {
                    status,
                    competitors,
                });
            }
        }
        for competitor in [None, Some("cc".repeat(32)), Some(String::new())] {
            answers.push(ReceivedAnswer::refuted(competitor));
        }
        let txids = (0_u8..=255).map(|b| hex::encode([b; 32]));
        let mut read = 0;
        for txid in txids.chain([String::new(), "not a txid".to_string()]) {
            for answer in &answers {
                let (send_with_results, not_delayed_results) = answer.results(&txid);
                let result = StorageInternalizeActionResult {
                    base: bsv_rs::wallet::InternalizeActionResult { accepted: true },
                    is_merge: false,
                    txid: txid.clone(),
                    satoshis: 0,
                    send_with_results,
                    not_delayed_results,
                };
                assert_eq!(result.answer(), *answer, "{txid}");
                let wire = serde_json::to_string(&result).unwrap();
                let decoded: StorageInternalizeActionResult = serde_json::from_str(&wire).unwrap();
                assert_eq!(decoded.answer(), *answer, "{wire}");
                read += 1;
            }
        }
        println!("{read} answers read back");
        assert_eq!(read, 258 * 37);
    }
}
