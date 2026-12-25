//! What the store knows of a payment's posts (#945): that its bytes were
//! written as leaving, and what each broadcaster that received them answered.
//! `abortAction` reads it and asks nobody.
//!
//! WRITTEN AS LEAVING, ahead of every post and in the write that commits
//! before it (`recovery_records::record_posted_on`, which every path that
//! posts calls): `action_records.posted`, and on the request of each
//! transaction the bundle carries whole and that is not proven, the
//! reference's own note `submissionStarted` (written once, as the reference
//! writes it, `StorageReqWrite.markSubmission`) and one more post counted
//! under the history's `posts` key. The request's history travels with a
//! sync, so a store that later holds the payment reads the same.
//!
//! THE ANSWERS, in the write that records a post's words ([`answered_on`]):
//! the post is no longer counted as unanswered, and each broadcaster the
//! answer names is kept with its newest answer. A post whose call returned an
//! error (no broadcaster's word at all) stays counted: nobody said anything
//! of the bytes. So does a transaction that rode in another's bundle, which
//! no answer names.
//!
//! KEEPS NOTHING ([`keeps_nothing`]) is one broadcaster's answer where every
//! entry naming the transaction is a definitive refusal
//! (`broadcast::is_definitive_rejection`: a rejection code, `rejected` or
//! `invalid`, no service fault, no orphan hold) and none is flagged a double
//! spend. Everything else is not: a take, "already known", an orphan hold, a
//! double-spend word (the broadcaster holds both spends), the bare `error`, a
//! timeout, a rate limit, any fault of the call, and an answer that does not
//! name the transaction. A result that handed nothing over
//! (`PostBeefResult::sent_nothing`) names no broadcaster.
//!
//! THE RULE ([`PostRecord::left`]): a payment written as leaving may have
//! left unless no post of it is unanswered and every broadcaster on record
//! keeps nothing. One with no such record is answered by its status, as
//! before this record was kept. No clock ends it.

use sqlx::sqlite::SqliteConnection;

use super::storage_sqlx::history_object;
use crate::error::Result;
use crate::services::PostBeefResult;
use crate::storage::broadcast::is_definitive_rejection;
use crate::storage::{PostAnswer, PostRecord};

/// The reference's note that a request was handed to a broadcaster.
pub(crate) const SUBMISSION_STARTED: &str = "submissionStarted";

/// The key of a request's history this module keeps.
const POSTS: &str = "posts";

/// The longest answer kept, in bytes.
const ANSWER_KEPT: usize = 120;

/// Is `note` the reference's `submissionStarted`?
pub(crate) fn is_submission_started(note: &serde_json::Value) -> bool {
    note["what"] == SUBMISSION_STARTED
}

/// Does `word`, one broadcaster's answer to a post, say that it holds nothing
/// of `txid` (the module's head)?
pub(crate) fn keeps_nothing(word: &PostBeefResult, txid: &str) -> bool {
    let mut entries = word.txid_results.iter().filter(|r| r.txid == txid);
    let refuses =
        |r: &crate::services::PostTxResultForTxid| is_definitive_rejection(r) && !r.double_spend;
    entries.clone().next().is_some() && entries.all(refuses)
}

/// `word`'s answer about `txid` as it is kept: the status of its entry for
/// the transaction, else the broadcaster's own error or status.
fn answer_of(word: &PostBeefResult, txid: &str) -> String {
    let entries: Vec<_> = word
        .txid_results
        .iter()
        .filter(|r| r.txid == txid)
        .collect();
    // The entry that says the most against "keeps nothing".
    let held = entries
        .iter()
        .find(|r| !is_definitive_rejection(r) || r.double_spend);
    let answer = match held.or(entries.first()) {
        Some(entry) if entry.double_spend => "doubleSpend".to_string(),
        Some(entry) if entry.orphan_mempool => "orphanMempool".to_string(),
        Some(entry) if entry.service_error => "serviceError".to_string(),
        Some(entry) => entry.status.clone(),
        None => word.error.clone().unwrap_or_else(|| word.status.clone()),
    };
    let mut end = answer.len().min(ANSWER_KEPT);
    while !answer.is_char_boundary(end) {
        end -= 1;
    }
    answer[..end].to_string()
}

/// What a request's history holds under [`POSTS`].
#[derive(Debug, Default, PartialEq)]
struct Posts {
    /// Posts written as leaving whose answer is not on record.
    unanswered: u64,
    /// Each broadcaster's newest answer, by its name.
    answers: std::collections::BTreeMap<String, (String, bool)>,
}

impl Posts {
    fn read(history: &serde_json::Map<String, serde_json::Value>) -> Option<Self> {
        let kept = history.get(POSTS)?;
        let answers = kept["answers"].as_object().into_iter().flatten();
        Some(Self {
            // A count that does not read is a post not answered.
            unanswered: kept["unanswered"].as_u64().unwrap_or(1),
            answers: answers
                .map(|(name, answer)| {
                    let word = answer["answer"].as_str().unwrap_or_default().to_string();
                    // Only a plain `true` is "keeps nothing".
                    (name.clone(), (word, answer["keepsNothing"] == true))
                })
                .collect(),
        })
    }

    fn write(&self, history: &mut serde_json::Map<String, serde_json::Value>) {
        let answers: serde_json::Map<String, serde_json::Value> = self
            .answers
            .iter()
            .map(|(name, (answer, keeps_nothing))| {
                let kept = serde_json::json!({"answer": answer, "keepsNothing": keeps_nothing});
                (name.clone(), kept)
            })
            .collect();
        history.insert(
            POSTS.to_string(),
            serde_json::json!({"unanswered": self.unanswered, "answers": answers}),
        );
    }
}

/// The history of each request of `txid` that is not `completed`, by its id.
async fn histories_on(conn: &mut SqliteConnection, txid: &str) -> Result<Vec<(i64, String)>> {
    Ok(sqlx::query_as(
        "SELECT proven_tx_req_id, history FROM proven_tx_reqs \
         WHERE txid IN (?1, upper(?1)) AND status != 'completed'",
    )
    .bind(txid)
    .fetch_all(&mut *conn)
    .await?)
}

async fn write_history_on(
    conn: &mut SqliteConnection,
    id: i64,
    history: serde_json::Map<String, serde_json::Value>,
) -> Result<()> {
    sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE proven_tx_req_id = ?")
        .bind(serde_json::Value::Object(history).to_string())
        .bind(id)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// The bytes of `txids` (lower case) are about to be given to a broadcaster:
/// the note and one more post on each one's request, in the caller's write,
/// which commits before the post.
pub(super) async fn started_on(conn: &mut SqliteConnection, txids: &[String]) -> Result<()> {
    for txid in txids {
        for (id, history) in histories_on(conn, txid).await? {
            let mut history = history_object(&history);
            let mut posts = Posts::read(&history).unwrap_or_default();
            posts.unanswered = posts.unanswered.saturating_add(1);
            posts.write(&mut history);
            let mut notes = match history.remove("notes") {
                Some(serde_json::Value::Array(notes)) => notes,
                _ => Vec::new(),
            };
            if !notes.iter().any(is_submission_started) {
                notes.push(serde_json::json!({
                    "when": chrono::Utc::now().to_rfc3339(),
                    "what": SUBMISSION_STARTED,
                }));
                super::storage_sqlx::keep_newest_notes(&mut notes, txid);
            }
            history.insert("notes".to_string(), serde_json::Value::Array(notes));
            write_history_on(conn, id, history).await?;
        }
    }
    Ok(())
}

/// The answer `words` to one post that named `txid`, in the caller's write.
/// With no word at all (the call's own error) nothing is settled.
pub(super) async fn answered_on(
    conn: &mut SqliteConnection,
    txid: &str,
    words: &[PostBeefResult],
) -> Result<()> {
    if words.is_empty() {
        return Ok(());
    }
    for (id, history) in histories_on(conn, &txid.to_ascii_lowercase()).await? {
        let mut history = history_object(&history);
        // A post this record did not see leave is not settled by it.
        let Some(mut posts) = Posts::read(&history) else {
            continue;
        };
        posts.unanswered = posts.unanswered.saturating_sub(1);
        for word in words.iter().filter(|word| !word.sent_nothing()) {
            let answer = (answer_of(word, txid), keeps_nothing(word, txid));
            posts.answers.insert(word.name.clone(), answer);
        }
        posts.write(&mut history);
        write_history_on(conn, id, history).await?;
    }
    Ok(())
}

/// The post record of `txid`, as the store holds it now.
pub(super) async fn read_on(conn: &mut SqliteConnection, txid: &str) -> Result<PostRecord> {
    let mut record = PostRecord {
        txid: txid.to_string(),
        written_as_leaving: false,
        unanswered: false,
        answers: Vec::new(),
    };
    if txid.is_empty() {
        return Ok(record);
    }
    let lower = txid.to_ascii_lowercase();
    record.written_as_leaving = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM action_records WHERE txid = ? AND posted = 1)",
    )
    .bind(&lower)
    .fetch_one(&mut *conn)
    .await?;
    let histories: Vec<String> =
        sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid IN (?1, upper(?1))")
            .bind(&lower)
            .fetch_all(&mut *conn)
            .await?;
    let mut counted = false;
    for history in &histories {
        let history = history_object(history);
        let noted = matches!(history.get("notes"), Some(serde_json::Value::Array(notes))
            if notes.iter().any(is_submission_started));
        let posts = Posts::read(&history);
        record.written_as_leaving |= noted || posts.is_some();
        if let Some(posts) = posts {
            counted = true;
            record.unanswered |= posts.unanswered > 0;
            let answers = posts.answers.into_iter();
            record
                .answers
                .extend(
                    answers.map(|(broadcaster, (answer, keeps_nothing))| PostAnswer {
                        broadcaster,
                        answer,
                        keeps_nothing,
                    }),
                );
        }
    }
    // Written as leaving with no count beside it: no answer is on record.
    record.unanswered |= record.written_as_leaving && !counted;
    Ok(record)
}

impl super::StorageSqlx {
    /// [`answered_on`] for each of `txids`, in a write of its own, for a path
    /// whose answer has no write of its own to join. A failure is logged and
    /// leaves the post unanswered: the payment then reads as one that may
    /// have left.
    pub(super) async fn record_post_answers(&self, txids: &[String], words: &[PostBeefResult]) {
        if words.is_empty() {
            return;
        }
        let settled = async {
            let mut tx = self.write_tx().await?;
            for txid in txids {
                answered_on(&mut tx, txid, words).await?;
            }
            super::storage_sqlx::commit(tx).await
        };
        if let Err(error) = settled.await {
            for txid in txids {
                crate::storage::broadcast::post_broadcast_status_write_failed(txid, &error);
            }
        }
    }

    /// The post record of the wallet's transaction `of`, its txid or its
    /// reference. Read only.
    pub(super) async fn post_record_of(&self, user_id: i64, of: &str) -> Result<PostRecord> {
        let mut conn = self.pool().acquire().await?;
        let found = super::abort_action::find_transaction(&mut conn, user_id, of).await?;
        let found = found.ok_or_else(|| crate::Error::NotFound {
            entity: "transaction".to_string(),
            id: format!("reference or txid '{of}'"),
        })?;
        read_on(&mut conn, found.txid.as_deref().unwrap_or_default()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::PostTxResultForTxid;

    fn entry(txid: &str, status: &str) -> PostTxResultForTxid {
        PostTxResultForTxid {
            txid: txid.to_string(),
            status: status.to_string(),
            double_spend: false,
            competing_txs: None,
            data: None,
            orphan_mempool: false,
            service_error: false,
            block_hash: None,
            block_height: None,
            notes: vec![],
        }
    }

    fn word(entries: Vec<PostTxResultForTxid>) -> PostBeefResult {
        PostBeefResult {
            name: "arcade".to_string(),
            status: "error".to_string(),
            txid_results: entries,
            error: None,
            notes: vec![],
        }
    }

    /// Each recorded answer, and whether it means "keeps nothing".
    #[test]
    fn the_answers_that_keep_nothing() {
        let ours = "aa".repeat(32);
        let other = "bb".repeat(32);
        let flagged = |status: &str, mark: fn(&mut PostTxResultForTxid)| {
            let mut entry = entry(&ours, status);
            mark(&mut entry);
            entry
        };
        for (answer, kept, keeps) in [
            (vec![entry(&ours, "465")], "465", true),
            (vec![entry(&ours, "rejected")], "rejected", true),
            (vec![entry(&ours, "invalid")], "invalid", true),
            (vec![entry(&ours, "success")], "success", false),
            (vec![entry(&ours, "error")], "error", false),
            (vec![entry(&ours, "429")], "429", false),
            (vec![entry(&ours, "409")], "409", false),
            (vec![entry(&ours, "503")], "503", false),
            (vec![entry(&other, "465")], "error", false),
            (vec![], "error", false),
            (
                vec![flagged("rejected", |e| e.double_spend = true)],
                "doubleSpend",
                false,
            ),
            (
                vec![flagged("465", |e| e.orphan_mempool = true)],
                "orphanMempool",
                false,
            ),
            (
                vec![flagged("465", |e| e.service_error = true)],
                "serviceError",
                false,
            ),
            // One entry of two that names it is not a refusal.
            (
                vec![entry(&ours, "465"), entry(&ours, "success")],
                "success",
                false,
            ),
        ] {
            let word = word(answer);
            assert_eq!(
                (
                    answer_of(&word, &ours).as_str(),
                    keeps_nothing(&word, &ours)
                ),
                (kept, keeps),
                "{word:?}"
            );
        }
    }

    /// A count that does not read, or an answer whose mark is not `true`,
    /// reads as a post that may have left.
    #[test]
    fn a_record_that_does_not_read_is_not_a_no() {
        let history = history_object(
            r#"{"posts": {"unanswered": "0", "answers": {"arcade": {"answer": "465", "keepsNothing": "yes"}}}}"#,
        );
        let posts = Posts::read(&history).unwrap();
        assert_eq!(posts.unanswered, 1);
        assert_eq!(posts.answers["arcade"], ("465".to_string(), false));
        assert_eq!(Posts::read(&history_object("{}")), None);
    }
}
