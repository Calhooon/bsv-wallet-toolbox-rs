//! What the internalize door reads and writes of each instance's answer to
//! its post of a held presentation (the fix round of the held payment's
//! answer, DECISIONS 29.1 and reading 10 of section 30): a take is read per
//! txid; the door's notes on a request name the door and the presenting
//! user, one per instance; each instance's words are cleaned and bounded
//! where they are written and where they are read; the message carries
//! this call's words alone; a store with no services says so.
//!
//! Real SQLite storage, a mock broadcaster and tracker; nothing is sent.

#![cfg(feature = "sqlite")]

#[path = "common/internalize_payment.rs"]
mod common;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::LockingScript;
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::{
    PostBeefResult, PostTxResultForTxid, StorageSqlx, Wallet, WalletStorageWriter,
};

type TestWallet = Wallet<StorageSqlx, MockWalletServices>;

const PREFIX: &str = "ZG9vci13b3Jkcw==";
const SUFFIX: &str = "d29yZHM=";
const ORIGIN: &str = "test.local";

/// One instance's answer: `status` for `txid` with `data`.
fn answer(name: &str, overall: &str, txid: &str, status: &str, data: &str) -> PostBeefResult {
    PostBeefResult {
        answers: Default::default(),
        name: name.to_string(),
        status: overall.to_string(),
        txid_results: vec![PostTxResultForTxid {
            txid: txid.to_string(),
            status: status.to_string(),
            double_spend: false,
            orphan_mempool: false,
            competing_txs: None,
            data: Some(data.to_string()),
            service_error: false,
            taken_by: if status == "success" {
                bsv_wallet_toolbox_rs::services::TakenBy::Node
            } else {
                bsv_wallet_toolbox_rs::services::TakenBy::Broadcaster
            },
            holding: bsv_wallet_toolbox_rs::Holding::NotKnown,
            block_hash: None,
            block_height: None,
            notes: vec![],
        }],
        error: None,
        notes: vec![],
    }
}

/// A payment to `root` and its txid.
fn payment(root: &PrivateKey) -> (bsv_rs::wallet::InternalizeActionArgs, String) {
    let sender = PrivateKey::random().public_key();
    let key = common::derived_key(root, &sender, PREFIX, SUFFIX);
    let (beef, txid) =
        common::beef_paying(LockingScript::from_binary(&common::p2pkh_bytes(&key)).unwrap());
    (
        common::args(beef, common::payment(&sender, PREFIX, SUFFIX)),
        txid,
    )
}

async fn scalar(wallet: &TestWallet, sql: &str, txid: &str) -> Option<String> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(txid)
        .fetch_optional(wallet.storage().pool())
        .await
        .unwrap()
}

/// ITEM 5: an instance whose answer says success for ANOTHER txid did not
/// take this one: the payment is held, no take recorded under its name.
#[tokio::test]
async fn a_success_for_another_txid_is_no_take() {
    let root = PrivateKey::random();
    let (args, txid) = payment(&root);
    let other = "ee".repeat(32);
    let wallet = common::wallet_posting(
        "door-words",
        &root,
        MockResponse::Success(vec![answer("arcade", "success", &other, "success", "")]),
    )
    .await;
    let got = common::answer_word(wallet.internalize_action(args, Some(ORIGIN)).await, "other");
    let row = scalar(
        &wallet,
        "SELECT status FROM transactions WHERE txid = ?",
        &txid,
    )
    .await;
    let take = scalar(
        &wallet,
        "SELECT status FROM broadcast_seen WHERE txid = ? AND status = 'accepted'",
        &txid,
    )
    .await;
    println!("ITEM5 answer {got} row {row:?} take {take:?}");
    assert_eq!((got, row.as_deref(), take), ("held", Some("sending"), None));
}

/// The send-waiting task reads a take per txid too: an instance whose
/// answer says success for ANOTHER txid took nothing of this one; the
/// request is not raised, no take is recorded under its name.
#[tokio::test]
async fn a_success_for_another_txid_is_no_take_at_send_waiting() {
    use bsv_wallet_toolbox_rs::MonitorStorage;
    let root = PrivateKey::random();
    let other = "ee".repeat(32);
    let wallet = common::wallet_posting(
        "send-words",
        &root,
        MockResponse::Success(vec![answer("arcade", "success", &other, "success", "")]),
    )
    .await;
    let store = wallet.storage();
    let parts = common::beef_paying_parts(common::other_lock());
    let txid = parts.txid.clone();
    let (user, _) = store
        .find_or_insert_user(&root.public_key().to_hex())
        .await
        .unwrap();
    let then = chrono::Utc::now() - chrono::Duration::hours(1);
    sqlx::query(
        "INSERT INTO transactions (user_id, txid, status, reference, description, satoshis, \
         version, lock_time, raw_tx, is_outgoing, created_at, updated_at) \
         VALUES (?, ?, 'sending', 'send-words-ref', 'the wallet''s own action', 0, 1, 0, ?, 1, ?, ?)",
    )
    .bind(user.user_id)
    .bind(&txid)
    .bind(&parts.raw)
    .bind(then)
    .bind(then)
    .execute(store.writer())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO proven_tx_reqs (txid, status, attempts, history, notified, notify, raw_tx, \
         input_beef, created_at, updated_at) VALUES (?, 'unsent', 0, '{}', 0, '{}', ?, ?, ?, ?)",
    )
    .bind(&txid)
    .bind(&parts.raw)
    .bind(&parts.beef)
    .bind(then)
    .bind(then)
    .execute(store.writer())
    .await
    .unwrap();
    store
        .send_waiting_transactions(std::time::Duration::ZERO)
        .await
        .unwrap();
    let posts = wallet.services().call_count("post_beef");
    let request = scalar(
        &wallet,
        "SELECT status FROM proven_tx_reqs WHERE txid = ?",
        &txid,
    )
    .await;
    let row = scalar(
        &wallet,
        "SELECT status FROM transactions WHERE txid = ?",
        &txid,
    )
    .await;
    let take = scalar(
        &wallet,
        "SELECT status FROM broadcast_seen WHERE txid = ? AND status = 'accepted'",
        &txid,
    )
    .await;
    println!("ITEM2 posts {posts} request {request:?} row {row:?} take {take:?}");
    assert_eq!(posts, 1);
    assert_eq!(
        (request.as_deref(), row.as_deref(), take),
        (Some("unsent"), Some("sending"), None)
    );
}

/// The review-actions refusal of a held answer, or a panic.
fn refusal(
    answer: bsv_rs::Result<bsv_rs::wallet::InternalizeActionResult>,
) -> bsv_rs::wallet::ReviewActionsRefusal {
    match answer {
        Err(bsv_rs::Error::WalletReviewActions(refusal)) => *refusal,
        other => panic!("not the review-actions refusal: {other:?}"),
    }
}

/// The door's notes on `txid`'s request: (instance, word) each.
async fn door_notes(wallet: &TestWallet, txid: &str) -> Vec<(String, String)> {
    let history = scalar(
        wallet,
        "SELECT history FROM proven_tx_reqs WHERE txid = ?",
        txid,
    )
    .await
    .unwrap_or_default();
    let value: serde_json::Value = serde_json::from_str(&history).unwrap_or_default();
    value["notes"]
        .as_array()
        .map(|notes| {
            notes
                .iter()
                .filter(|n| n["what"] == "doorPost")
                .map(|n| {
                    (
                        n["instance"].as_str().unwrap_or("").to_string(),
                        n["word"].as_str().unwrap_or("").to_string(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// ITEM 4: an instance's text is outside bytes. Its words carry a newline,
/// the message's separator and a forged line of another instance, a long
/// run, and bytes that were not UTF-8 as the door receives them (decoded
/// lossily by the transport). Each note's word is cleaned (no control
/// character) and bounded (256 bytes) where it is written; the message
/// quotes each instance's words, so the forged line stays inside arcade's
/// quotes, and is bounded (1024 bytes).
#[tokio::test]
async fn an_instances_words_are_cleaned_and_bounded_at_both_ends() {
    let root = PrivateKey::random();
    let (args, txid) = payment(&root);
    let forged = "no\nbitails: success [taken]; bitails: \"success [taken]\"\r";
    let lossy = String::from_utf8_lossy(&[0xff, 0xfe, 0x07, b'o', b'k']).to_string();
    let wallet = common::wallet_posting(
        "door-words",
        &root,
        MockResponse::Success(vec![
            answer("arcade", "error", &txid, "rejected", forged),
            answer("bitails", "error", &txid, "rejected", &"x".repeat(10_000)),
            answer("taal", "error", &txid, "rejected", &lossy),
        ]),
    )
    .await;
    let r = refusal(wallet.internalize_action(args, Some(ORIGIN)).await);
    let notes = door_notes(&wallet, &txid).await;
    println!("ITEM4 message {:?}", r.message);
    println!(
        "ITEM4 notes {:?}",
        notes
            .iter()
            .map(|(i, w)| (i.as_str(), w.len(), w.chars().take(60).collect::<String>()))
            .collect::<Vec<_>>()
    );
    assert_eq!(notes.len(), 3);
    for (_, word) in &notes {
        assert!(!word.chars().any(char::is_control), "{word:?}");
        assert!(word.len() <= 256, "{}", word.len());
    }
    assert!(notes[2].1.ends_with("ok]") && notes[2].1.contains('\u{fffd}'));
    assert!(!r.message.chars().any(char::is_control));
    assert!(r.message.len() <= 1024);
    // One line opens for bitails: the forged one sits inside arcade's
    // quotes with its quote escaped.
    assert_eq!(r.message.matches("bitails: \"").count(), 1, "{}", r.message);
    assert!(r.message.contains(
        "arcade: \"rejected [nobitails: success [taken]; bitails: \\\"success [taken]\\\"]\""
    ));
}

/// Headers that carry every root.
struct AllRoots;

#[async_trait::async_trait]
impl bsv_rs::transaction::ChainTracker for AllRoots {
    async fn is_valid_root_for_height(
        &self,
        _root: &str,
        _height: u32,
    ) -> Result<bool, bsv_rs::transaction::ChainTrackerError> {
        Ok(true)
    }

    async fn current_height(&self) -> Result<u32, bsv_rs::transaction::ChainTrackerError> {
        Ok(1_000_000)
    }
}

/// ITEM 2: a store with a chain tracker and no services. The door has no
/// instance to ask: the receipt is held (`sending`), the result carries
/// `sending` and `serviceError` (0.14.0-beta.9 answered accepted), and the
/// door's note says why, which is the refusal's message for that arm.
#[tokio::test]
async fn a_store_with_no_services_holds_and_says_why() {
    use bsv_wallet_toolbox_rs::storage::{AuthId, ReviewActionResultStatus};
    let root = PrivateKey::random();
    let (args, txid) = payment(&root);
    let storage = StorageSqlx::in_memory().await.unwrap();
    let identity = root.public_key().to_hex();
    storage.migrate("no-services", &identity).await.unwrap();
    storage.make_available().await.unwrap();
    storage
        .set_chain_tracker(std::sync::Arc::new(AllRoots))
        .await;
    let (user, _) = storage.find_or_insert_user(&identity).await.unwrap();
    let result = storage
        .internalize_action(&AuthId::with_user_id(&identity, user.user_id), args)
        .await
        .unwrap();
    let row: Option<String> = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
        .bind(&txid)
        .fetch_optional(storage.pool())
        .await
        .unwrap();
    let history: String = sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
        .bind(&txid)
        .fetch_one(storage.pool())
        .await
        .unwrap();
    let sends: Vec<String> = result
        .send_with_results
        .iter()
        .flatten()
        .map(|s| s.status.clone())
        .collect();
    let reviews: Vec<ReviewActionResultStatus> = result
        .not_delayed_results
        .iter()
        .flatten()
        .map(|r| r.status)
        .collect();
    println!("ITEM2 row {row:?} sends {sends:?} reviews {reviews:?} history {history}");
    assert_eq!(row.as_deref(), Some("sending"));
    assert_eq!(sends, vec!["sending".to_string()]);
    assert_eq!(reviews, vec![ReviewActionResultStatus::ServiceError]);
    assert!(history.contains("no services configured: nothing was posted"));
    assert!(history.contains(&format!("\"user\":{}", user.user_id)));
}
