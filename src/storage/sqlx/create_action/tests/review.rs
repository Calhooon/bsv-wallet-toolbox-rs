//! #389: the create refusal carries the stored competing spend through `WalletInterface`.

use super::test_support::{covenant_input, p2pkh_output, seed_custom_output, synth_tx};
use super::*;
use crate::services::mock::MockWalletServices;
use crate::storage::sqlx::held_receipts::record_take_on;
use crate::storage::sqlx::proof_root_checks::{forget_root_check_on, record_root_checked_on};
use crate::storage::sqlx::recovery_records::record_posted_on;
use crate::storage::WalletStorageWriter;
use crate::Wallet;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{CreateActionArgs, CreateActionOptions, ReviewActionResult, WalletInterface};

struct Fixture {
    wallet: Wallet<StorageSqlx, MockWalletServices>,
    source: String,
    competitor: String,
    raw: Vec<u8>,
}

/// A stored action that spends a stored coin. The root of the coin's own
/// proof is recorded as checked, so what the review carries turns on the
/// action alone.
async fn fixture() -> Fixture {
    let storage = StorageSqlx::in_memory().await.unwrap();
    let key = PrivateKey::random();
    let identity = key.public_key().to_hex();
    storage.migrate("review-tests", &identity).await.unwrap();
    storage.make_available().await.unwrap();
    let (user, _) = storage.find_or_insert_user(&identity).await.unwrap();
    let source = seed_custom_output(&storage, user.user_id, 100_000, &[0x51], "389").await;
    let (raw, competitor) = synth_tx(&source, 0, 99_000);
    let spender = sqlx::query(
        "INSERT INTO transactions
         (user_id, status, reference, is_outgoing, satoshis, description, txid, raw_tx)
         VALUES (?, 'unproven', 'competing-spend', 1, 0, 'Competing spend', ?, ?)",
    )
    .bind(user.user_id)
    .bind(&competitor)
    .bind(&raw)
    .execute(storage.writer())
    .await
    .unwrap()
    .last_insert_rowid();
    sqlx::query("UPDATE outputs SET spent_by = ?, spendable = 0 WHERE txid = ?")
        .bind(spender)
        .bind(&source)
        .execute(storage.writer())
        .await
        .unwrap();
    let fixture = Fixture {
        wallet: Wallet::new(Some(key), storage, MockWalletServices::new())
            .await
            .unwrap(),
        source,
        competitor,
        raw,
    };
    fixture.checked(&fixture.source).await;
    fixture
}

impl Fixture {
    async fn snapshot(&self) -> (i64, i64, i64, i64) {
        sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM transactions), (SELECT COUNT(*) FROM outputs),
                    (SELECT COUNT(*) FROM tx_labels), (SELECT spent_by FROM outputs WHERE txid = ?)",
        )
        .bind(&self.source)
        .fetch_one(self.wallet.storage().pool())
        .await
        .unwrap()
    }

    fn args(&self) -> CreateActionArgs {
        CreateActionArgs {
            description: "Review the competing spend".into(),
            input_beef: None,
            inputs: Some(vec![covenant_input(&self.source, vec![0x51])]),
            outputs: Some(vec![p2pkh_output(1_000, "Review payment")]),
            lock_time: None,
            version: None,
            labels: Some(vec!["review-regression".into()]),
            options: Some(CreateActionOptions {
                sign_and_process: Some(false),
                no_send: Some(true),
                ..CreateActionOptions::default()
            }),
        }
    }

    async fn refuse(&self) -> ReviewActionResult {
        let before = self.snapshot().await;
        let args = self.args();
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            WalletInterface::create_action(&self.wallet, args, None),
        )
        .await
        .expect("the review refusal answers within five seconds")
        .expect_err("a stored spender requires review");
        let bsv_rs::Error::WalletReviewActions(refusal) = error else {
            panic!("expected WalletReviewActions, got {error:?}");
        };
        assert!(refusal.send_with_results.is_empty());
        let [review] = refusal.review_action_results.as_slice() else {
            panic!("expected one competing spend: {refusal:?}");
        };
        assert_eq!(
            (review.txid, review.status),
            (None, bsv_rs::wallet::ReviewActionResultStatus::DoubleSpend)
        );
        assert_eq!(
            review.competing_txs,
            Some(vec![crate::tid(&self.competitor)])
        );
        assert_eq!(
            self.snapshot().await,
            before,
            "refusal preserves the stored spend and action rows"
        );
        review.clone()
    }

    /// A proof request for the competitor in `status`, holding its raw bytes.
    async fn request(&self, status: &str, input_beef: Option<Vec<u8>>) {
        sqlx::query(
            "INSERT INTO proven_tx_reqs (txid, status, raw_tx, input_beef) VALUES (?, ?, ?, ?)",
        )
        .bind(&self.competitor)
        .bind(status)
        .bind(&self.raw)
        .bind(input_beef)
        .execute(self.wallet.storage().writer())
        .await
        .unwrap();
    }

    /// `txid`'s action is written as leaving, as the start of a post writes it.
    async fn leaving(&self, txid: &str) {
        let mut conn = self.wallet.storage().writer().acquire().await.unwrap();
        let id = sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ?")
            .bind(txid)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        record_posted_on(&mut conn, &[(id, txid.to_string())])
            .await
            .unwrap();
    }

    /// The root of `txid`'s stored proof is recorded as checked.
    async fn checked(&self, txid: &str) {
        let mut conn = self.wallet.storage().writer().acquire().await.unwrap();
        let (height, root): (u32, String) =
            sqlx::query_as("SELECT height, merkle_root FROM proven_txs WHERE txid = ?")
                .bind(txid)
                .fetch_one(&mut *conn)
                .await
                .unwrap();
        record_root_checked_on(&mut conn, txid, height, &root)
            .await
            .unwrap();
    }

    /// No check of the root of `txid`'s proof is on record, as of a proof a
    /// sync brought.
    async fn unchecked(&self, txid: &str) {
        let mut conn = self.wallet.storage().writer().acquire().await.unwrap();
        forget_root_check_on(&mut conn, txid).await.unwrap();
    }

    /// A node's word of `txid` is on record.
    async fn seen(&self, txid: &str) {
        let mut conn = self.wallet.storage().writer().acquire().await.unwrap();
        record_take_on(&mut conn, txid, "arcade", "seen")
            .await
            .unwrap();
    }

    /// The competitor's action reads `status`.
    async fn action(&self, status: &str) {
        sqlx::query("UPDATE transactions SET status = ? WHERE txid = ?")
            .bind(status)
            .bind(&self.competitor)
            .execute(self.wallet.storage().writer())
            .await
            .unwrap();
    }

    /// The review carries the competitor's bytes and a bundle that is whole.
    async fn whole_beef(&self) -> Beef {
        let mut beef = self.beef().await;
        assert_eq!(
            beef.find_txid(crate::tid(&self.competitor))
                .unwrap()
                .raw_tx(),
            Some(self.raw.as_slice())
        );
        assert!(beef.verify_valid(false).valid);
        beef
    }

    /// The review carries a BEEF of the competing txid alone.
    async fn txid_only_beef(&self) {
        let beef = self.beef().await;
        assert_eq!(beef.txs().len(), 1);
        assert!(beef
            .find_txid(crate::tid(&self.competitor))
            .unwrap()
            .is_txid_only());
        assert!(beef.bumps().is_empty());
    }

    async fn beef(&self) -> Beef {
        let review = self.refuse().await;
        Beef::from_binary(
            review
                .competing_beef
                .as_deref()
                .expect("competing BEEF is present"),
        )
        .expect("competing BEEF parses")
    }
}

#[tokio::test]
async fn create_review_carries_competing_beef_with_stored_proof() {
    let f = fixture().await;
    seed_proven_tx(
        f.wallet.storage(),
        &f.competitor,
        &f.raw,
        &synth_bump(100_002, &f.competitor).to_binary().unwrap(),
    )
    .await;
    f.checked(&f.competitor).await;
    let mut beef = f.beef().await;
    assert_eq!(
        beef.find_txid(crate::tid(&f.competitor)).unwrap().raw_tx(),
        Some(f.raw.as_slice())
    );
    assert_eq!(beef.txs().len(), 1, "a proof ends the ancestry walk");
    assert!(beef.find_bump(crate::tid(&f.competitor)).is_some());
    assert!(beef.verify_valid(false).valid);
}

#[tokio::test]
async fn create_review_carries_competing_beef_with_stored_ancestry() {
    let f = fixture().await;
    f.request("unsent", None).await;
    f.leaving(&f.competitor).await;
    let mut beef = f.beef().await;
    assert_eq!(
        beef.find_txid(crate::tid(&f.competitor)).unwrap().raw_tx(),
        Some(f.raw.as_slice())
    );
    assert!(beef.find_txid(crate::tid(&f.source)).is_some());
    assert!(beef.find_bump(crate::tid(&f.source)).is_some());
    assert!(beef.verify_valid(false).valid);
}

#[tokio::test]
async fn create_review_carries_competing_beef_from_request_input_beef() {
    let f = fixture().await;
    let mut ancestry = Beef::new();
    let source_raw: Vec<u8> = sqlx::query_scalar("SELECT raw_tx FROM proven_txs WHERE txid = ?")
        .bind(&f.source)
        .fetch_one(f.wallet.storage().pool())
        .await
        .unwrap();
    let bump = ancestry.merge_bump(synth_bump(100_003, &f.source));
    ancestry.merge_raw_tx(source_raw, Some(bump)).unwrap();
    sqlx::query("UPDATE transactions SET raw_tx = NULL WHERE txid = ?")
        .bind(&f.competitor)
        .execute(f.wallet.storage().writer())
        .await
        .unwrap();
    f.request("unmined", Some(ancestry.to_binary().unwrap()))
        .await;
    f.leaving(&f.competitor).await;
    let beef = f.beef().await;
    assert_eq!(
        beef.find_txid(crate::tid(&f.competitor)).unwrap().raw_tx(),
        Some(f.raw.as_slice())
    );
    assert_eq!(
        beef.find_bump(crate::tid(&f.source)).unwrap().block_height,
        100_003
    );
}

#[tokio::test]
async fn create_review_carries_txid_only_beef_when_raw_tx_is_missing() {
    let f = fixture().await;
    sqlx::query("UPDATE transactions SET raw_tx = NULL WHERE txid = ?")
        .bind(&f.competitor)
        .execute(f.wallet.storage().writer())
        .await
        .unwrap();
    f.leaving(&f.competitor).await;
    f.txid_only_beef().await;
}

/// The review's probe: `getProvenOrRawTx` (StorageKnex.ts:189-210) reads
/// `proven_txs`, then a request in its six statuses, never the action's own
/// `transactions.raw_tx`. A `doubleSpend` request with a stored row answers
/// txid-only, as the reference does when services also miss.
#[tokio::test]
async fn create_review_reads_no_transaction_row_beside_a_double_spend_request() {
    let f = fixture().await;
    f.request("doubleSpend", None).await;
    f.leaving(&f.competitor).await;
    f.txid_only_beef().await;
}

/// A stored action row with no proven tx and no request answers txid-only:
/// create asks no provider for the bytes.
#[tokio::test]
async fn create_review_reads_no_transaction_row_without_a_request() {
    let f = fixture().await;
    f.leaving(&f.competitor).await;
    f.txid_only_beef().await;
}

impl Fixture {
    /// After each of the opening `times` review reads, store a new competitor
    /// for the input, as another writer would between the read and the lock.
    /// Returns the read count and the competitors stored, in order.
    fn move_competitor_after_read(
        &self,
        times: usize,
    ) -> (
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    ) {
        use std::sync::atomic::Ordering;
        let reads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let competitors = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (storage, source) = (self.wallet.storage().clone(), self.source.clone());
        let (hook_reads, hook_moved) = (reads.clone(), competitors.clone());
        review_beef::race::set_after_read(Box::new(move || {
            let index = hook_reads.fetch_add(1, Ordering::SeqCst);
            let (storage, source, stored) = (storage.clone(), source.clone(), hook_moved.clone());
            Box::pin(async move {
                if index >= times {
                    return;
                }
                let (raw, txid) = synth_tx(&source, 0, 98_000 - index as u64);
                let spender = sqlx::query(
                    "INSERT INTO transactions
                     (user_id, status, reference, is_outgoing, satoshis, description, txid)
                     SELECT user_id, 'unproven', ?, 1, 0, 'Raced spend', ?
                     FROM outputs WHERE txid = ?",
                )
                .bind(format!("raced-{index}"))
                .bind(&txid)
                .bind(&source)
                .execute(storage.writer())
                .await
                .unwrap()
                .last_insert_rowid();
                sqlx::query("UPDATE outputs SET spent_by = ? WHERE txid = ?")
                    .bind(spender)
                    .bind(&source)
                    .execute(storage.writer())
                    .await
                    .unwrap();
                sqlx::query(
                    "INSERT INTO proven_tx_reqs (txid, status, raw_tx) VALUES (?, 'unsent', ?)",
                )
                .bind(&txid)
                .bind(&raw)
                .execute(storage.writer())
                .await
                .unwrap();
                let mut conn = storage.writer().acquire().await.unwrap();
                record_posted_on(&mut conn, &[(spender, txid.clone())])
                    .await
                    .unwrap();
                stored.lock().unwrap().push(txid);
            })
        }));
        (reads, competitors)
    }
}

/// A competitor that changes between the review read and the lock: the
/// locked check names one the read did not prepare, so the action rolls
/// back (`Again::CompetingSpend`) and repeats the pre-check, whose second
/// read carries the new competitor's BEEF.
#[tokio::test]
async fn create_review_rereads_a_competitor_that_moved_before_the_lock() {
    use std::sync::atomic::Ordering;
    let f = fixture().await;
    let (reads, moved) = f.move_competitor_after_read(1);
    let error = WalletInterface::create_action(&f.wallet, f.args(), None)
        .await
        .expect_err("a stored spender requires review");
    let bsv_rs::Error::WalletReviewActions(refusal) = error else {
        panic!("expected WalletReviewActions, got {error:?}");
    };
    assert_eq!(reads.load(Ordering::SeqCst), 2, "the pre-check repeated");
    let raced = moved.lock().unwrap()[0].clone();
    let [review] = refusal.review_action_results.as_slice() else {
        panic!("expected one competing spend: {refusal:?}");
    };
    assert_eq!(review.competing_txs, Some(vec![crate::tid(&raced)]));
    let beef = Beef::from_binary(
        review
            .competing_beef
            .as_deref()
            .expect("the repeated read prepared the new competitor's BEEF"),
    )
    .unwrap();
    assert!(beef
        .find_txid(crate::tid(&raced))
        .is_some_and(|tx| !tx.is_txid_only()));
    assert!(beef.find_txid(crate::tid(&f.competitor)).is_none());
}

/// The competitor moves before every lock: the repeat finds it moved again,
/// and the call answers busy, never a review without its evidence.
#[tokio::test]
async fn create_review_answers_busy_when_the_competitor_moves_twice() {
    use std::sync::atomic::Ordering;
    let f = fixture().await;
    let (reads, _) = f.move_competitor_after_read(usize::MAX);
    let error = WalletInterface::create_action(&f.wallet, f.args(), None)
        .await
        .expect_err("the store moved under the call twice");
    assert!(
        matches!(error, bsv_rs::Error::WalletBusy { .. }),
        "expected WalletBusy, got {error:?}"
    );
    assert_eq!(reads.load(Ordering::SeqCst), 2);
}

/// The door's review answer crosses a remote store as the review: its result
/// in the key library's JSON (the txid `None` written as the empty text, the
/// reference's `''`, `createAction.ts:589` at ts-stack 57c5f130), the bytes
/// as the storage wire's array of numbers, read back by the storage client.
#[cfg(feature = "remote")]
#[tokio::test]
async fn create_review_crosses_the_storage_wire_as_the_review() {
    // With the competitor's bytes, and with its txid alone.
    for left in [true, false] {
        let f = fixture().await;
        f.request("unsent", None).await;
        if left {
            f.leaving(&f.competitor).await;
        }
        let review = f.refuse().await;
        let beef = Beef::from_binary(review.competing_beef.as_deref().unwrap()).unwrap();
        let entry = beef.find_txid(crate::tid(&f.competitor)).unwrap();
        assert_eq!(entry.raw_tx(), left.then_some(f.raw.as_slice()));
        assert_eq!(beef.txs().len(), if left { 2 } else { 1 });
        let mut wire = serde_json::to_value(&review).unwrap();
        assert_eq!(wire["txid"], "", "the key library writes no txid as ''");
        wire["competingBeef"] = serde_json::json!(review.competing_beef);
        let message = "Undelayed createAction or signAction results require review.";
        let err = crate::storage::client::refusal_class_tests::refused_with(serde_json::json!({
            "isError": true, "name": "WERR_REVIEW_ACTIONS", "message": message, "code": 5,
            "reviewActionResults": [wire], "sendWithResults": []
        }))
        .await;
        match err {
            crate::Error::ReviewActions(read) => {
                assert_eq!(read.review_action_results, vec![review]);
            }
            other => panic!("expected ReviewActions, got {other:?}"),
        }
    }
}

/// The review's bundle of a stored competitor of `len` bytes with a proof
/// row: does its entry name a path, read as written? No path is written for
/// one of exactly 64 bytes, which rides with its parent as an unproven one.
#[tokio::test]
async fn create_review_names_no_path_for_a_64_byte_competitor() {
    for (len, proven) in [(64usize, false), (65, true)] {
        let mut f = fixture().await;
        let mut prev = hex::decode(&f.source).unwrap();
        prev.reverse();
        let mut raw = crate::proof_leaf::tx_of_len(len, 0);
        raw[5..37].copy_from_slice(&prev);
        let txid = crate::proof_leaf::txid_of(&raw);
        sqlx::query("UPDATE transactions SET txid = ?, raw_tx = ? WHERE txid = ?")
            .bind(&txid)
            .bind(&raw)
            .bind(&f.competitor)
            .execute(f.wallet.storage().writer())
            .await
            .unwrap();
        seed_proven_tx(
            f.wallet.storage(),
            &txid,
            &raw,
            &synth_bump(100_004, &txid).to_binary().unwrap(),
        )
        .await;
        f.competitor = txid.clone();
        f.raw = raw;
        // A proof row of 64 bytes is no checked proof: that one has the mark.
        if proven {
            f.checked(&txid).await;
        } else {
            f.leaving(&txid).await;
        }
        let mut beef = f.beef().await;
        let named = beef
            .find_txid(crate::tid(&txid))
            .unwrap()
            .bump_index_as_written()
            .is_some();
        println!("PLACE 3 review, {len} bytes: names a path {named}");
        assert_eq!(named, proven, "{len} bytes");
        assert_eq!(
            beef.find_txid(crate::tid(&f.source)).is_some(),
            !proven,
            "{len} bytes"
        );
        assert!(beef.verify_valid(false).valid);
    }
}

/// Bytes kept and not sent: the review names the competitor by its txid
/// alone, whatever its action and its request read.
#[tokio::test]
async fn create_review_names_a_competitor_kept_nosend_by_its_txid_alone() {
    let f = fixture().await;
    f.action("nosend").await;
    f.request("nosend", None).await;
    f.txid_only_beef().await;
}

#[tokio::test]
async fn create_review_names_a_queued_competitor_by_its_txid_alone() {
    let f = fixture().await;
    f.action("sending").await;
    f.request("unsent", None).await;
    f.txid_only_beef().await;
}

#[tokio::test]
async fn create_review_reads_no_leaving_from_unproven_and_unmined() {
    let f = fixture().await;
    f.request("unmined", None).await;
    f.txid_only_beef().await;
}

/// Each form of the record of a post is a yes by itself: the action's own,
/// and the two a request's history carries.
#[tokio::test]
async fn create_review_carries_the_bytes_of_a_competitor_written_as_leaving() {
    let histories = [
        None,
        Some(r#"{"notes":[{"what":"submissionStarted"}]}"#),
        Some(r#"{"posts":{"dirty":false,"words":{}}}"#),
    ];
    for history in histories {
        let f = fixture().await;
        f.action("sending").await;
        f.request("unsent", None).await;
        f.txid_only_beef().await;
        match history {
            None => f.leaving(&f.competitor).await,
            Some(history) => {
                sqlx::query("UPDATE proven_tx_reqs SET history = ? WHERE txid = ?")
                    .bind(history)
                    .bind(&f.competitor)
                    .execute(f.wallet.storage().writer())
                    .await
                    .unwrap();
            }
        }
        f.whole_beef().await;
    }
}

/// A node's word is a yes with no record of a post beside it; a broadcaster's
/// receipt of the bytes is no node's word.
#[tokio::test]
async fn create_review_carries_the_bytes_of_a_competitor_a_node_holds() {
    for (word, carried) in [("seen", true), ("mined", true), ("accepted", false)] {
        let f = fixture().await;
        f.request("unmined", None).await;
        let mut conn = f.wallet.storage().writer().acquire().await.unwrap();
        record_take_on(&mut conn, &f.competitor, "arcade", word)
            .await
            .unwrap();
        drop(conn);
        if carried {
            f.whole_beef().await;
        } else {
            f.txid_only_beef().await;
        }
    }
}

/// `completed` on a checked proof: the bytes. The same with a proof nobody
/// checked: the txid.
#[tokio::test]
async fn create_review_carries_the_bytes_of_a_completed_competitor() {
    for checked in [true, false] {
        let f = fixture().await;
        f.action("completed").await;
        f.request("completed", None).await;
        let path = synth_bump(100_002, &f.competitor).to_binary().unwrap();
        seed_proven_tx(f.wallet.storage(), &f.competitor, &f.raw, &path).await;
        if checked {
            f.checked(&f.competitor).await;
            f.whole_beef().await;
        } else {
            f.txid_only_beef().await;
        }
    }
}

impl Fixture {
    /// The competitor spends a second coin, of a transaction with no proof
    /// that its request's bundle carries whole. Answers that one's txid and
    /// bytes.
    async fn with_unproven_ancestor(&mut self) -> (String, Vec<u8>) {
        let grandparent = seed_raw_tx();
        let grandparent_txid = super::test_support::txid_of(&grandparent);
        let (parent_raw, parent) = synth_tx(&grandparent_txid, 0, 4_000);
        let mut ancestry = Beef::new();
        let bump = ancestry.merge_bump(synth_bump(100_005, &grandparent_txid));
        ancestry.merge_raw_tx(grandparent, Some(bump)).unwrap();
        ancestry.merge_raw_tx(parent_raw.clone(), None).unwrap();

        // The one input of `synth_tx` is 41 bytes behind version and count.
        let (second, _) = synth_tx(&parent, 0, 0);
        let mut raw = self.raw.clone();
        raw[4] = 2;
        raw.splice(46..46, second[5..46].iter().copied());
        let txid = super::test_support::txid_of(&raw);
        sqlx::query("UPDATE transactions SET txid = ?, raw_tx = ? WHERE txid = ?")
            .bind(&txid)
            .bind(&raw)
            .bind(&self.competitor)
            .execute(self.wallet.storage().writer())
            .await
            .unwrap();
        (self.raw, self.competitor) = (raw, txid);
        self.request("unsent", Some(ancestry.to_binary().unwrap()))
            .await;
        self.leaving(&self.competitor).await;
        (parent, parent_raw)
    }

    /// The transaction `with_unproven_ancestor`'s bundle carries with a path,
    /// of which the store holds no row, gets a stored proof whose root is
    /// recorded as checked. Answers its txid.
    async fn grandparent_checked(&self) -> String {
        let raw = seed_raw_tx();
        let txid = super::test_support::txid_of(&raw);
        let path = synth_bump(100_005, &txid).to_binary().unwrap();
        seed_proven_tx(self.wallet.storage(), &txid, &raw, &path).await;
        self.checked(&txid).await;
        txid
    }

    /// The wallet's own action of `raw`, kept `nosend`.
    async fn kept(&self, txid: &str, raw: &[u8]) {
        sqlx::query(
            "INSERT INTO transactions
             (user_id, status, reference, is_outgoing, satoshis, description, txid, raw_tx)
             SELECT user_id, 'nosend', 'kept-ancestor', 1, 0, 'Kept ancestor', ?, ?
             FROM transactions WHERE txid = ?",
        )
        .bind(txid)
        .bind(raw)
        .bind(&self.competitor)
        .execute(self.wallet.storage().writer())
        .await
        .unwrap();
        sqlx::query("INSERT INTO proven_tx_reqs (txid, status, raw_tx) VALUES (?, 'nosend', ?)")
            .bind(txid)
            .bind(raw)
            .execute(self.wallet.storage().writer())
            .await
            .unwrap();
    }
}

/// The question is asked of every transaction the bundle carries whole: one
/// the store has no record of having left leaves the txid alone.
#[tokio::test]
async fn create_review_carries_no_ancestry_that_has_not_left() {
    // The ancestor is an action of the wallet's own, kept.
    let mut f = fixture().await;
    let (ancestor, raw) = f.with_unproven_ancestor().await;
    f.grandparent_checked().await;
    f.kept(&ancestor, &raw).await;
    f.txid_only_beef().await;
    f.leaving(&ancestor).await;
    let beef = f.whole_beef().await;
    let carried = beef.find_txid(crate::tid(&ancestor)).unwrap();
    assert_eq!(carried.raw_tx(), Some(raw.as_slice()));

    // The store holds no row of the ancestor: the stored bundle alone has it.
    let mut f = fixture().await;
    let (ancestor, raw) = f.with_unproven_ancestor().await;
    f.grandparent_checked().await;
    f.txid_only_beef().await;
    f.seen(&ancestor).await;
    let beef = f.whole_beef().await;
    let carried = beef.find_txid(crate::tid(&ancestor)).unwrap();
    assert_eq!(carried.raw_tx(), Some(raw.as_slice()));
}

/// An ancestor's stored proof with no check of its root on record is no
/// record that the ancestor has left: the review carries the txid alone.
#[tokio::test]
async fn create_review_carries_no_ancestor_whose_stored_proof_is_unchecked() {
    let f = fixture().await;
    f.request("unsent", None).await;
    f.leaving(&f.competitor).await;
    f.unchecked(&f.source).await;
    f.txid_only_beef().await;

    f.checked(&f.source).await;
    let beef = f.whole_beef().await;
    let carried = beef.find_txid(crate::tid(&f.source)).unwrap();
    assert!(carried.raw_tx().is_some());
}

/// The same of an ancestor whose path only the bundle of the competitor's
/// request holds.
#[tokio::test]
async fn create_review_carries_no_ancestor_whose_path_is_the_request_bundles() {
    let mut f = fixture().await;
    let (ancestor, _) = f.with_unproven_ancestor().await;
    f.seen(&ancestor).await;
    f.txid_only_beef().await;

    let grandparent = f.grandparent_checked().await;
    let beef = f.whole_beef().await;
    let carried = beef.find_txid(crate::tid(&grandparent)).unwrap();
    assert!(carried.raw_tx().is_some());
}
