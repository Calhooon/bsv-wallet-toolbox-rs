//! The proof request the users of one txid share, on a store that holds
//! two: `unmined` is a broadcaster's take on record, a taken request is
//! never turned back, and a held receipt is one the monitor sends.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/two_users.rs"]
mod two_users;

#[path = "common/roads.rs"]
mod roads;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::wallet::{AbortActionArgs, InternalizeActionArgs};
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{
    BlockHeader, GetMerklePathResult, GetStatusForTxidsResult, PostBeefResult, PostTxResultForTxid,
    TxStatusDetail,
};
use bsv_wallet_toolbox_rs::storage::broadcast::BroadcastOutcome;
use bsv_wallet_toolbox_rs::storage::*;
use roads::*;
use two_users::*;

/// `an-instance` took `txid`, named.
fn took(txid: &str) -> PostBeefResult {
    PostBeefResult {
        name: "an-instance".into(),
        status: "success".into(),
        error: None,
        notes: vec![],
        txid_results: vec![PostTxResultForTxid {
            txid: txid.into(),
            status: "success".into(),
            double_spend: false,
            competing_txs: None,
            data: None,
            service_error: false,
            orphan_mempool: false,
            block_hash: None,
            block_height: None,
            notes: vec![],
        }],
    }
}

/// The status sources read `word` of `t`.
fn status_of(t: &Tx, word: &str) -> MockResponse<GetStatusForTxidsResult> {
    MockResponse::Success(GetStatusForTxidsResult {
        name: "a-source".into(),
        status: "success".into(),
        error: None,
        results: vec![TxStatusDetail {
            txid: t.0.clone(),
            status: word.into(),
            depth: (word == "mined").then_some(3),
            merkle_path: None,
            block_height: None,
            block_hash: None,
        }],
    })
}

/// Services no instance of which can be reached, whose status sources read
/// `word` of `t`.
fn unreachable(t: &Tx, word: &str) -> Arc<MockWalletServices> {
    let services = MockWalletServices::builder()
        .post_beef_service_unavailable()
        .get_status_for_txids_response(status_of(t, word));
    Arc::new(services.build())
}

/// Services that take `t`, and answer it mined where `mined`.
fn taking(t: &Tx, mined: bool) -> Arc<MockWalletServices> {
    let mut services = MockWalletServices::builder()
        .post_beef_response(MockResponse::Success(vec![took(&t.0)]))
        .get_status_for_txids_response(status_of(t, if mined { "mined" } else { "known" }));
    if mined {
        let path = GetMerklePathResult {
            name: Some("a-source".into()),
            merkle_path: Some(bump(&t.0, 900_002).to_hex().unwrap()),
            header: Some(BlockHeader {
                height: 900_002,
                hash: "ab".repeat(32),
                merkle_root: t.0.clone(),
                ..Default::default()
            }),
            error: None,
            notes: vec![],
        };
        services = services.get_merkle_path_response(MockResponse::Success(path));
    }
    Arc::new(services.build())
}

/// The arguments that send a stored action.
fn send(t: &Tx, delayed: bool) -> StorageProcessActionArgs {
    StorageProcessActionArgs {
        is_new_tx: false,
        is_send_with: true,
        is_no_send: false,
        is_delayed: delayed,
        reference: None,
        txid: None,
        raw_tx: None,
        send_with: vec![t.0.clone()],
    }
}

fn abort(reference: &str) -> AbortActionArgs {
    AbortActionArgs {
        reference: reference.into(),
    }
}

/// A transaction on a proven parent, the parent's BEEF, and its receipt.
fn payment() -> (Tx, Vec<u8>, InternalizeActionArgs) {
    let parent = open(&"77".repeat(32), &[50_000]);
    let t = open(&parent.0, &[40_000]);
    let inputs = beef(&[(&parent, Some(900_001))], None);
    let args = receipt(beef(&[(&parent, Some(900_001))], Some(&t)), &t.0, 0);
    (t, inputs.clone().to_binary().unwrap(), args)
}

impl Fixture {
    async fn set_input_beef(&self, beef: &[u8]) {
        ::sqlx::query("UPDATE proven_tx_reqs SET input_beef = ?")
            .bind(beef)
            .execute(self.store.writer())
            .await
            .unwrap();
    }

    /// The word of `user`'s transaction of `t`.
    async fn users_word(&self, user: i64, t: &Tx) -> String {
        ::sqlx::query_scalar("SELECT status FROM transactions WHERE user_id = ? AND txid = ?")
            .bind(user)
            .bind(&t.0)
            .fetch_one(self.store.writer())
            .await
            .unwrap()
    }

    /// The broadcast record of `t`.
    async fn takes(&self, t: &Tx) -> Vec<(String, String)> {
        ::sqlx::query_as("SELECT provider, status FROM broadcast_seen WHERE txid = ?")
            .bind(&t.0)
            .fetch_all(self.store.writer())
            .await
            .unwrap()
    }

    /// One pass of the monitor's work, a day on.
    async fn monitor_pass(&self) {
        for table in ["proven_tx_reqs", "transactions"] {
            let sql = format!("UPDATE {table} SET updated_at = datetime('now', '-1 day')");
            ::sqlx::query(::sqlx::AssertSqlSafe(sql))
                .execute(self.store.writer())
                .await
                .unwrap();
        }
        let store = &self.store;
        store
            .send_waiting_transactions(Duration::ZERO)
            .await
            .unwrap();
        store.synchronize_transaction_statuses().await.unwrap();
        MonitorStorage::review_status(store).await.unwrap();
        store.un_fail().await.unwrap();
    }

    async fn proofs_open(&self) {
        self.store
            .set_max_acceptable_proof_height(900_090)
            .await
            .unwrap();
    }
}

fn accepted() -> Vec<(String, String)> {
    vec![("an-instance".into(), "accepted".into())]
}

// --- an abort reads its caller's row and the request ------------------------

/// B's transaction reads `word` with no take on the request's record: A gives
/// its own up, whatever B's reads, and B's and the request stay. With a take
/// on record, whoever's post it was, A's abort is refused.
#[tokio::test]
async fn an_abort_reads_the_callers_transaction_and_the_requests_record() {
    let mut wrong = Vec::new();
    for mine in ["nosend", "sending"] {
        for word in ["unproven", "completed", "sending"] {
            for taken in [false, true] {
                let f = Fixture::new().await;
                let t = raw(Some(&f.coin_a.0), 0x71, 5_000);
                let a = f.tx(f.a, &t, mine, "a-payment", true).await;
                let b = f.tx(f.b, &t, word, "b-payment", true).await;
                f.req(&t, "unsent", &[a, b], 1).await;
                if taken {
                    let take = f
                        .store
                        .record_broadcast_seen(&t.0, "an-instance", "accepted");
                    take.await.unwrap();
                }
                let of_b = f.of_b().await;
                let answer = f.store.abort_action(&f.auth_a(), abort("a-payment")).await;
                let now = (f.word(a).await, f.request(&t.0).await.0);
                let want = if taken { mine } else { "failed" };
                if answer.is_ok() == taken
                    || now != (want.into(), "unsent".into())
                    || f.of_b().await != of_b
                {
                    wrong.push(format!(
                        "{mine} beside {word}, taken {taken}: {answer:?}, {now:?}, B's {}",
                        f.word(b).await
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// What a store's record says of a txid beside its request's word.
const RECORDS: [&str; 5] = [
    "nothing",
    "a take",
    "a proof not checked",
    "a proof checked",
    "a post in the history",
];

/// Every word a request may read, and no request at all.
const REQUEST_WORDS: [&str; 18] = [
    "none",
    "pending",
    "inprogress",
    "completed",
    "failed",
    "notFound",
    "unsent",
    "sending",
    "unmined",
    "unknown",
    "callback",
    "unconfirmed",
    "unfail",
    "nosend",
    "invalid",
    "doubleSpend",
    "nonfinal",
    "unprocessed",
];

/// One store, A's action in every state of the request, B's transaction of
/// each txid beside it where `theirs` gives its word: what an abort answers A
/// in each, and what A's transaction reads after it.
async fn aborts_beside(theirs: Option<&str>) -> Vec<(String, String)> {
    let f = Fixture::new().await;
    let mut answers = Vec::new();
    for mine in ["nosend", "sending"] {
        for word in REQUEST_WORDS {
            for record in RECORDS {
                let n = u32::try_from(answers.len()).unwrap();
                let t = raw(Some(&format!("{:064x}", n + 1)), 0x71, 5_000);
                let reference = format!("a-{n}");
                let a = f.tx(f.a, &t, mine, &reference, true).await;
                if let Some(theirs) = theirs {
                    f.tx(f.b, &t, theirs, &format!("b-{n}"), true).await;
                }
                if word != "none" {
                    f.req(&t, word, &[a], 1).await;
                }
                let height = 800_000 + n;
                match record {
                    "a take" => {
                        let take = f
                            .store
                            .record_broadcast_seen(&t.0, "an-instance", "accepted");
                        take.await.unwrap();
                    }
                    "a proof not checked" | "a proof checked" => {
                        let proof = f.proven(&t, height).await;
                        let link = "UPDATE proven_tx_reqs SET proven_tx_id = ? WHERE txid = ?";
                        let link = ::sqlx::query(link).bind(proof).bind(&t.0);
                        link.execute(f.store.writer()).await.unwrap();
                        if record == "a proof checked" {
                            let check = "INSERT INTO proof_root_checks \
                                 (height, txid, merkle_root, checked_at) \
                                 VALUES (?1, ?2, ?2, CURRENT_TIMESTAMP)";
                            let check = ::sqlx::query(check).bind(height).bind(&t.0);
                            check.execute(f.store.writer()).await.unwrap();
                        }
                    }
                    "a post in the history" => {
                        let note = serde_json::json!({"notes": [{
                            "what": "processActionPost",
                            "words": [{"instance": "an-instance", "status": "success"}],
                        }]});
                        let write = "UPDATE proven_tx_reqs SET history = ? WHERE txid = ?";
                        let write = ::sqlx::query(write).bind(note.to_string()).bind(&t.0);
                        write.execute(f.store.writer()).await.unwrap();
                    }
                    _ => {}
                }
                let answer = f.store.abort_action(&f.auth_a(), abort(&reference)).await;
                let answer = match answer {
                    Ok(done) => format!("aborted {}", done.aborted),
                    Err(refused) => refused.to_string(),
                };
                let state = format!("{mine}, request {word}, {record}");
                answers.push((state, format!("{answer}; now {}", f.word(a).await)));
            }
        }
    }
    answers
}

/// An abort reads the caller's own transaction and the request's record, the
/// same in a store of one user and of two.
#[tokio::test]
async fn an_abort_answers_the_same_beside_another_users_transaction() {
    let alone = aborts_beside(None).await;
    let aborted = |(_, answer): &&(String, String)| answer.starts_with("aborted true");
    let given_up = alone.iter().filter(aborted).count();
    assert!(given_up > 0 && given_up < alone.len());
    // A post on the request's history is read whoever else holds the txid.
    for (state, answer) in &alone {
        if state.ends_with("in the history") && !state.contains("request none") {
            assert!(
                answer.contains("a recorded acceptance"),
                "{state}: {answer}"
            );
        }
    }
    for theirs in ["nosend", "sending", "unproven", "completed", "failed"] {
        let beside = aborts_beside(Some(theirs)).await;
        let wrong: Vec<_> = alone.iter().zip(&beside).filter(|(a, b)| a != b).collect();
        assert!(wrong.is_empty(), "beside {theirs}: {wrong:#?}");
    }
}

/// B's post succeeds and names no broadcaster: B's transaction reads
/// `unproven`, the request is one to send, and A can give its own up.
#[tokio::test]
async fn an_abort_beside_a_success_that_named_no_broadcaster() {
    let f = Fixture::new().await;
    let t = raw(Some(&f.coin_a.0), 0x71, 5_000);
    let a = f.tx(f.a, &t, "nosend", "a-payment", true).await;
    let b = f.tx(f.b, &t, "sending", "b-payment", true).await;
    f.req(&t, "unsent", &[a, b], 1).await;
    f.store.set_services(unreachable(&t, "unknown"));
    let (caller, success) = (f.auth_b(), BroadcastOutcome::Success);
    let heard = f
        .store
        .update_transaction_status_after_post(&caller, &t.0, &success, &[], None);
    heard.await.unwrap();
    assert_eq!(f.word(b).await, "unproven");
    assert_eq!(f.request(&t.0).await.0, "unsent");
    let gone = f.store.abort_action(&f.auth_a(), abort("a-payment")).await;
    assert!(gone.unwrap().aborted);
    assert_eq!(f.word(a).await, "failed");
    assert_eq!(f.word(b).await, "unproven");
    assert_eq!(f.request(&t.0).await.0, "unsent");
}

/// The `notify` a caller reads names the caller's transaction whichever case
/// its row holds the txid in, and still nobody else's.
#[tokio::test]
async fn a_request_names_the_callers_transaction_in_either_case() {
    let f = Fixture::new().await;
    let t = raw(Some(&f.coin_a.0), 0x71, 5_000);
    let a = f.tx(f.a, &t, "sending", "a-payment", true).await;
    let b = f.tx(f.b, &t, "sending", "b-payment", true).await;
    f.req(&t, "unsent", &[a, b], 1).await;
    ::sqlx::query("UPDATE transactions SET txid = upper(txid) WHERE transaction_id = ?")
        .bind(a)
        .execute(f.store.writer())
        .await
        .unwrap();
    for (auth, id) in [(f.auth_a(), a), (f.auth_b(), b)] {
        let args = FindProvenTxReqsArgs::default();
        let found = f.store.find_proven_tx_reqs(&auth, args).await.unwrap();
        let notify: Vec<_> = found
            .iter()
            .filter(|r| r.txid == t.0)
            .map(|r| r.notify.as_str())
            .collect();
        assert_eq!(notify, [format!("{{\"transactionIds\":[{id}]}}")]);
    }
}

// --- `unmined` is a take on record ------------------------------------------

/// A receipt merged into the caller's own `nosend` transaction that nobody
/// is known to have taken moves neither the transaction nor the request: the
/// other user can give its own up, or send it.
#[tokio::test]
async fn a_merged_receipt_with_no_take_leaves_the_request() {
    let mut wrong = Vec::new();
    for name in ROADS {
        for b_does in ["nothing", "abort", "send"] {
            let f = Fixture::with_tracker().await;
            let (t, inputs, args) = payment();
            let ours = f.tx(f.a, &t, "nosend", "a-kept", true).await;
            let theirs = f.tx(f.b, &t, "nosend", "b-kept", true).await;
            f.req(&t, "nosend", &[ours, theirs], 1).await;
            f.set_input_beef(&inputs).await;
            let services = unreachable(&t, "unknown");
            f.store.set_services(services.clone());
            let road = road(&f, name).await;
            let answer = road.storage.internalize_action(&road.auth, args).await;
            assert!(answer.unwrap().is_merge);
            let case = format!("{name}, B's {b_does}");
            let now = (
                f.word(ours).await,
                f.request(&t.0).await.0,
                f.takes(&t).await,
            );
            if now != ("nosend".into(), "nosend".into(), vec![]) {
                wrong.push(format!("{case}: after the receipt {now:?}"));
            }
            if services.call_count("post_beef") != 0 {
                wrong.push(format!("{case}: a merge posted"));
            }
            match b_does {
                "abort" => {
                    let answer = f.store.abort_action(&f.auth_b(), abort("b-kept")).await;
                    let now = (f.word(theirs).await, f.word(ours).await);
                    if answer.is_err() || now != ("failed".into(), "nosend".into()) {
                        wrong.push(format!("{case}: {answer:?} {now:?}"));
                    }
                }
                "send" => {
                    let services = taking(&t, false);
                    f.store.set_services(services.clone());
                    let sent = f.store.process_action(&f.auth_b(), send(&t, false)).await;
                    let sent = sent.unwrap().send_with_results.unwrap()[0].status.clone();
                    let now = (sent, f.request(&t.0).await.0, f.takes(&t).await);
                    let posts = services.call_count("post_beef");
                    if now != ("unproven".into(), "unmined".into(), accepted()) || posts != 1 {
                        wrong.push(format!("{case}: {now:?}, {posts} posts"));
                    }
                }
                _ => {}
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A receipt merged into the caller's `nosend` transaction that a status
/// source holds is a take: the caller's transaction is `unproven` and the
/// request `unmined`, the source on record; the other user's stays.
#[tokio::test]
async fn a_merged_receipt_the_network_holds_names_its_take() {
    for with_request in [true, false] {
        let f = Fixture::with_tracker().await;
        let (t, inputs, args) = payment();
        let ours = f.tx(f.a, &t, "nosend", "a-kept", true).await;
        let theirs = f.tx(f.b, &t, "nosend", "b-kept", true).await;
        if with_request {
            f.req(&t, "nosend", &[ours, theirs], 1).await;
            f.set_input_beef(&inputs).await;
        }
        let services = unreachable(&t, "known");
        f.store.set_services(services.clone());
        f.store.internalize_action(&f.auth_a(), args).await.unwrap();
        assert_eq!(services.call_count("post_beef"), 0);
        assert_eq!(f.word(ours).await, "unproven");
        assert_eq!(f.word(theirs).await, "nosend");
        assert_eq!(f.request(&t.0).await.0, "unmined");
        assert_eq!(f.takes(&t).await, [("chain".into(), "seen".into())]);
    }
}

/// A success of the caller's post that names no instance is the caller's
/// word: beside another user's transaction kept from sending the request is
/// sent, not `unmined`.
#[tokio::test]
async fn an_unnamed_success_beside_another_users_transaction_is_no_take() {
    for word in ["nosend", "invalid"] {
        let f = Fixture::with_tracker().await;
        let (t, inputs, _) = payment();
        let ours = f.tx(f.a, &t, "sending", "a-made", true).await;
        let theirs = f.tx(f.b, &t, "nosend", "b-kept", true).await;
        f.req(&t, word, &[ours, theirs], 1).await;
        f.set_input_beef(&inputs).await;
        f.store
            .update_transaction_status_after_broadcast(
                &f.auth_a(),
                &t.0,
                &BroadcastOutcome::Success,
            )
            .await
            .unwrap();
        assert_eq!(f.word(ours).await, "unproven");
        assert_eq!(f.request(&t.0).await.0, "unsent", "{word}");
        assert_eq!(f.word(theirs).await, "nosend");
        let services = taking(&t, false);
        f.store.set_services(services.clone());
        f.monitor_pass().await;
        assert_eq!(services.call_count("post_beef"), 1);
        assert_eq!(f.request(&t.0).await.0, "unmined");
        assert_eq!(f.takes(&t).await, accepted());
    }
}

// --- a taken request is never turned back -----------------------------------

/// The caller gives up X, and with it Y, built on X; Y was taken. Y's
/// request keeps the word of its take whatever the other user's transaction
/// of Y is, and once mined that user's follows.
#[tokio::test]
async fn a_taken_request_is_never_turned_back() {
    let mut wrong = Vec::new();
    for name in ROADS {
        for b_word in [None, Some("nosend"), Some("sending"), Some("failed")] {
            let f = Fixture::with_tracker().await;
            let x = open(&f.coin_a.0, &[50_000]);
            let y = open(&x.0, &[40_000]);
            let ours = f.tx(f.a, &x, "sending", "a-x", true).await;
            let ours_y = f.tx(f.a, &y, "sending", "a-y", true).await;
            f.out(f.a, ours, &x.0, 50_000, false, Some(ours_y)).await;
            let mut notify = vec![ours_y];
            if let Some(word) = b_word {
                notify.push(f.tx(f.b, &y, word, "b-y", true).await);
            }
            f.req(&x, "unsent", &[ours], 1).await;
            f.req(&y, "unsent", &notify, 1).await;
            f.store
                .update_transaction_status_after_post(
                    &f.auth_a(),
                    &y.0,
                    &BroadcastOutcome::Success,
                    &[took(&y.0)],
                    None,
                )
                .await
                .unwrap();
            assert_eq!(f.request(&y.0).await.0, "unmined");
            let road = road(&f, name).await;
            let gave_up = road.storage.abort_action(&road.auth, abort("a-x")).await;
            assert!(gave_up.unwrap().aborted);
            let case = format!("{name}, B {b_word:?}");
            let now = (f.request(&y.0).await.0, f.takes(&y).await);
            if now != ("unmined".into(), accepted()) {
                wrong.push(format!("{case}: Y's request {now:?}"));
            }
            f.proofs_open().await;
            f.store.set_services(taking(&y, true));
            f.monitor_pass().await;
            if b_word.is_some() && f.users_word(f.b, &y).await != "completed" {
                wrong.push(format!("{case}: B's Y {}", f.users_word(f.b, &y).await));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The caller signs, `noSend`, a transaction whose request was taken while
/// the other user's was given up: the request keeps the word of its take.
#[tokio::test]
async fn signing_leaves_a_taken_request() {
    for no_send in [true, false] {
        let f = Fixture::with_tracker().await;
        let (made, t, ours) = f.action_of_a().await;
        let theirs = f.tx(f.b, &t, "failed", "b-made", true).await;
        f.req(&t, "unmined", &[theirs], 1).await;
        f.store
            .record_broadcast_seen(&t.0, "an-instance", "accepted")
            .await
            .unwrap();
        f.process(&made.reference, &t, no_send, true).await.unwrap();
        let request = f.request(&t.0).await;
        assert_eq!(
            (request.0.as_str(), request.2),
            ("unmined", vec![theirs, ours])
        );
        let word = if no_send { "nosend" } else { "unproven" };
        assert_eq!(f.word(ours).await, word);
    }
}

/// A success that names no instance, all a storage client's wire carries. The
/// request of the one user who has the transaction is `unmined` on that user's
/// word, no take on record. Beside another user's payment that waits for the
/// request, a status source that holds the transaction is named, and with none
/// the request is still to be sent. Each way the monitor finds the proof.
#[tokio::test]
async fn a_success_with_no_name_asks_a_source_for_another_user_alone() {
    for (held, beside) in [(false, false), (true, false), (false, true), (true, true)] {
        let f = Fixture::with_tracker().await;
        let (t, inputs, _) = payment();
        let ours = f.tx(f.a, &t, "sending", "a-sent", true).await;
        let mut rows = vec![ours];
        if beside {
            rows.push(f.tx(f.b, &t, "sending", "b-received", false).await);
        }
        f.req(&t, "unsent", &rows, 1).await;
        f.set_input_beef(&inputs).await;
        f.store
            .set_services(unreachable(&t, if held { "known" } else { "unknown" }));
        let store = &f.store;
        store
            .update_transaction_status_after_broadcast(
                &f.auth_a(),
                &t.0,
                &BroadcastOutcome::Success,
            )
            .await
            .unwrap();
        assert_eq!(f.word(ours).await, "unproven");
        let word = if beside && !held { "unsent" } else { "unmined" };
        assert_eq!(f.request(&t.0).await.0, word, "{held} {beside}");
        assert_eq!(f.takes(&t).await.is_empty(), !(held && beside));
        f.proofs_open().await;
        f.store.set_services(taking(&t, true));
        f.monitor_pass().await;
        for row in rows {
            assert_eq!(f.word(row).await, "completed", "{held} {beside}");
        }
    }
}

/// The caller signs a transaction whose request stands: the record of what
/// is given to a broadcaster is of the caller's own BEEF, which the wallet
/// posts, also where the request was made with another or reads as sent.
#[tokio::test]
async fn a_signing_records_the_beef_it_posts() {
    // The same user's earlier action, then another user's sent transaction.
    for sent in [false, true] {
        let f = Fixture::with_tracker().await;
        let first = open(&"78".repeat(32), &[95_000]);
        let parent = open(&first.0, &[90_000]);
        for (t, reference) in [(&first, "first"), (&parent, "parent")] {
            f.tx(f.a, t, "nosend", reference, true).await;
        }
        // One input the action names covers it: the store gives no coin.
        let short = beef(&[(&parent, Some(900_001))], None);
        let long = beef(&[(&first, Some(900_000)), (&parent, None)], None);
        let (made, t, _) = action_naming(&f, &parent, short, &[0]).await;
        if sent {
            f.store
                .abort_action(&f.auth_a(), abort(&made.reference))
                .await
                .unwrap();
            let theirs = f.tx(f.b, &t, "unproven", "b-made", false).await;
            f.req(&t, "unmined", &[theirs], 1).await;
        } else {
            f.process(&made.reference, &t, false, true).await.unwrap();
        }
        let (made, again, _) = action_naming(&f, &parent, long, &[0]).await;
        assert_eq!(again.0, t.0);
        f.process(&made.reference, &t, false, false).await.unwrap();
        let recorded: Vec<String> =
            ::sqlx::query_scalar("SELECT DISTINCT txid FROM action_records WHERE posted = 1")
                .fetch_all(f.store.writer())
                .await
                .unwrap();
        for (name, txid) in [("first", &first.0), ("parent", &parent.0), ("own", &t.0)] {
            assert!(recorded.contains(txid), "{name}, sent {sent}: {recorded:?}");
        }
    }
}

// --- a held receipt is served -----------------------------------------------

/// A receipt nobody has taken yet makes the request one the monitor sends,
/// whatever word the other user's act left on it; the other user's
/// transaction stays as it is, and follows once it is mined.
#[tokio::test]
async fn a_held_receipt_is_sent_by_the_monitor() {
    let mut wrong = Vec::new();
    for name in ROADS {
        for (b_does, first) in [
            ("nothing", false),
            ("abort", false),
            ("abort", true),
            ("abort sending", true),
        ] {
            let f = Fixture::with_tracker().await;
            let (t, inputs, args) = payment();
            let sending = b_does == "abort sending";
            let (b_word, word) = if sending {
                ("sending", "unsent")
            } else {
                ("nosend", "nosend")
            };
            let theirs = f.tx(f.b, &t, b_word, "b-kept", true).await;
            f.req(&t, word, &[theirs], 1).await;
            f.set_input_beef(&inputs).await;
            f.store.set_services(unreachable(&t, "unknown"));
            let case = format!("{name}, B's {b_does}, first {first}");
            let auth_b = f.auth_b();
            let give_up = || f.store.abort_action(&auth_b, abort("b-kept"));
            if first {
                give_up().await.unwrap();
                assert_eq!(f.request(&t.0).await.0, "invalid");
            }
            let before = f.of_b().await;
            let road = road(&f, name).await;
            road.storage
                .internalize_action(&road.auth, args)
                .await
                .unwrap();
            if f.of_b().await != before {
                wrong.push(format!("{case}: the receipt moved B's rows"));
            }
            if b_does == "abort" && !first {
                give_up().await.unwrap();
            }
            let now = (f.users_word(f.a, &t).await, f.request(&t.0).await.0);
            if now != ("sending".into(), "unsent".into()) {
                wrong.push(format!("{case}: held {now:?}"));
            }
            f.proofs_open().await;
            let services = taking(&t, true);
            f.store.set_services(services.clone());
            f.monitor_pass().await;
            f.monitor_pass().await;
            let words = (
                f.users_word(f.a, &t).await,
                f.word(theirs).await,
                services.call_count("post_beef"),
            );
            if words != ("completed".into(), "completed".into(), 1) {
                wrong.push(format!("{case}: after the monitor {words:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A repeat of a held receipt serves it too: a store an earlier version left
/// with a request that asks nothing sends it from there on.
#[tokio::test]
async fn a_repeated_held_receipt_is_served() {
    for word in ["nosend", "invalid"] {
        let f = Fixture::with_tracker().await;
        let (t, inputs, args) = payment();
        f.store.set_services(unreachable(&t, "unknown"));
        let ours = f.store.internalize_action(&f.auth_a(), args.clone()).await;
        assert!(!ours.unwrap().is_merge);
        let theirs = f.tx(f.b, &t, "nosend", "b-kept", true).await;
        ::sqlx::query("UPDATE proven_tx_reqs SET status = ?")
            .bind(word)
            .execute(f.store.writer())
            .await
            .unwrap();
        f.set_input_beef(&inputs).await;
        f.store.internalize_action(&f.auth_a(), args).await.unwrap();
        assert_eq!(f.request(&t.0).await.0, "unsent", "{word}");
        assert_eq!(f.word(theirs).await, "nosend");
    }
}

// --- the receive door's take ------------------------------------------------

/// A receipt a broadcaster takes moves the caller's transaction alone. The
/// other user's follows by the monitor: at a status frame, else at the first
/// pass that finds the proof.
#[tokio::test]
async fn a_door_take_moves_the_callers_rows_alone() {
    let mut wrong = Vec::new();
    for name in ROADS {
        for b_word in ["nosend", "sending", "failed"] {
            for follows in ["frame", "proof"] {
                let f = Fixture::with_tracker().await;
                let (t, inputs, args) = payment();
                let theirs = f.tx(f.b, &t, b_word, "b-row", b_word != "sending").await;
                f.out(f.b, theirs, &t.0, 40_000, false, None).await;
                let word = match b_word {
                    "nosend" => "nosend",
                    "sending" => "unsent",
                    _ => "invalid",
                };
                f.req(&t, word, &[theirs], 1).await;
                f.set_input_beef(&inputs).await;
                f.store.set_services(taking(&t, false));
                let before = f.of_b().await;
                let road = road(&f, name).await;
                let answer = road.storage.internalize_action(&road.auth, args).await;
                assert!(answer.unwrap().send_with_results.is_none());
                let case = format!("{name}, B {b_word}, by the {follows}");
                let now = (
                    f.users_word(f.a, &t).await,
                    f.request(&t.0).await.0,
                    f.takes(&t).await,
                );
                if now != ("unproven".into(), "unmined".into(), accepted()) {
                    wrong.push(format!("{case}: {now:?}"));
                }
                if f.of_b().await != before {
                    wrong.push(format!("{case}: B's row {}", f.word(theirs).await));
                }
                // Known to the network, not mined: no pass moves B's.
                for _ in 0..3 {
                    f.monitor_pass().await;
                }
                if f.word(theirs).await != b_word {
                    wrong.push(format!("{case}: moved ahead of the evidence"));
                }
                let last = if follows == "frame" {
                    f.store
                        .mark_transaction_seen_on_network(&t.0)
                        .await
                        .unwrap();
                    "unproven"
                } else {
                    f.proofs_open().await;
                    f.store.set_services(taking(&t, true));
                    f.monitor_pass().await;
                    "completed"
                };
                if f.word(theirs).await != last {
                    wrong.push(format!("{case}: ends {}", f.word(theirs).await));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
