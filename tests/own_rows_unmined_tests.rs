//! `unmined` says a broadcaster took the transaction. The two writes of it
//! that hear no broadcaster, the adoption of a transaction with no request
//! and the removal of a refuted proof, name on the request's history what
//! they rest on; with nothing to rest on, the request is one to send.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/two_users.rs"]
mod two_users;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::transaction::MockChainTracker;
use bsv_rs::wallet::AbortActionArgs;
use bsv_wallet_toolbox_rs::services::mock::{MockResponse, MockWalletServices};
use bsv_wallet_toolbox_rs::services::{PostBeefResult, PostTxResultForTxid};
use bsv_wallet_toolbox_rs::storage::*;
use two_users::*;

impl Fixture {
    async fn write(&self, sql: &'static str, id: i64, txid: &str) {
        let query = ::sqlx::query(sql).bind(id).bind(txid);
        query.execute(self.store.writer()).await.unwrap();
    }

    /// The causes on the request's history: why, and the word it names.
    async fn causes(&self, txid: &str) -> Vec<String> {
        let history: String =
            ::sqlx::query_scalar("SELECT history FROM proven_tx_reqs WHERE txid = ?")
                .bind(txid)
                .fetch_one(self.store.writer())
                .await
                .unwrap();
        let history: serde_json::Value = serde_json::from_str(&history).unwrap();
        let notes = history["notes"].as_array().cloned().unwrap_or_default();
        let causes = notes.iter().filter(|n| n["what"] == "unminedOn");
        causes
            .map(|n| {
                let read = n["read"].as_str().map(|r| format!(" {r}"));
                format!("{}{}", n["why"].as_str().unwrap(), read.unwrap_or_default())
            })
            .collect()
    }

    /// A's transaction `t` reading `row`, linked to a proof of it, its
    /// request reading `request` (`none`: it has none).
    async fn linked(&self, t: &Tx, row: &str, outgoing: bool, request: &str) -> i64 {
        let id = self.tx(self.a, t, row, "a-payment", outgoing).await;
        let proof = self.proven(t, 900_001).await;
        let link = "UPDATE transactions SET proven_tx_id = ? WHERE txid = ?";
        self.write(link, proof, &t.0).await;
        if request != "none" {
            self.req(t, request, &[id], 0).await;
        }
        id
    }
}

struct Case {
    row: &'static str,
    outgoing: bool,
    request: &'static str,
    /// What the store holds beside them: a `checked` proof, a `take`.
    held: &'static str,
    /// The row's and the request's words after, and the cause.
    after: (&'static str, &'static str, &'static [&'static str]),
}

const fn case(
    row: &'static str,
    outgoing: bool,
    request: &'static str,
    held: &'static str,
    after: (&'static str, &'static str, &'static [&'static str]),
) -> Case {
    Case {
        row,
        outgoing,
        request,
        held,
        after,
    }
}

/// A proof goes: the request asks for another on what says the transaction
/// was taken. A transaction still to be sent, beside a proof this store never
/// checked, is still to be sent, and its user can give it up.
#[tokio::test]
async fn a_refuted_proof_leaves_an_unsent_transaction_to_send() {
    let cases = [
        case("sending", true, "unsent", "", ("sending", "unsent", &[])),
        case("sending", true, "sending", "", ("sending", "sending", &[])),
        case("sending", true, "none", "", ("sending", "unsent", &[])),
        case("sending", false, "unsent", "", ("sending", "unsent", &[])),
        case("nosend", true, "nosend", "", ("nosend", "nosend", &[])),
        case("nosend", true, "unsent", "", ("nosend", "nosend", &[])),
        case("nonfinal", true, "nosend", "", ("nonfinal", "nosend", &[])),
        case(
            "sending",
            true,
            "unsent",
            "checked",
            ("unproven", "unmined", &["provenOnce"]),
        ),
        case(
            "sending",
            false,
            "unsent",
            "checked",
            ("sending", "unmined", &["provenOnce"]),
        ),
        case(
            "sending",
            true,
            "unsent",
            "take",
            ("unproven", "unmined", &["takeOnRecord"]),
        ),
        case(
            "sending",
            true,
            "unmined",
            "",
            ("unproven", "unmined", &["requestRead unmined"]),
        ),
        case(
            "unproven",
            true,
            "unsent",
            "",
            ("unproven", "unmined", &["rowRead unproven"]),
        ),
        case(
            "completed",
            true,
            "completed",
            "",
            ("unproven", "unmined", &["rowRead completed"]),
        ),
        case(
            "completed",
            false,
            "none",
            "",
            ("unproven", "unmined", &["rowRead completed"]),
        ),
    ];
    let mut wrong = Vec::new();
    for c in cases {
        let f = Fixture::new().await;
        let t = raw(None, 0x71, 5_000);
        let id = f.linked(&t, c.row, c.outgoing, c.request).await;
        match c.held {
            "checked" => {
                let sql = "INSERT INTO proof_root_checks (height, txid, merkle_root, checked_at) \
                           VALUES (?1, ?2, ?2, CURRENT_TIMESTAMP)";
                f.write(sql, 900_001, &t.0).await;
            }
            "take" => {
                let taken = f
                    .store
                    .record_broadcast_seen(&t.0, "an-instance", "accepted");
                taken.await.unwrap();
            }
            _ => {}
        }
        assert!(MonitorStorage::demote_stale_proof(&f.store, &t.0)
            .await
            .unwrap());
        let words = (f.word(id).await, f.request(&t.0).await.0);
        let causes = f.causes(&t.0).await;
        let (row, request, why) = c.after;
        let name = format!(
            "{} (outgoing {}), request {}, {:?}",
            c.row, c.outgoing, c.request, c.held
        );
        if (words.0.as_str(), words.1.as_str()) != (row, request) || causes != why {
            wrong.push(format!("{name}: {words:?} {causes:?}"));
        }
        if !c.outgoing {
            continue;
        }
        let args = AbortActionArgs {
            reference: "a-payment".into(),
        };
        let answer = f.store.abort_action(&f.auth_a(), args).await;
        if answer.is_ok() != why.is_empty() {
            wrong.push(format!("{name}: the abort {answer:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A `noSend` transaction whose proof, never checked, is refuted is still its
/// user's to send.
#[tokio::test]
async fn a_kept_transaction_is_sent_after_a_refuted_proof() {
    let f = Fixture::new().await;
    let t = raw(Some(&f.coin_a.0), 0x71, 5_000);
    let id = f.linked(&t, "nosend", true, "nosend").await;
    ::sqlx::query("UPDATE proven_tx_reqs SET input_beef = X'0100'")
        .execute(f.store.writer())
        .await
        .unwrap();
    assert!(MonitorStorage::demote_stale_proof(&f.store, &t.0)
        .await
        .unwrap());
    let args = StorageProcessActionArgs {
        is_new_tx: false,
        is_send_with: true,
        is_no_send: false,
        is_delayed: true,
        reference: None,
        txid: None,
        raw_tx: None,
        send_with: vec![t.0.clone()],
    };
    let sent = f.store.process_action(&f.auth_a(), args).await.unwrap();
    assert_eq!(sent.send_with_results.unwrap()[0].status, "sending");
    assert_eq!(f.word(id).await, "sending");
    assert_eq!(f.request(&t.0).await.0, "unsent");
}

/// The monitor sends what the refuted proof left to send, and the request
/// reads `unmined` with the take on record.
#[tokio::test]
async fn the_monitor_sends_what_a_refuted_proof_left_to_send() {
    let f = Fixture::new().await;
    let t = raw(Some(&f.coin_a.0), 0x71, 5_000);
    let id = f.linked(&t, "sending", true, "unsent").await;
    assert!(MonitorStorage::demote_stale_proof(&f.store, &t.0)
        .await
        .unwrap());
    let took = PostBeefResult {
        name: "an-instance".into(),
        status: "success".into(),
        error: None,
        notes: vec![],
        txid_results: vec![PostTxResultForTxid {
            txid: t.0.clone(),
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
    };
    let services = MockWalletServices::builder()
        .post_beef_response(MockResponse::Success(vec![took]))
        .build();
    f.store.set_services(Arc::new(services));
    let sent = f.store.send_waiting_transactions(Duration::ZERO).await;
    sent.unwrap();
    assert_eq!(f.word(id).await, "unproven");
    assert_eq!(f.request(&t.0).await.0, "unmined");
    let take: (String, String) =
        ::sqlx::query_as("SELECT provider, status FROM broadcast_seen WHERE txid = ?")
            .bind(&t.0)
            .fetch_one(f.store.writer())
            .await
            .unwrap();
    assert_eq!(take, ("an-instance".into(), "accepted".into()));
}

/// The same by the monitor's status review, for a proof beside a request no
/// task asks, or beside none.
#[tokio::test]
async fn a_refuted_linked_proof_leaves_an_unsent_transaction_to_send() {
    let mut wrong = Vec::new();
    for (row, request, after, why) in [
        ("sending", "none", ("sending", "unsent"), None),
        (
            "unproven",
            "none",
            ("unproven", "unmined"),
            Some("rowRead unproven"),
        ),
        ("sending", "invalid", ("sending", "unsent"), None),
        (
            "completed",
            "invalid",
            ("unproven", "unmined"),
            Some("rowRead completed"),
        ),
    ] {
        let f = Fixture::new().await;
        let refuting = Arc::new(MockChainTracker::new(900_100));
        f.store.set_chain_tracker(refuting).await;
        let t = raw(None, 0x71, 5_000);
        let id = f.linked(&t, row, true, request).await;
        MonitorStorage::review_status(&f.store).await.unwrap();
        let words = (f.word(id).await, f.request(&t.0).await.0);
        let causes = f.causes(&t.0).await;
        if (words.0.as_str(), words.1.as_str()) != after
            || causes != why.into_iter().collect::<Vec<_>>()
        {
            wrong.push(format!("{row}, request {request}: {words:?} {causes:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A transaction with no request is adopted on its own word, which the
/// request names. One still to be sent, or kept, is not adopted.
#[tokio::test]
async fn an_adopted_transaction_names_the_word_it_read() {
    let f = Fixture::new().await;
    let mut held = Vec::new();
    for (tag, word) in [
        (0x71, "unproven"),
        (0x72, "completed"),
        (0x73, "sending"),
        (0x74, "nosend"),
    ] {
        let t = raw(None, tag, 5_000);
        f.tx(f.a, &t, word, word, true).await;
        held.push((t, word));
    }
    let adopted = f.store.adopt_unproven_transactions().await.unwrap();
    assert_eq!(adopted.reqs_created, 2);
    for (t, word) in &held[..2] {
        assert_eq!(f.request(&t.0).await.0, "unmined");
        assert_eq!(f.causes(&t.0).await, [format!("rowRead {word}")]);
    }
    let requests: i64 = ::sqlx::query_scalar("SELECT COUNT(*) FROM proven_tx_reqs")
        .fetch_one(f.store.writer())
        .await
        .unwrap();
    assert_eq!(requests, 2);
}

/// The door that refuses on the request's word says what it rests on: the
/// other user's transaction of a txid whose proof once stood.
#[tokio::test]
async fn a_refused_abort_names_the_requests_cause() {
    let f = Fixture::new().await;
    let t = raw(None, 0x71, 5_000);
    f.linked(&t, "sending", false, "unsent").await;
    f.tx(f.b, &t, "nosend", "b-kept", true).await;
    let sql = "INSERT INTO proof_root_checks (height, txid, merkle_root, checked_at) \
               VALUES (?1, ?2, ?2, CURRENT_TIMESTAMP)";
    f.write(sql, 900_001, &t.0).await;
    assert!(MonitorStorage::demote_stale_proof(&f.store, &t.0)
        .await
        .unwrap());
    let args = AbortActionArgs {
        reference: "b-kept".into(),
    };
    let refused = f.store.abort_action(&f.auth_b(), args).await.unwrap_err();
    let text = refused.to_string();
    assert!(text.contains("('unmined', provenOnce)"), "{text}");
}
