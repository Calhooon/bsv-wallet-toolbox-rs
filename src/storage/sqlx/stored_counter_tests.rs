//! A stored number at the end of its type, or past it: every pass and every
//! read goes on, a count ends where its field does, and a row that cannot be
//! read stops no call but one about it.

use std::time::Duration;

use bsv_rs::wallet::AbortActionArgs;

use super::proof_attempt_backstop_tests::{attempts_of, nobody_holds, seed_broadcast};
use super::reorg_tests::{open_gate, seed_user, storage};
use super::stored_rows::{attempts, one_more, one_more_attempt};
use super::StorageSqlx;
use crate::services::mock::{MockErrorKind, MockResponse, MockWalletServicesBuilder};
use crate::storage::{
    FindOutputsArgs, FindProvenTxReqsArgs, MonitorStorage, RequestSyncChunkArgs, SyncOffset,
    WalletStorageProvider, WalletStorageReader, WalletStorageSync, WalletStorageWriter,
};

const MOST: i64 = i32::MAX as i64;

async fn set(s: &StorageSqlx, change: &str) {
    sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE {change}")))
        .execute(s.writer())
        .await
        .unwrap();
}

fn asked_for(identity_key: &str) -> RequestSyncChunkArgs {
    let offset = |name: &&str| SyncOffset {
        name: name.to_string(),
        offset: 0,
    };
    RequestSyncChunkArgs {
        from_storage_identity_key: "1".repeat(64),
        to_storage_identity_key: "2".repeat(64),
        identity_key: identity_key.to_string(),
        since: None,
        max_rough_size: 10_000_000,
        max_items: 1000,
        offsets: ["transaction", "output", "provenTxReq"]
            .iter()
            .map(offset)
            .collect(),
    }
}

/// The count SQL adds and the count Rust adds are one count.
#[tokio::test]
async fn one_more_attempt_ends_where_its_field_does() {
    let s = storage().await;
    let sql = concat!(
        "UPDATE proven_tx_reqs SET ",
        one_more_attempt!(),
        " RETURNING attempts"
    );
    let b = seed_broadcast(&s, "c1", 0).await;
    for (stored, next) in [
        (i64::MIN, 1),
        (-1, 1),
        (0, 1),
        (5, 6),
        (MOST - 1, i32::MAX),
        (MOST, i32::MAX),
        (MOST + 1, i32::MAX),
        (i64::MAX, i32::MAX),
    ] {
        set(&s, &format!("proven_tx_reqs SET attempts = {stored}")).await;
        let row = sqlx::query_scalar::<_, i64>(sql);
        let counted = row.fetch_one(s.writer()).await.unwrap();
        assert_eq!((counted, one_more(stored)), (i64::from(next), next));
        assert!((0..=i32::MAX).contains(&attempts(stored)));
        assert_eq!(attempts_of(&s, &b.txid).await.1, i64::from(next));
    }
}

/// Every pass that counts an attempt, over a count at the end of its field and
/// one already past it, whatever the services answer; then the reads.
#[tokio::test]
async fn a_count_at_its_end_stops_no_pass_and_no_read() {
    for (stored, answers) in [
        (MOST, "nobody"),
        (MOST + 1, "nobody"),
        (i64::MAX, "nobody"),
        (-1, "nobody"),
        (MOST, "fault"),
        (MOST + 1, "fault"),
    ] {
        let s = storage().await;
        let b = seed_broadcast(&s, "c2", stored).await;
        nobody_holds(&s, &b.txid);
        if answers == "fault" {
            let mock = MockWalletServicesBuilder::default()
                .get_merkle_path_response(MockResponse::Error(
                    MockErrorKind::ServiceError,
                    "down".to_string(),
                ))
                .build();
            WalletStorageProvider::set_services(&s, std::sync::Arc::new(mock));
        }
        for pass in 1..=2u32 {
            open_gate(&s, 1000 + pass).await;
            s.ask_for_proof_next(&b.txid).await.unwrap();
            s.synchronize_transaction_statuses().await.unwrap();
            let held = attempts_of(&s, &b.txid).await.1;
            let most = if stored < 0 { i64::from(pass) } else { MOST };
            assert_eq!(held, most, "{stored} {answers} pass {pass}");
        }
        set(
            &s,
            "proven_tx_reqs SET status = 'unsent', updated_at = '2020-01-01T00:00:00Z'",
        )
        .await;
        s.send_waiting_transactions(Duration::ZERO).await.unwrap();
        s.un_fail().await.unwrap();
        MonitorStorage::review_status(&s).await.unwrap();
        let held = attempts_of(&s, &b.txid).await.1;
        assert!((0..=MOST).contains(&held), "{stored} {answers}: {held}");
        let read = s.find_proven_tx_reqs(FindProvenTxReqsArgs::default()).await;
        assert!(!read.unwrap().is_empty());
        let (_, auth) = seed_user(&s).await;
        let chunk = s
            .get_sync_chunk(asked_for(&auth.identity_key))
            .await
            .unwrap();
        assert!(chunk.proven_tx_reqs.is_some());
    }
}

/// An abort counts an attempt on the request it ends.
#[tokio::test]
async fn a_count_at_its_end_stops_no_abort() {
    for stored in [MOST, i64::MAX, -1] {
        let s = storage().await;
        let b = seed_broadcast(&s, "c3", stored).await;
        nobody_holds(&s, &b.txid);
        set(
            &s,
            &format!(
                "transactions SET status = 'sending' WHERE transaction_id = {}",
                b.transaction_id
            ),
        )
        .await;
        set(&s, "proven_tx_reqs SET status = 'unsent'").await;
        let (_, auth) = seed_user(&s).await;
        let reference = b.txid.clone();
        let said = s.abort_action(&auth, AbortActionArgs { reference }).await;
        assert!(said.unwrap().aborted, "{stored}");
        let (status, held) = attempts_of(&s, &b.txid).await;
        assert_eq!(status, "invalid");
        assert!((1..=MOST).contains(&held), "{stored}: {held}");
        s.find_proven_tx_reqs(FindProvenTxReqsArgs::default())
            .await
            .unwrap();
    }
}

/// A value its field cannot hold stops no call that is not about its row: an
/// output of no index is left out, and an action's version or lock time that is
/// none is one not set, by a copy and by the listing of actions both; so is
/// whether a request was notified, by a copy, and a listing leaves that request
/// out.
#[tokio::test]
async fn a_row_that_cannot_be_read_stops_no_call() {
    for (change, row) in [
        (
            "outputs SET vout = 4294967296 WHERE output_id = 2",
            "output 2",
        ),
        (
            "outputs SET vout = -2147483649 WHERE output_id = 2",
            "output 2",
        ),
        (
            "transactions SET version = 2147483648 WHERE transaction_id = 2",
            "transaction 2",
        ),
        (
            "transactions SET lock_time = 0.5 WHERE transaction_id = 2",
            "transaction 2",
        ),
        ("proven_tx_reqs SET notified = 0.5", "provenTxReq 1"),
    ] {
        let s = storage().await;
        seed_broadcast(&s, "c4", 0).await;
        let (user, auth) = seed_user(&s).await;
        set(&s, change).await;
        let copied = s.get_sync_chunk(asked_for(&auth.identity_key)).await;
        let sent = copied.unwrap_or_else(|e| panic!("{change}: {e}"));
        if row.starts_with("proven") {
            let sent = sent.proven_tx_reqs.unwrap();
            assert_eq!((sent.len(), sent[0].notified), (1, false), "{change}");
        } else {
            let outputs: Vec<_> = sent.outputs.unwrap().iter().map(|o| o.output_id).collect();
            assert_eq!(outputs.contains(&2), !row.starts_with("output"), "{change}");
            assert!(outputs.contains(&1), "{change}");
            let actions = sent.transactions.unwrap();
            let action = actions.iter().find(|t| t.transaction_id == 2).unwrap();
            assert_eq!((action.version, action.lock_time), (1, 0), "{change}");
        }
        let args = serde_json::json!({"labels": [], "includeOutputs": true, "includeInputs": true});
        let args = serde_json::from_value(args).unwrap();
        let listed = s.list_actions(&auth, args).await.map(|_| ());
        let reqs = s.find_proven_tx_reqs(FindProvenTxReqsArgs::default()).await;
        let outputs = s.find_outputs(
            &auth,
            FindOutputsArgs {
                user_id: Some(user),
                ..Default::default()
            },
        );
        // Every other call that reads the row answers too, whatever it says.
        outputs.await.unwrap_or_else(|e| panic!("{change}: {e}"));
        listed.unwrap_or_else(|e| panic!("{change}: {e}"));
        let reqs = reqs.unwrap_or_else(|e| panic!("{change}: {e}"));
        assert_eq!(reqs.is_empty(), row.starts_with("proven"), "{change}");
        let _ = s
            .abort_action(
                &auth,
                AbortActionArgs {
                    reference: "c4".repeat(32),
                },
            )
            .await;
        let _ = s.synchronize_transaction_statuses().await;
        let _ = s.send_waiting_transactions(Duration::ZERO).await;
        let _ = MonitorStorage::review_status(&s).await;
    }
}

/// A request dated at the end of time waits; the pass over the others goes on.
#[tokio::test]
async fn a_request_of_the_last_date_stops_no_pass() {
    for (date, status) in [
        ("+262142-12-31T23:59:59Z", "unsent"),
        ("9999-12-31T23:59:59Z", "unsent"),
        ("9999-12-31T23:59:59Z", "unmined"),
    ] {
        let s = storage().await;
        let b = seed_broadcast(&s, "c5", 0).await;
        nobody_holds(&s, &b.txid);
        set(
            &s,
            &format!("proven_tx_reqs SET status = '{status}', attempts = 1, updated_at = '{date}'"),
        )
        .await;
        s.send_waiting_transactions(Duration::ZERO).await.unwrap();
        s.synchronize_transaction_statuses().await.unwrap();
    }
}
