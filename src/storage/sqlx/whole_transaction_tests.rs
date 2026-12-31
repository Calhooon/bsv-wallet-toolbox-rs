//! Bytes that are not one whole transaction: `processAction` refuses them
//! before it looks anything up, the send-waiting pass ends their request and
//! goes on to the next one, and `createAction` answers an error for the
//! chain they are in.

use super::*;
use crate::monitor::tasks::{MonitorTask, SendWaitingTask};
use crate::services::mock::success_post_beef_result;
use crate::storage::{AuthId, StorageProcessActionArgs};

/// Bytes with a number past what is there, or with too few or too many.
fn not_transactions() -> Vec<(&'static str, Vec<u8>)> {
    let input = [vec![7u8; 36], vec![0], vec![0xff; 4]].concat();
    let version = [1u8, 0, 0, 0];
    let most = vec![0xffu8; 9]; // 2^64-1
    let wrapping = [vec![0xffu8], (u64::MAX - 63).to_le_bytes().to_vec()].concat();
    let value = vec![0u8; 8];
    let whole = child_spending(COINBASE_TXID);
    vec![
        ("an input count of 2^64-1", [&version[..], &most].concat()),
        (
            "an input count of 2^32-1",
            [&version[..], &[0xfe, 0xff, 0xff, 0xff, 0xff]].concat(),
        ),
        (
            "an input script of 2^64-1",
            [&version[..], &[1], &[7; 36], &most, &[0; 40]].concat(),
        ),
        (
            "an input script that wraps the next input's place",
            [&version[..], &[2], &[7; 36], &wrapping, &[0; 60]].concat(),
        ),
        (
            "an output count of 2^64-1",
            [&version[..], &[1], &input, &most].concat(),
        ),
        (
            "an output script of 2^64-1",
            [&version[..], &[1], &input, &[1], &value, &most, &[0; 20]].concat(),
        ),
        ("no lock time", whole[..whole.len() - 4].to_vec()),
        ("a byte after it", [&whole[..], &[0]].concat()),
        ("three bytes", vec![1, 2, 3]),
    ]
}

fn process(raw_tx: Vec<u8>, reference: &str) -> StorageProcessActionArgs {
    StorageProcessActionArgs {
        is_new_tx: true,
        is_send_with: false,
        is_no_send: true,
        is_delayed: false,
        reference: Some(reference.to_string()),
        txid: Some(txid_of(&raw_tx)),
        raw_tx: Some(raw_tx),
        send_with: vec![],
    }
}

/// The refusal is the bytes', whether or not the action is there: nothing
/// was looked up first, and the open action is as it was.
#[tokio::test]
async fn process_action_takes_only_one_whole_transaction() {
    let s = storage().await;
    let l = seed(&s, None).await;
    let (_, auth): (i64, AuthId) = seed_user(&s).await;
    sqlx::query("UPDATE transactions SET status = 'unsigned', reference = 'open', input_beef = x'00', txid = NULL WHERE transaction_id = ?")
        .bind(l.p_id)
        .execute(s.writer())
        .await
        .unwrap();
    for (what, raw) in not_transactions() {
        for reference in ["open", "no such action"] {
            let refused = s
                .process_action(&auth, process(raw.clone(), reference))
                .await;
            match refused {
                Err(Error::TransactionRefused(why)) => assert!(
                    why.starts_with("raw_tx is not one whole transaction: "),
                    "{what}: {why}"
                ),
                other => panic!("{what}: expected the transaction refused, got {other:?}"),
            }
        }
        let status: String =
            sqlx::query_scalar("SELECT status FROM transactions WHERE transaction_id = ?")
                .bind(l.p_id)
                .fetch_one(s.pool())
                .await
                .unwrap();
        assert_eq!(status, "unsigned", "{what}");
    }

    // One whole transaction is processed, its change's script read from it.
    let raw = child_spending(COINBASE_TXID);
    let txid = txid_of(&raw);
    s.process_action(&auth, process(raw, "open")).await.unwrap();
    assert_eq!(words(&s, &txid).await.0, "nosend");
}

/// Writes `raw` over the stored bytes of P: its request's and its row's.
async fn damage(s: &StorageSqlx, l: &Lineage, raw: &[u8]) {
    for table in ["proven_tx_reqs", "transactions"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} SET raw_tx = ? WHERE txid = ?"
        )))
        .bind(raw)
        .bind(&l.p)
        .execute(s.writer())
        .await
        .unwrap();
    }
}

/// A second request, after P's, whose bytes are whole.
async fn another(s: &StorageSqlx, l: &Lineage) -> String {
    let raw = competitor_spending(COINBASE_TXID);
    let txid = txid_of(&raw);
    insert_tx(s, l.user_id, &txid, "sending", &raw).await;
    let mut beef = Beef::new();
    beef.merge_raw_tx(hex::decode(COINBASE_HEX).unwrap(), None)
        .unwrap();
    insert_req(s, &txid, "unsent", &raw, &mut beef).await;
    txid
}

fn takes(txids: &[&str]) -> MockWalletServicesBuilder {
    MockWalletServicesBuilder::default().post_beef_response(MockResponse::Success(vec![
        success_post_beef_result("ARC", txids),
    ]))
}

fn posts(mock: &MockWalletServices) -> usize {
    mock.call_count("post_beef")
}

#[tokio::test]
async fn a_request_whose_bytes_are_no_transaction_ends_and_the_next_one_is_sent() {
    for (what, raw) in not_transactions() {
        let s = Arc::new(storage().await);
        let l = seed(&s, None).await;
        damage(&s, &l, &raw).await;
        let next = another(&s, &l).await;
        let mock = set(
            &s,
            takes(&[&next]).get_status_for_txids_response(status_source(&l.p, "unknown")),
        );
        let task = SendWaitingTask::new(s.clone(), mock.clone());

        let told = task.run().await.unwrap();
        assert_eq!(told.errors.len(), 1, "{what}: {:?}", told.errors);
        assert_eq!(
            told.errors[0],
            format!(
                "{}: the stored bytes are not a transaction; not sent again",
                l.p
            ),
        );
        // By the rule of a transaction that never reached the network: ended,
        // its change dead, its input still locked by it.
        assert_eq!(
            words(&s, &l.p).await,
            ("failed".into(), "invalid".into()),
            "{what}"
        );
        assert!(!output(&s, l.p0).await.0, "{what}");
        assert_eq!(output(&s, l.c).await, (false, Some(l.p_id)), "{what}");
        assert_eq!(
            words(&s, &next).await,
            ("unproven".into(), "unmined".into()),
            "{what}"
        );
        assert_eq!(posts(&mock), 1, "{what}");

        let again = task.run().await.unwrap();
        assert!(again.errors.is_empty(), "{what}: {:?}", again.errors);
        assert_eq!(posts(&mock), 1, "{what}");
    }
}

/// The request's copy is damaged and the transaction's row holds the bytes
/// that hash to the txid: those are sent.
#[tokio::test]
async fn another_stored_copy_that_hashes_to_the_txid_is_sent_in_place_of_damaged_bytes() {
    let s = storage().await;
    let l = seed(&s, None).await;
    damage(&s, &l, &[1, 2, 3]).await;
    sqlx::query("UPDATE transactions SET raw_tx = ? WHERE txid = ?")
        .bind(child_spending(COINBASE_TXID))
        .bind(&l.p)
        .execute(s.writer())
        .await
        .unwrap();
    let mock = set(&s, takes(&[&l.p]));
    s.send_waiting_transactions(std::time::Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(posts(&mock), 1);
    assert_eq!(words(&s, &l.p).await, ("unproven".into(), "unmined".into()));
}

/// The network holds the transaction whose stored bytes are damaged: it is
/// promoted. No status source to ask: nothing ends, and it is told.
#[tokio::test]
async fn a_damaged_request_ends_only_when_a_status_source_does_not_know_it() {
    let s = storage().await;
    let l = seed(&s, None).await;
    damage(&s, &l, &[1, 2, 3]).await;
    set(
        &s,
        MockWalletServicesBuilder::default().get_status_for_txids_response(MockResponse::Error(
            crate::services::mock::MockErrorKind::NetworkError,
            "down".to_string(),
        )),
    );
    let told = s
        .send_waiting_transactions(std::time::Duration::ZERO)
        .await
        .unwrap()
        .unwrap();
    assert!(told.log.unwrap().contains("ask again"));
    assert_eq!(words(&s, &l.p).await, ("sending".into(), "unsent".into()));

    // Nothing was posted: no offer is counted, and it waits an hour.
    let posts: i64 = sqlx::query_scalar(
        "SELECT history ->> '$.offers.posts' FROM proven_tx_reqs WHERE txid = ?",
    )
    .bind(&l.p)
    .fetch_one(s.pool())
    .await
    .unwrap();
    assert_eq!(posts, 0);
    let pass = s.send_waiting_transactions(std::time::Duration::ZERO);
    assert!(pass.await.unwrap().is_none(), "not before its wait");
    sqlx::query("UPDATE proven_tx_reqs SET history = json_set(history, '$.offers.lastAt', ?)")
        .bind((chrono::Utc::now() - chrono::Duration::minutes(60)).to_rfc3339())
        .execute(s.writer())
        .await
        .unwrap();
    set(
        &s,
        MockWalletServicesBuilder::default()
            .get_status_for_txids_response(status_source(&l.p, "known")),
    );
    s.send_waiting_transactions(std::time::Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(words(&s, &l.p).await, ("unproven".into(), "unmined".into()));
}

/// The walk over the ancestors of a coin comes to P, whose stored bytes are
/// damaged, and so not stored: an error that names P, nothing written, and a coin of another
/// chain is spent as before.
#[tokio::test]
async fn create_action_answers_an_error_for_a_chain_with_damaged_bytes_and_goes_on() {
    for (what, raw) in not_transactions() {
        let s = storage().await;
        let l = seed(&s, Some("unproven")).await;
        prove_coinbase(&s).await;
        let (d, d_id, _) = l.d.clone().unwrap();
        damage(&s, &l, &raw).await;
        sqlx::query("UPDATE proven_tx_reqs SET input_beef = NULL")
            .execute(s.writer())
            .await
            .unwrap();
        insert_pot(&s, &l, d_id, &d, 1).await;
        let coinbase_id: i64 =
            sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE txid = ?")
                .bind(COINBASE_TXID)
                .fetch_one(s.pool())
                .await
                .unwrap();
        insert_pot(&s, &l, coinbase_id, COINBASE_TXID, 1).await;
        set(&s, MockWalletServicesBuilder::default());
        let (_, auth) = seed_user(&s).await;

        let refused = WalletStorageWriter::create_action(&s, &auth, spend_args(&d, 1)).await;
        match refused {
            Err(Error::ValidationError(why)) => assert!(
                why.contains(&format!(
                    "ancestor(s) not stored, and createAction fetches none: [{}]",
                    l.p
                )),
                "{what}: {why}"
            ),
            other => panic!("{what}: expected P not stored, got {other:?}"),
        }
        assert_eq!(action_rows(&s).await, 0, "{what}");

        WalletStorageWriter::create_action(&s, &auth, spend_args(COINBASE_TXID, 1))
            .await
            .unwrap_or_else(|e| panic!("{what}: another chain's coin: {e}"));
    }
}
