//! Bytes that are not one whole transaction: `processAction` refuses them
//! before it looks anything up.

use super::*;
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
                Err(Error::ValidationError(why)) => assert!(
                    why.starts_with("raw_tx is not one whole transaction: "),
                    "{what}: {why}"
                ),
                other => panic!("{what}: expected a validation error, got {other:?}"),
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
