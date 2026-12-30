//! The create door and what this wallet does not judge of a confiscation
//! transaction: an unproven parent the caller brings is refused as at the
//! receive door, nothing written, on both read paths.

use super::*;
use crate::storage::sqlx::held_receipts::note_confiscation_on;
use crate::storage::sqlx::internalize_action::a8_beef_bytes_tests::Path;
use bsv_rs::script::NotJudgedCause;

/// The first output script of the form.
const FORM: &str = "006a04636674780101";
const TIP: u32 = HEIGHT + 2_000;

/// A transaction that spends `coin` with an empty script, its outputs
/// `first` (no value) and an `OP_TRUE` coin of `value`.
fn two_outputs(coin: (&str, u32), unlock: &str, first: &str, value: u64) -> Transaction {
    let mut tx = spend(coin.0, unlock, value, "51");
    tx.inputs_mut()[0].source_output_index = coin.1;
    let marker = TransactionOutput::new(0, LockingScript::from_hex(first).unwrap());
    tx.outputs_mut().insert(0, marker);
    tx
}

/// What the create door answers for a caller's coin of an unproven parent
/// `first`, over a grandparent `maker` proven `depth` blocks below the next
/// one, the store holding the parent as a received payment (`held`, its proof
/// taken back) or not; and the rows written.
async fn created(
    maker: &str,
    first: &str,
    depth: u32,
    held: bool,
    read_once: bool,
) -> (crate::Result<()>, i64) {
    let _path = Path::choose(read_once);
    let (storage, user_id) = store().await;
    let grandparent = two_outputs((&"11".repeat(32), 0), "00", maker, 10_000);
    let parent = two_outputs((&grandparent.id(), 1), "", first, 9_000);
    let height = TIP + 1 - depth;
    let bump = MerklePath::from_coinbase_txid(grandparent.txid(), height);
    let mut tracker = MockChainTracker::new(TIP);
    tracker.add_root(height, bump.compute_root(None).unwrap().to_string());
    let mut beef = Beef::new();
    let index = beef.merge_bump(bump);
    beef.merge_raw_tx(grandparent.to_binary(), Some(index))
        .unwrap();
    beef.merge_raw_tx(parent.to_binary(), None).unwrap();
    if held {
        internalized(&storage, user_id, &parent, &mut beef).await;
        let mut conn = storage.writer().acquire().await.unwrap();
        if first == FORM {
            note_confiscation_on(&mut conn, &parent.id()).await.unwrap();
        }
    }
    let args = serde_json::from_value(json!({
        "description": "a caller's parent",
        "inputBEEF": beef.to_binary().unwrap(),
        "inputs": [{ "outpoint": format!("{}.1", parent.id()),
            "inputDescription": "the caller's coin", "unlockingScriptLength": 1 }],
        "outputs": [{ "lockingScript": "51", "satoshis": 1_000,
            "outputDescription": "the recipient" }],
    }))
    .unwrap();
    let created = create_action_internal(&storage, Some(&tracker), user_id, args).await;
    let rows: i64 = sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM transactions) + (SELECT COUNT(*) FROM outputs) \
              + (SELECT COUNT(*) FROM proven_tx_reqs)",
    )
    .fetch_one(storage.pool())
    .await
    .unwrap();
    (created.map(|_| ()), rows - 2 * i64::from(held))
}

#[tokio::test]
async fn a_callers_parent_not_judged_is_refused_and_nothing_is_written() {
    for read_once in [true, false] {
        for (maker, first, depth, held, judged) in [
            ("51", FORM, 6, false, false),
            ("51", FORM, 6, true, false),
            (FORM, "51", 999, false, false),
            (FORM, "51", 1_000, false, true),
            ("51", "51", 6, false, true),
            ("51", "51", 6, true, true),
        ] {
            let case =
                format!("{maker} then {first} at {depth}, held {held}, read_once {read_once}");
            let (answer, rows) = created(maker, first, depth, held, read_once).await;
            println!("CELL create {case}: {answer:?}");
            if judged {
                answer.expect(&case);
                continue;
            }
            assert!(
                matches!(
                    answer,
                    Err(Error::SpendRefused {
                        input: Some(0),
                        why: SpendRefusal::NotJudged {
                            input: 0,
                            cause: NotJudgedCause::Confiscation
                        },
                        ..
                    })
                ),
                "{case}: {answer:?}"
            );
            assert_eq!(rows, 0, "{case}");
        }
    }
}
