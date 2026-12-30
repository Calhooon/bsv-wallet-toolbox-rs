//! Two unproven spenders of one coin, where the store holds one of them or
//! both: the create door refuses an action that names a coin of each, in every
//! order of the caller's bundle, nothing written; one that names neither is
//! made over one of them, or is short of funds;
//! a post of two such stored actions goes out and each reads what the
//! broadcaster says of it.

use super::*;
use crate::services::mock::MockResponse;
use crate::services::PostBeefResult;
use crate::storage::sqlx::internalize_action::a8_beef_bytes_tests::Path;

/// Two spends of the coin `coins` names for each: one coin, or two.
fn rivals(one_coin: bool) -> ([Transaction; 2], Beef, MockChainTracker) {
    let mut maker = spend(&"11".repeat(32), "00", 10_000, "51");
    let second = maker.outputs()[0].clone();
    maker.outputs_mut().push(second);
    let ours = spend(&maker.id(), "", 9_000, "51");
    let mut theirs = spend(&maker.id(), "", 8_999, "51");
    theirs.inputs_mut()[0].source_output_index = u32::from(!one_coin);
    let bump = MerklePath::from_coinbase_txid(maker.txid(), HEIGHT);
    let mut tracker = MockChainTracker::new(HEIGHT + 6);
    tracker.add_root(HEIGHT, bump.compute_root(None).unwrap().to_string());
    let mut beef = Beef::new();
    let index = beef.merge_bump(bump);
    beef.merge_raw_tx(maker.to_binary(), Some(index)).unwrap();
    ([ours, theirs], beef, tracker)
}

/// `tx` held by the store as a received unproven payment a node holds.
async fn hold(storage: &StorageSqlx, user_id: i64, tx: &Transaction, proof: &Beef) {
    internalized(storage, user_id, tx, &mut proof.clone()).await;
    sqlx::query("UPDATE transactions SET reference = txid")
        .execute(storage.writer())
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO outputs (user_id, transaction_id, vout, satoshis, locking_script, txid, \
         type, spendable, change, provided_by, purpose, output_description, created_at, \
         updated_at) SELECT user_id, transaction_id, 0, 8000, x'51', txid, 'custom', 1, 0, \
         'you', '', 'a coin', created_at, updated_at FROM transactions WHERE txid = ?",
    )
    .bind(tx.id())
    .execute(storage.writer())
    .await
    .unwrap();
    // A node holds it and its parents are proven: its coin can be spent.
    storage
        .record_broadcast_seen(&tx.id(), "arc", "seen")
        .await
        .unwrap();
    sqlx::query(
        "INSERT OR REPLACE INTO action_records (transaction_id, over_unproven) \
         SELECT transaction_id, 0 FROM transactions",
    )
    .execute(storage.writer())
    .await
    .unwrap();
}

async fn rows(storage: &StorageSqlx) -> i64 {
    sqlx::query_scalar(
        "SELECT (SELECT COUNT(*) FROM transactions) + (SELECT COUNT(*) FROM outputs) \
              + (SELECT COUNT(*) FROM proven_tx_reqs)",
    )
    .fetch_one(storage.pool())
    .await
    .unwrap()
}

/// An action that spends a coin of each of the two, those of `held` in the
/// store beforehand, the caller's BEEF carrying them in `order` or not there:
/// the answer, and the rows it wrote.
async fn spent_together(
    one_coin: bool,
    held: &[usize],
    order: Option<[usize; 2]>,
    read_once: bool,
) -> (crate::Result<()>, i64) {
    let _path = Path::choose(read_once);
    let (storage, user_id) = store().await;
    let (two, proof, tracker) = rivals(one_coin);
    for at in held {
        hold(&storage, user_id, &two[*at], &proof).await;
    }
    let before = rows(&storage).await;
    let input = |tx: &Transaction| {
        json!({ "outpoint": format!("{}.0", tx.id()),
            "inputDescription": "a coin", "unlockingScriptLength": 1 })
    };
    let mut args = json!({
        "description": "a payment of both",
        "inputs": [input(&two[0]), input(&two[1])],
        "outputs": [{ "lockingScript": "51", "satoshis": 1_000,
            "outputDescription": "the recipient" }],
    });
    if let Some(order) = order {
        let mut beef = proof.clone();
        for at in order {
            beef.merge_raw_tx(two[at].to_binary(), None).unwrap();
        }
        args["inputBEEF"] = json!(beef.to_binary().unwrap());
    }
    let args = serde_json::from_value(args).unwrap();
    let created = create_action_internal(&storage, Some(&tracker), user_id, args).await;
    let wrote = rows(&storage).await - before;
    (created.map(|_| ()), wrote)
}

/// The call names a coin of each of the two: no pick can go around what it
/// names, so it is refused, by the caller's bundle in every order and with no
/// bundle over a store that holds both.
#[tokio::test]
async fn an_action_that_names_two_spenders_of_one_coin_is_refused_whoever_holds_them() {
    let caller = [Some([0, 1]), Some([1, 0])];
    let mut taken = Vec::new();
    for read_once in [true, false] {
        for held in [&[][..], &[0], &[1], &[0, 1]] {
            let stored = (held.len() == 2).then_some(None);
            for order in caller.into_iter().chain(stored) {
                let case = format!("held {held:?}, carried {order:?}, read once {read_once}");
                let (answer, wrote) = spent_together(true, held, order, read_once).await;
                println!("CELL {case}: {answer:?}, {wrote} rows");
                let refused = matches!(
                    &answer,
                    Err(Error::SpendRefused {
                        why: SpendRefusal::OutputNotAvailable { vout: 0 },
                        ..
                    })
                );
                if !refused || wrote != 0 {
                    taken.push(case);
                }
                let case = "two coins";
                let (answer, _) = spent_together(false, held, order, read_once).await;
                answer.expect(case);
            }
        }
    }
    assert!(taken.is_empty(), "{taken:#?}");
}

/// The store holds both, each with a coin of the wallet's change, and the call
/// names neither and brings no bundle: what one of them covers is made over
/// one, and what only the two would cover is a shortfall of what can be spent
/// together, nothing written.
#[tokio::test]
async fn an_action_that_names_neither_of_two_stored_spenders_is_made_over_one() {
    for (one_coin, satoshis) in [(true, 1_000), (true, 10_000), (false, 10_000)] {
        let (storage, user_id) = store().await;
        let (two, proof, tracker) = rivals(one_coin);
        for tx in &two {
            hold(&storage, user_id, tx, &proof).await;
        }
        let basket = storage.find_or_create_default_basket(user_id).await;
        sqlx::query(
            "UPDATE outputs SET type = 'P2PKH', change = 1, provided_by = 'storage', \
             purpose = 'receive', derivation_prefix = 'cA==', derivation_suffix = 'cw==', \
             basket_id = ?",
        )
        .bind(basket.unwrap().basket_id)
        .execute(storage.writer())
        .await
        .unwrap();
        sqlx::query(
            "INSERT OR REPLACE INTO broadcast_seen (txid, provider, status, seen_at) \
             SELECT txid, 'a node', 'seen', CURRENT_TIMESTAMP FROM transactions",
        )
        .execute(storage.writer())
        .await
        .unwrap();
        let before = rows(&storage).await;
        let args = json!({
            "description": "a plain payment",
            "outputs": [{ "lockingScript": "51", "satoshis": satoshis,
                "outputDescription": "the recipient" }],
        });
        let args = serde_json::from_value(args).unwrap();
        let made = create_action_internal(&storage, Some(&tracker), user_id, args).await;
        let wrote = rows(&storage).await - before;
        let case = format!("one coin {one_coin}, {satoshis}: {wrote} rows");
        match made {
            Ok(made) => {
                assert!(satoshis == 1_000 || !one_coin, "{case}");
                assert_eq!(made.inputs.len(), if one_coin { 1 } else { 2 }, "{case}");
                assert_eq!(made.inputs[0].source_txid, two[0].id(), "the older");
            }
            Err(Error::InsufficientFunds { available, .. }) => {
                assert!(one_coin && satoshis == 10_000, "{case}");
                assert_eq!((available, wrote), (8_000, 0), "{case}");
            }
            Err(other) => panic!("{case}: {other:?}"),
        }
    }
}

/// The coin's maker in the caller's BEEF as a proven txid with no bytes: the
/// coin is the same pair of txid and output, and the bundle is refused.
#[tokio::test]
async fn two_spenders_of_a_coin_whose_maker_is_a_txid_alone_are_refused() {
    for read_once in [true, false] {
        let _path = Path::choose(read_once);
        for one_coin in [true, false] {
            let (storage, user_id) = store().await;
            let (two, proof, tracker) = rivals(one_coin);
            for tx in &two {
                hold(&storage, user_id, tx, &proof).await;
            }
            // Their stored ancestry is not there to bring the maker's bytes.
            sqlx::query("UPDATE proven_tx_reqs SET input_beef = NULL")
                .execute(storage.writer())
                .await
                .unwrap();
            let mut caller = Beef::new();
            caller.merge_bump(proof.bumps()[0].clone());
            caller.merge_txid_only(proof.txs()[0].txid());
            let before = rows(&storage).await;
            let input = |tx: &Transaction| {
                json!({ "outpoint": format!("{}.0", tx.id()),
                    "inputDescription": "a coin", "unlockingScriptLength": 1 })
            };
            let args = json!({
                "description": "a payment of both",
                "inputs": [input(&two[0]), input(&two[1])],
                "inputBEEF": caller.to_binary().unwrap(),
                "outputs": [{ "lockingScript": "51", "satoshis": 1_000,
                    "outputDescription": "the recipient" }],
            });
            let args = serde_json::from_value(args).unwrap();
            let made = create_action_internal(&storage, Some(&tracker), user_id, args).await;
            let (made, wrote) = (made.map(|_| ()), rows(&storage).await - before);
            println!("CELL one coin {one_coin}, read once {read_once}: {made:?}, {wrote} rows");
            if one_coin {
                let why = SpendRefusal::OutputNotAvailable { vout: 0 };
                let refused = matches!(&made, Err(Error::SpendRefused { why: w, .. }) if *w == why);
                assert!(refused && wrote == 0, "{made:?}, {wrote} rows");
            } else {
                made.expect("two coins");
            }
        }
    }
}

/// Two stored actions over one coin, sent together: one post, and each row
/// reads the broadcaster's word of it. The post itself decides nothing.
#[tokio::test]
async fn a_post_of_two_spenders_of_one_coin_follows_the_broadcasters_word() {
    let (storage, user_id) = store().await;
    let (two, mut proof, tracker) = rivals(true);
    let word = |tx: &Transaction, taken: bool| {
        json!({ "txid": tx.id(), "status": if taken { "success" } else { "error" },
            "double_spend": !taken })
    };
    let answer: PostBeefResult = serde_json::from_value(json!({
        "name": "a broadcaster", "status": "success",
        "txid_results": [word(&two[0], true), word(&two[1], false)],
    }))
    .unwrap();
    let services = MockWalletServices::builder()
        .post_beef_response(MockResponse::Success(vec![answer]))
        .build();
    let services = Arc::new(services);
    storage.set_services(services.clone());
    storage.set_chain_tracker(Arc::new(tracker)).await;
    for tx in &two {
        stored_nosend(&storage, user_id, tx, &mut proof).await;
        sqlx::query("UPDATE transactions SET reference = txid")
            .execute(storage.writer())
            .await
            .unwrap();
    }
    let args = json!({ "isNewTx": false, "isSendWith": true, "isNoSend": false,
        "isDelayed": false, "sendWith": [two[0].id(), two[1].id()] });
    let sent = process_action_internal(&storage, user_id, serde_json::from_value(args).unwrap())
        .await
        .unwrap();
    println!(
        "{:?} {:?}",
        sent.send_with_results, sent.not_delayed_results
    );
    assert_eq!(services.call_count("post_beef"), 1);
    let mut words = Vec::new();
    for tx in &two {
        let word: String = sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
            .bind(tx.id())
            .fetch_one(storage.pool())
            .await
            .unwrap();
        words.push(word);
    }
    // The one it took stands; the other is still offered, as after any word
    // short of a proof.
    assert_eq!(words, ["unproven", "sending"]);
}
