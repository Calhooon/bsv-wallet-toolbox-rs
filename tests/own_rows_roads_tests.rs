//! A store that holds two users, reached by one of them over three roads:
//! the store itself, a `WalletStorageManager` over it, and a
//! `StorageClient` of a server that answers for its connection's user. Each
//! call reads and changes the caller's rows; a request two users share keeps
//! the word the other one needs.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/two_users.rs"]
mod two_users;

#[path = "common/roads.rs"]
mod roads;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::transaction::Beef;
use bsv_rs::wallet::{AbortActionArgs, CreateActionInput, Outpoint};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::*;
use roads::*;
use two_users::*;

// --- processAction ---------------------------------------------------------

/// What happens to the coin an action names between its creation and its
/// signature.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Between {
    Nothing,
    Received,
    ReceivedAndRelinquished,
    ReceivedAndSpent,
}

/// An action spends the inputs it named, whether or not one has become a
/// coin of the caller's since: the action takes that coin. One another
/// action of the caller's took first is that action's.
#[tokio::test]
async fn a_named_input_received_before_the_signature_is_the_actions() {
    let mut wrong = Vec::new();
    for name in ROADS {
        for between in [
            Between::Nothing,
            Between::Received,
            Between::ReceivedAndRelinquished,
            Between::ReceivedAndSpent,
        ] {
            let f = Fixture::with_tracker().await;
            let coin = open(&"77".repeat(32), &[50_000]);
            let named = beef(&[(&coin, Some(900_001))], None);
            let (made, t, id) = action_naming(&f, &coin, named.clone(), &[0]).await;
            if between != Between::Nothing {
                let args = receipt(named, &coin.0, 0);
                f.store.internalize_action(&f.auth_a(), args).await.unwrap();
            }
            let mut other = None;
            match between {
                Between::ReceivedAndRelinquished => {
                    let args = bsv_rs::wallet::RelinquishOutputArgs {
                        basket: "a-basket".into(),
                        output: Outpoint::from_string(&format!("{}.0", coin.0)).unwrap(),
                    };
                    let gone = f.store.relinquish_output(&f.auth_a(), args).await.unwrap();
                    assert_eq!(gone, 1);
                }
                Between::ReceivedAndSpent => {
                    let spender = raw(Some(&coin.0), 0x61, 1_000);
                    let spender = f.tx(f.a, &spender, "sending", "a-spender", true).await;
                    ::sqlx::query("UPDATE outputs SET spendable = 0, spent_by = ? WHERE txid = ?")
                        .bind(spender)
                        .bind(&coin.0)
                        .execute(f.store.writer())
                        .await
                        .unwrap();
                    other = Some(spender);
                }
                _ => {}
            }
            let road = road(&f, name).await;
            let before = f.rows().await;
            let answer = road.storage.process_action(&road.auth, sign(&made, &t));
            let answer = answer.await.map(|_| ()).map_err(|e| e.to_string());
            let word = f.word(id).await;
            let case = format!("{name}, {between:?}: {answer:?}, the action {word}");
            if let Some(other) = other {
                let kept = f.coin(f.a, &coin.0, 0).await == (false, Some(other));
                if answer.is_ok() || !kept || f.rows().await != before {
                    wrong.push(case);
                }
                continue;
            }
            if answer.is_err() || word != "nosend" {
                wrong.push(case);
            } else if between != Between::Nothing {
                let now = f.coin(f.a, &coin.0, 0).await;
                if now != (false, Some(id)) {
                    wrong.push(format!("{case}, the coin {now:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// What is done to a coin before the action that spends it is signed.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Ids {
    AsWritten,
    /// Every output of the store renumbered, the newest first, as a store
    /// filled by a sync numbers them in its own order.
    Renumbered,
}

/// A spend beside the coins the action reserved is judged on what it is: an
/// output of a transaction the input BEEF carries, whose coin, where the
/// caller holds one, is free. The action then closes it; its amount, change
/// made less change spent, is as it was, no coin here being change. When it
/// was received, and the store's row ids, decide nothing.
#[tokio::test]
async fn a_free_coin_the_action_spends_becomes_the_actions() {
    let mut wrong = Vec::new();
    for name in ROADS {
        for before_the_action in [false, true] {
            for spends in [&[0][..], &[0, 1]] {
                for ids in [Ids::AsWritten, Ids::Renumbered] {
                    let f = Fixture::with_tracker().await;
                    let coin = open(&"77".repeat(32), &[50_000, 40_000]);
                    let named = beef(&[(&coin, Some(900_001))], None);
                    // Output 0 is named, output 1 is not: received either way.
                    let received = *spends.last().unwrap();
                    let args = receipt(named.clone(), &coin.0, received);
                    if before_the_action && received == 1 {
                        let args = args.clone();
                        f.store.internalize_action(&f.auth_a(), args).await.unwrap();
                    }
                    let (made, t, id) = action_naming(&f, &coin, named, spends).await;
                    if !(before_the_action && received == 1) {
                        f.store.internalize_action(&f.auth_a(), args).await.unwrap();
                    }
                    if ids == Ids::Renumbered {
                        for sql in [
                            "UPDATE outputs SET output_id = -output_id",
                            "UPDATE outputs SET output_id = output_id + 1000",
                        ] {
                            ::sqlx::query(sql).execute(f.store.writer()).await.unwrap();
                        }
                    }
                    let amount = f.amount(id).await;
                    let road = road(&f, name).await;
                    let answer = road.storage.process_action(&road.auth, sign(&made, &t));
                    let answer = answer.await.map(|_| ()).map_err(|e| e.to_string());
                    let now = (f.coin(f.a, &coin.0, received).await, f.amount(id).await);
                    if answer.is_err() || now != ((false, Some(id)), amount) {
                        wrong.push(format!(
                            "{name}, before {before_the_action}, {spends:?}, {ids:?}: {answer:?}, {amount} then {now:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The amount of an action is change made less change spent, for a coin
/// received after `createAction` as for one it knew: a coin put in a basket
/// leaves it, a payment (change) takes its value out. A coin of a held
/// receipt (`sending`) is the action's as any other: `createAction` takes it
/// when it is named, and its transaction rides the action's input BEEF.
#[tokio::test]
async fn the_amount_of_an_action_counts_change_alone() {
    let mut wrong = Vec::new();
    for held in [false, true] {
        let mut amounts = Vec::new();
        for (kind, first) in [
            ("insertion", true),
            ("insertion", false),
            ("payment", false),
        ] {
            let f = Fixture::with_tracker().await;
            let gate = f.store.set_max_acceptable_proof_height(900_090);
            gate.await.unwrap();
            let parent = open(&"77".repeat(32), &[60_000]);
            let coin = open(&parent.0, &[50_000]);
            let height = (!held).then_some(900_002);
            let named = beef(&[(&parent, Some(900_001)), (&coin, height)], None);
            let mut args = receipt(named.clone(), &coin.0, 0);
            if kind == "payment" {
                let output = &mut args.outputs[0];
                output.protocol = "wallet payment".into();
                output.insertion_remittance = None;
                output.payment_remittance = Some(bsv_rs::wallet::WalletPayment {
                    derivation_prefix: "cHJlZml4".into(),
                    derivation_suffix: "c3VmZml4".into(),
                    sender_identity_key:
                        "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798".into(),
                });
            }
            if first {
                let args = args.clone();
                f.store.internalize_action(&f.auth_a(), args).await.unwrap();
            }
            let (made, t, id) = action_naming(&f, &coin, named, &[0]).await;
            if !first {
                f.store.internalize_action(&f.auth_a(), args).await.unwrap();
            }
            let made_by: String =
                ::sqlx::query_scalar("SELECT status FROM transactions WHERE txid = ?")
                    .bind(&coin.0)
                    .fetch_one(f.store.writer())
                    .await
                    .unwrap();
            assert_eq!(made_by, if held { "sending" } else { "completed" });
            let answer = f.store.process_action(&f.auth_a(), sign(&made, &t)).await;
            let now = f.coin(f.a, &coin.0, 0).await;
            if answer.is_err() || now != (false, Some(id)) {
                let answer = answer.map(|_| ()).map_err(|e| e.to_string());
                wrong.push(format!("held {held}, {kind}, {first}: {answer:?}, {now:?}"));
            }
            amounts.push(f.amount(id).await);
        }
        let known = amounts[0];
        if amounts != [known, known, known - 50_000] {
            wrong.push(format!("held {held}: {amounts:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Two actions name one input and the first is signed. Once the output is a
/// coin of the caller's, that spend stands: the second is refused and
/// nothing is written, and it is signed once the first is given up.
#[tokio::test]
async fn a_coin_with_a_standing_spender_is_refused() {
    let mut wrong = Vec::new();
    for name in ROADS {
        let f = Fixture::with_tracker().await;
        let coin = open(&"77".repeat(32), &[50_000]);
        let named = beef(&[(&coin, Some(900_001))], None);
        let (first, t1, _) = action_naming(&f, &coin, named.clone(), &[0]).await;
        let (second, t2, id2) = action_naming(&f, &coin, named.clone(), &[0]).await;
        let road = road(&f, name).await;
        let sent = road.storage.process_action(&road.auth, sign(&first, &t1));
        sent.await.unwrap();
        let args = receipt(named, &coin.0, 0);
        f.store.internalize_action(&f.auth_a(), args).await.unwrap();
        let before = f.rows().await;
        let answer = road.storage.process_action(&road.auth, sign(&second, &t2));
        let answer = answer.await.map(|_| ()).map_err(|e| e.to_string());
        let named = format!("it spends {}.0", coin.0);
        if !matches!(&answer, Err(e) if e.contains(&named)) || f.rows().await != before {
            wrong.push(format!("{name}: {answer:?}"));
        }
        let args = AbortActionArgs {
            reference: first.reference.clone(),
        };
        f.store.abort_action(&f.auth_a(), args).await.unwrap();
        let answer = road.storage.process_action(&road.auth, sign(&second, &t2));
        let answer = answer.await.map(|_| ()).map_err(|e| e.to_string());
        let now = f.coin(f.a, &coin.0, 0).await;
        if answer.is_err() || now != (false, Some(id2)) {
            wrong.push(format!("{name}, the first given up: {answer:?}, {now:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// An action with no output of its own takes the input it named, received
/// before the signature.
#[tokio::test]
async fn an_action_with_no_output_takes_its_named_input() {
    let f = Fixture::with_tracker().await;
    let coin = open(&"77".repeat(32), &[50_000]);
    let named = beef(&[(&coin, Some(900_001))], None);
    let (made, _, id) = action_naming(&f, &coin, named.clone(), &[0]).await;
    ::sqlx::query("DELETE FROM outputs WHERE transaction_id = ?")
        .bind(id)
        .execute(f.store.writer())
        .await
        .unwrap();
    let reserved = made.inputs.iter().filter(|i| i.source_txid != coin.0);
    let mut inputs: Vec<_> = reserved
        .map(|i| (i.source_txid.clone(), i.source_vout))
        .collect();
    inputs.push((coin.0.clone(), 0));
    let t = signed(&inputs, &[(0, vec![0x6a])], 0x51);
    let args = receipt(named, &coin.0, 0);
    f.store.internalize_action(&f.auth_a(), args).await.unwrap();
    let mut args = sign(&made, &t);
    args.reference = Some(made.reference.clone());
    f.store.process_action(&f.auth_a(), args).await.unwrap();
    assert_eq!(f.coin(f.a, &coin.0, 0).await, (false, Some(id)));
}

/// A signed transaction is judged on what the caller holds and what is
/// proven: the answer is the same beside another user's transaction.
#[tokio::test]
async fn a_signature_is_judged_on_what_the_caller_holds() {
    let mut wrong = Vec::new();
    for name in ROADS {
        let mut answers = Vec::new();
        for b_word in [
            None,
            Some("nosend"),
            Some("sending"),
            Some("unproven"),
            Some("failed"),
        ] {
            let f = Fixture::with_tracker().await;
            let coin = open(&"77".repeat(32), &[50_000]);
            // Its script fails whatever unlocks it.
            let source = [("79".repeat(32), 0)];
            let shut = signed(&source, &[(60_000, vec![0x00])], 0x51);
            if let Some(word) = b_word {
                f.tx(f.b, &shut, word, "b-shut", true).await;
            }
            let named = beef(&[(&coin, Some(900_001))], None);
            let (made, t, _) = action_naming(&f, &coin, named, &[0]).await;
            let parsed = bsv_rs::transaction::Transaction::from_binary(&t.1).unwrap();
            let mut inputs: Vec<_> = parsed
                .inputs()
                .iter()
                .map(|i| {
                    (
                        i.get_source_txid().unwrap().to_string(),
                        i.source_output_index,
                    )
                })
                .collect();
            inputs.push((shut.0.clone(), 0));
            let t = signed(&inputs, &[(1_000, vec![0x61])], 0x51);
            let road = road(&f, name).await;
            let answer = road.storage.process_action(&road.auth, sign(&made, &t));
            answers.push(answer.await.map(|_| ()).map_err(|e| e.to_string()));
        }
        if answers[0].is_ok() || answers.iter().any(|a| *a != answers[0]) {
            wrong.push(format!("{name}: {answers:#?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The create door's own signature is judged as `processAction`'s is: on
/// what the caller holds and what is proven. The answer is the same beside
/// another user's transaction, and it is another where the caller holds it.
#[tokio::test]
async fn a_signature_at_the_create_door_is_judged_on_what_the_caller_holds() {
    let mut wrong = Vec::new();
    for name in ["store", "manager"] {
        let mut answers = Vec::new();
        for holds in [
            None,
            Some(("b", "nosend")),
            Some(("b", "sending")),
            Some(("b", "unproven")),
            Some(("b", "failed")),
            Some(("a", "unproven")),
        ] {
            let f = Fixture::with_tracker().await;
            let coin = open(&"77".repeat(32), &[50_000]);
            // Its script fails whatever unlocks it.
            let source = [("79".repeat(32), 0)];
            let shut = signed(&source, &[(60_000, vec![0x00])], 0x51);
            if let Some((who, word)) = holds {
                let user = if who == "a" { f.a } else { f.b };
                f.tx(user, &shut, word, "a-shut", true).await;
            }
            let input = CreateActionInput {
                outpoint: Outpoint::from_string(&format!("{}.0", coin.0)).unwrap(),
                input_description: "an input".into(),
                unlocking_script: None,
                unlocking_script_length: Some(1),
                sequence_number: None,
            };
            let named = beef(&[(&coin, Some(900_001))], None).to_binary().unwrap();
            let args = create(Some(vec![input]), Some(named), None);
            let sign = |_: &StorageCreateActionResult| {
                let inputs = [(coin.0.clone(), 0), (shut.0.clone(), 0)];
                Ok(signed(&inputs, &[(1_000, vec![0x61])], 0x51).1)
            };
            let process = StorageProcessActionArgs {
                is_new_tx: true,
                is_send_with: false,
                is_no_send: true,
                is_delayed: false,
                reference: None,
                txid: None,
                raw_tx: None,
                send_with: vec![],
            };
            let door = CreateActionDoor {
                sign_and_process: Some(SignAndProcess {
                    sign: &sign,
                    process,
                }),
                ..Default::default()
            };
            let road = road(&f, name).await;
            let done = road.storage.create_action_at_door(&road.auth, args, door);
            answers.push(match done.await {
                Ok(_) => "signed".to_string(),
                Err(refusal) => refusal.into_error().to_string(),
            });
        }
        let own = answers.pop().unwrap();
        if answers
            .iter()
            .any(|a| *a != answers[0] || *a == own || a == "signed")
        {
            wrong.push(format!("{name}: {answers:#?}, the caller's own: {own}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

// --- internalizeAction -----------------------------------------------------

/// A receipt closes the caller's own coins its transaction spends and names
/// what spent them; the other user's row of the same coin stays, free or
/// given back by that user's own abort, and the monitor's passes leave it.
#[tokio::test]
async fn a_receipt_closes_the_callers_coins_alone() {
    let mut wrong = Vec::new();
    for name in ROADS {
        for given_back in [false, true] {
            let f = Fixture::with_tracker().await;
            let coin = open(&"77".repeat(32), &[50_000]);
            f.proven(&coin, 900_001).await;
            let theirs = f.tx(f.b, &coin, "completed", "b-coin", false).await;
            let ours = f.tx(f.a, &coin, "completed", "a-coin", false).await;
            f.out(f.a, ours, &coin.0, 50_000, true, None).await;
            let t = open(&coin.0, &[40_000]);
            if given_back {
                let kept = f.tx(f.b, &t, "nosend", "b-kept", true).await;
                f.out(f.b, theirs, &coin.0, 50_000, false, Some(kept)).await;
                f.req(&t, "nosend", &[kept], 0).await;
                let args = AbortActionArgs {
                    reference: "b-kept".into(),
                };
                f.store.abort_action(&f.auth_b(), args).await.unwrap();
            } else {
                f.out(f.b, theirs, &coin.0, 50_000, true, None).await;
            }
            let before = f.of_b().await;
            let road = road(&f, name).await;
            let args = receipt(beef(&[(&coin, Some(900_001))], Some(&t)), &t.0, 0);
            road.storage
                .internalize_action(&road.auth, args)
                .await
                .unwrap();
            let services = MockWalletServices::builder().post_beef_service_unavailable();
            f.store.set_services(Arc::new(services.build()));
            for pass in 0..3 {
                let case = format!("{name}, given back {given_back}, pass {pass}");
                let ours = f.coin(f.a, &coin.0, 0).await;
                if ours.0 || ours.1.is_none() {
                    wrong.push(format!("{case}: A's coin {ours:?}"));
                }
                let theirs = f.coin(f.b, &coin.0, 0).await;
                if theirs != (true, None) || f.of_b().await != before {
                    wrong.push(format!("{case}: B's coin {theirs:?}"));
                }
                let store = &f.store;
                let _ = store.send_waiting_transactions(Duration::ZERO).await;
                let _ = store.un_fail().await;
                let _ = MonitorStorage::review_status(store).await;
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A receipt is judged on what it carries: the answer, and the caller's
/// rows, are the same beside another user's transactions as beside none.
#[tokio::test]
async fn a_receipt_is_judged_on_what_it_carries() {
    let parent = open(&"77".repeat(32), &[50_000]);
    let t = open(&parent.0, &[40_000]);
    let source = open(&"78".repeat(32), &[60_000]);
    let kept = open(&source.0, &[50_000]);
    let on_kept = open(&kept.0, &[40_000]);
    let mut by_name = Beef::new();
    by_name.merge_txid_only(bsv_rs::Txid::from_hex(&parent.0).unwrap());
    by_name.merge_raw_tx(t.1.clone(), None).unwrap();
    let whole = &[(&source, Some(900_001)), (&kept, None)];
    // What the receipt carries, its subject, and whether it is accepted.
    let cells = [
        ("no parent", beef(&[], Some(&t)), &t, false),
        ("the parent by its txid", by_name, &t, false),
        (
            "an unproven parent, whole",
            beef(whole, Some(&on_kept)),
            &on_kept,
            true,
        ),
        (
            "a proven parent",
            beef(&[(&parent, Some(900_001))], Some(&t)),
            &t,
            true,
        ),
    ];
    let mut wrong = Vec::new();
    for name in ROADS {
        for (carried, beef, subject, accepted) in &cells {
            let mut answers = Vec::new();
            for b_word in [
                None,
                Some("nosend"),
                Some("sending"),
                Some("unproven"),
                Some("failed"),
            ] {
                let f = Fixture::with_tracker().await;
                if let Some(word) = b_word {
                    for (n, held) in [&parent, &t, &kept, &on_kept].into_iter().enumerate() {
                        let id = f.tx(f.b, held, word, &format!("b-{n}"), true).await;
                        let request = match word {
                            "nosend" => "nosend",
                            "failed" => "invalid",
                            "sending" => "unsent",
                            _ => "unmined",
                        };
                        f.req(held, request, &[id], 0).await;
                    }
                }
                let road = road(&f, name).await;
                let args = receipt(beef.clone(), &subject.0, 0);
                let answer = road.storage.internalize_action(&road.auth, args).await;
                if answer.is_ok() != *accepted {
                    wrong.push(format!("{name}, {carried}, B {b_word:?}: {answer:?}"));
                }
                let answer = answer.map(|a| {
                    (
                        a.base.accepted,
                        a.is_merge,
                        format!("{:?}", a.send_with_results),
                    )
                });
                let rows: Vec<(String, bool)> = ::sqlx::query_as(
                    "SELECT t.status, o.spendable FROM transactions t \
                     JOIN outputs o USING (transaction_id) WHERE t.user_id = ? AND t.txid = ?",
                )
                .bind(f.a)
                .bind(&subject.0)
                .fetch_all(f.store.writer())
                .await
                .unwrap();
                answers.push(format!("{:?} {rows:?}", answer.map_err(|e| e.to_string())));
            }
            println!("{name}, {carried}: {}", answers[0]);
            if answers.iter().any(|answer| *answer != answers[0]) {
                wrong.push(format!("{name}, {carried}: {answers:#?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

// --- abortAction -----------------------------------------------------------

/// The caller's abort leaves the request the word the other user's
/// transaction needs: one kept from sending is still kept, and is sent when
/// its user sends it; one on its way goes on; one given up needs none.
#[tokio::test]
async fn an_abort_leaves_the_request_what_the_other_user_needs() {
    let mut wrong = Vec::new();
    for name in ROADS {
        for (b_word, expected, posts) in [
            ("nosend", "nosend", 0),
            ("unprocessed", "unsent", 1),
            ("sending", "unsent", 1),
            ("failed", "invalid", 0),
        ] {
            let f = Fixture::with_tracker().await;
            let t = raw(Some(&f.coin_b.0), 0x51, 1_000);
            let child = raw(Some(&t.0), 0x52, 900);
            let ours = f.tx(f.a, &t, "sending", "a-sent", true).await;
            let ours_child = f.tx(f.a, &child, "sending", "a-child", true).await;
            f.out(f.a, ours, &t.0, 1_000, false, Some(ours_child)).await;
            let theirs = f.tx(f.b, &t, b_word, "b-row", true).await;
            f.tx(f.b, &child, b_word, "b-child", true).await;
            f.req(&t, "unsent", &[ours, theirs], 1).await;
            f.req(&child, "unsent", &[ours_child], 1).await;
            let inputs = beef(&[(&f.coin_b, Some(901))], None).to_binary().unwrap();
            ::sqlx::query("UPDATE proven_tx_reqs SET input_beef = ?")
                .bind(inputs)
                .execute(f.store.writer())
                .await
                .unwrap();
            let before = f.of_b().await;
            let road = road(&f, name).await;
            let args = AbortActionArgs {
                reference: "a-sent".into(),
            };
            road.storage.abort_action(&road.auth, args).await.unwrap();
            let case = format!("{name}, B {b_word}");
            let words = (f.request(&t.0).await.0, f.request(&child.0).await.0);
            if words != (expected.into(), expected.into()) || f.of_b().await != before {
                wrong.push(format!("{case}: the requests {words:?}"));
            }
            // The monitor posts what a user still sends, and nothing else.
            let services = Arc::new(MockWalletServices::builder().post_beef_success().build());
            f.store.set_services(services.clone());
            f.store
                .send_waiting_transactions(Duration::ZERO)
                .await
                .unwrap();
            let posted = services.call_count("post_beef");
            if (posted > 0) != (posts > 0) {
                wrong.push(format!("{case}: {posted} posts by the monitor"));
            }
            if b_word == "nosend" {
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
                let sent = f.store.process_action(&f.auth_b(), args).await.unwrap();
                let sent = sent.send_with_results.unwrap()[0].status.clone();
                let now = (sent, f.word(theirs).await, f.request(&t.0).await.0);
                if now != ("sending".into(), "sending".into(), "unsent".into()) {
                    wrong.push(format!("{case}: B's own send {now:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

// --- findProvenTxReqs ------------------------------------------------------

/// The requests of the transactions the caller holds, one the two users
/// share with the caller's `notify` ids alone; the monitor reads the store's.
#[tokio::test]
async fn a_user_finds_the_requests_of_that_users_transactions() {
    let mut wrong = Vec::new();
    for name in ROADS {
        let f = Fixture::new().await;
        let [own, shared, theirs, nobodys] =
            [0x31, 0x32, 0x33, 0x34].map(|tag| raw(None, tag, 1_000));
        let a_own = f.tx(f.a, &own, "sending", "a-own", true).await;
        let a_shared = f.tx(f.a, &shared, "failed", "a-shared", true).await;
        let b_shared = f.tx(f.b, &shared, "sending", "b-shared", false).await;
        let b_own = f.tx(f.b, &theirs, "sending", "b-own", true).await;
        f.req(&own, "unsent", &[a_own], 4).await;
        f.req(&shared, "unsent", &[b_shared, a_shared], 3).await;
        f.req(&theirs, "unsent", &[b_own], 2).await;
        f.req(&nobodys, "unsent", &[], 1).await;
        let road = road(&f, name).await;
        let every = [&own, &shared, &theirs, &nobodys].map(|t| t.0.clone());
        let page = |limit, offset| FindSincePagedArgs {
            paged: Some(Paged {
                limit: Some(limit),
                offset: Some(offset),
            }),
            ..Default::default()
        };
        let mine = [(&own, a_own), (&shared, a_shared)];
        let all = FindProvenTxReqsArgs::default();
        for (asked, args, expected) in [
            ("everything", all.clone(), &mine[..]),
            (
                "every txid",
                FindProvenTxReqsArgs {
                    txids: Some(every.to_vec()),
                    ..all.clone()
                },
                &mine[..],
            ),
            (
                "the other user's txid",
                FindProvenTxReqsArgs {
                    txids: Some(vec![theirs.0.clone()]),
                    ..all.clone()
                },
                &[],
            ),
            (
                "the second page",
                FindProvenTxReqsArgs {
                    base: page(1, 1),
                    ..all.clone()
                },
                &mine[1..],
            ),
        ] {
            let found = road.storage.find_proven_tx_reqs(&road.auth, args).await;
            let found: Vec<_> = found
                .unwrap()
                .into_iter()
                .map(|r| (r.txid, r.raw_tx.unwrap(), r.notify))
                .collect();
            let expected: Vec<_> = expected
                .iter()
                .map(|(t, id)| {
                    let notify = format!("{{\"transactionIds\":[{id}]}}");
                    (t.0.clone(), t.1.clone(), notify)
                })
                .collect();
            if found != expected {
                wrong.push(format!("{name}, {asked}: {found:?}"));
            }
        }
        let store = f.store.find_every_proven_tx_req(all).await.unwrap();
        assert_eq!(store.len(), 4, "the monitor's read is the store's");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
