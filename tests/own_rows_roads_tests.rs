//! A store that holds two users, reached by one of them over three roads:
//! the store itself, a `WalletStorageManager` over it, and a
//! `StorageClient` of a server that answers for its connection's user. Each
//! call reads and changes the caller's rows; a request two users share keeps
//! the word the other one needs.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/two_users.rs"]
mod two_users;

use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::transaction::{Beef, MockChainTracker};
use bsv_rs::wallet::{
    AbortActionArgs, BasketInsertion, CreateActionInput, InternalizeActionArgs, InternalizeOutput,
    Outpoint, ProtoWallet,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::client::StorageClient;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{Error, StorageSqlx, WalletStorageManager};
use two_users::*;

const ROADS: [&str; 3] = ["store", "manager", "client"];
/// The height every proof of these tests is under.
const TIP: u32 = 900_100;

/// The storage one road gives user A, the pair to call it with, and the
/// server behind it.
struct Road {
    storage: Arc<dyn WalletStorageProvider>,
    auth: AuthId,
    _server: Option<mockito::ServerGuard>,
}

async fn road(f: &Fixture, name: &str) -> Road {
    let (storage, auth, _server): (Arc<dyn WalletStorageProvider>, _, _) = match name {
        "store" => (Arc::new(f.store.clone()), f.auth_a(), None),
        "manager" => {
            let store = Arc::new(f.store.clone());
            let manager = WalletStorageManager::new(key("aa"), Some(store), None);
            manager.make_available().await.unwrap();
            let auth = manager.get_auth(false).await.unwrap();
            (Arc::new(manager), auth, None)
        }
        _ => {
            let (store, auth) = (f.store.clone(), f.auth_a());
            let server = tokio::task::spawn_blocking(move || serve(store, auth));
            let server = server.await.unwrap();
            let wallet = ProtoWallet::new(Some(PrivateKey::random()));
            let client = StorageClient::new_unauthenticated(wallet, server.url());
            (Arc::new(client), f.auth_a(), Some(server))
        }
    };
    Road {
        storage,
        auth,
        _server,
    }
}

/// A storage server of one connection: every call's caller is `auth`,
/// whatever the parameters name.
fn serve(store: StorageSqlx, auth: AuthId) -> mockito::ServerGuard {
    let mut server = mockito::Server::new();
    server
        .mock("POST", "/")
        .with_body_from_request(move |request| {
            let body: serde_json::Value = serde_json::from_slice(request.body().unwrap()).unwrap();
            let (store, auth, id) = (store.clone(), auth.clone(), body["id"].clone());
            let answer = std::thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                runtime.block_on(answer(store, auth, body))
            });
            let mut body = serde_json::json!({"jsonrpc": "2.0", "id": id});
            match answer.join().unwrap() {
                Ok(result) => body["result"] = result,
                Err(e) => {
                    body["error"] = serde_json::json!({"code": -32000, "message": e.to_string()});
                }
            }
            serde_json::to_vec(&body).unwrap()
        })
        .expect_at_least(0)
        .create();
    server
}

async fn answer(
    store: StorageSqlx,
    auth: AuthId,
    body: serde_json::Value,
) -> Result<serde_json::Value, Error> {
    /// The parameter at `at`; the reference's `partial` lies flat here.
    fn param<T: serde::de::DeserializeOwned>(body: &serde_json::Value, at: usize) -> T {
        let mut value = body["params"][at].clone();
        if let Some(object) = value.as_object_mut() {
            if let Some(serde_json::Value::Object(partial)) = object.remove("partial") {
                object.extend(partial);
            }
        }
        serde_json::from_value(value).unwrap()
    }
    let auth = &auth;
    let result = match body["method"].as_str().unwrap() {
        "abortAction" => serde_json::to_value(store.abort_action(auth, param(&body, 1)).await?),
        "processAction" => serde_json::to_value(store.process_action(auth, param(&body, 1)).await?),
        "internalizeAction" => {
            serde_json::to_value(store.internalize_action(auth, param(&body, 1)).await?)
        }
        "findProvenTxReqs" => {
            serde_json::to_value(store.find_proven_tx_reqs(auth, param(&body, 0)).await?)
        }
        other => panic!("{other} is not served here"),
    };
    Ok(result.unwrap())
}

impl Fixture {
    async fn with_tracker() -> Self {
        let f = Self::new().await;
        let tracker = Arc::new(MockChainTracker::always_valid(TIP));
        f.store.set_chain_tracker(tracker).await;
        f
    }

    /// A user's row of the coin `txid:vout`: may it be spent, by what is it.
    async fn coin(&self, user: i64, txid: &str, vout: u32) -> (bool, Option<i64>) {
        ::sqlx::query_as(
            "SELECT spendable, spent_by FROM outputs WHERE user_id = ? AND txid = ? AND vout = ?",
        )
        .bind(user)
        .bind(txid)
        .bind(vout)
        .fetch_one(self.store.writer())
        .await
        .unwrap()
    }
}

/// A transaction anyone may spend (`OP_NOP`), its outputs of `sats`.
fn open(source: &str, sats: &[u64]) -> Tx {
    let outputs: Vec<_> = sats.iter().map(|sats| (*sats, vec![0x61])).collect();
    signed(&[(source.to_string(), 0)], &outputs, 0x51)
}

/// `parents` (each with the height of its proof) and `t`.
fn beef(parents: &[(&Tx, Option<u32>)], t: Option<&Tx>) -> Beef {
    let mut beef = Beef::new();
    for (parent, height) in parents {
        let at = height.map(|height| beef.merge_bump(bump(&parent.0, height)));
        beef.merge_raw_tx(parent.1.clone(), at).unwrap();
    }
    if let Some(t) = t {
        beef.merge_raw_tx(t.1.clone(), None).unwrap();
    }
    beef
}

/// The receipt of output `vout` of `subject`, carried by `beef`.
fn receipt(mut beef: Beef, subject: &str, vout: u32) -> InternalizeActionArgs {
    let subject = bsv_rs::Txid::from_hex(subject).unwrap();
    InternalizeActionArgs {
        tx: beef.to_binary_atomic(subject).unwrap(),
        outputs: vec![InternalizeOutput {
            output_index: vout,
            protocol: "basket insertion".into(),
            payment_remittance: None,
            insertion_remittance: Some(BasketInsertion {
                basket: "a-basket".into(),
                custom_instructions: None,
                tags: None,
            }),
        }],
        description: "a receipt".into(),
        labels: None,
        seek_permission: None,
    }
}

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

/// A coin the caller held when the action was made, and the action did not
/// reserve, is none of its inputs, though its input BEEF carries the coin's
/// transaction.
#[tokio::test]
async fn a_coin_held_before_the_action_is_not_its_input() {
    let f = Fixture::with_tracker().await;
    let coin = open(&"77".repeat(32), &[50_000, 40_000]);
    let named = beef(&[(&coin, Some(900_001))], None);
    let args = receipt(named.clone(), &coin.0, 1);
    f.store.internalize_action(&f.auth_a(), args).await.unwrap();
    let (made, both, _) = action_naming(&f, &coin, named, &[0, 1]).await;
    let before = f.rows().await;
    let args = sign(&made, &both);
    let refused = f.store.process_action(&f.auth_a(), args).await;
    let refused = refused.unwrap_err().to_string();
    assert!(
        refused.contains(&format!("it spends {}.1", coin.0)),
        "{refused}"
    );
    assert_eq!(f.rows().await, before);
}

/// A's action that names output 0 of `coin`, and a transaction of it that
/// spends the outputs `spends` of `coin` beside the coins A's store gave.
async fn action_naming(
    f: &Fixture,
    coin: &Tx,
    mut named: Beef,
    spends: &[u32],
) -> (StorageCreateActionResult, Tx, i64) {
    let input = CreateActionInput {
        outpoint: Outpoint::from_string(&format!("{}.0", coin.0)).unwrap(),
        input_description: "an input".into(),
        unlocking_script: None,
        unlocking_script_length: Some(1),
        sequence_number: None,
    };
    let args = create(Some(vec![input]), Some(named.to_binary().unwrap()), None);
    let made = f.store.create_action(&f.auth_a(), args).await.unwrap();
    let mut inputs: Vec<_> = spends.iter().map(|vout| (coin.0.clone(), *vout)).collect();
    let given = made.inputs.iter().filter(|i| i.source_txid != coin.0);
    inputs.extend(given.map(|i| (i.source_txid.clone(), i.source_vout)));
    let mut outputs: Vec<_> = made.outputs.iter().collect();
    outputs.sort_by_key(|o| o.vout);
    let outputs: Vec<_> = outputs
        .iter()
        .map(|o| match o.locking_script.as_str() {
            "" => (o.satoshis, hex::decode(LOCK).unwrap()),
            script => (o.satoshis, hex::decode(script).unwrap()),
        })
        .collect();
    let id = ::sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE reference = ?")
        .bind(&made.reference)
        .fetch_one(f.store.writer())
        .await
        .unwrap();
    (made, signed(&inputs, &outputs, 0x51), id)
}

/// The arguments that hand `t` in as the action's, `noSend`.
fn sign(made: &StorageCreateActionResult, t: &Tx) -> StorageProcessActionArgs {
    StorageProcessActionArgs {
        is_new_tx: true,
        is_send_with: false,
        is_no_send: true,
        is_delayed: false,
        reference: Some(made.reference.clone()),
        txid: Some(t.0.clone()),
        raw_tx: Some(t.1.clone()),
        send_with: vec![],
    }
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
