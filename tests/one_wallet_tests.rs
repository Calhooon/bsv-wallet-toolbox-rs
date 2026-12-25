//! A STORE HOLDS ONE WALLET (#981). A second identity is refused on every
//! road that would add one. A store that already holds several, as an earlier
//! version made it, answers what copying a wallet out of it needs and refuses
//! every other call, none of its rows moved; and each of its wallets comes out
//! whole, with no row of another, into a store that then works.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/one_wallet.rs"]
mod one_wallet;
#[path = "common/roads.rs"]
mod roads;
#[path = "common/several.rs"]
mod several;
#[path = "common/standing.rs"]
mod standing;

mod sync_support;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use ::sqlx::SqliteConnection;
use bsv_rs::wallet::{AbortActionArgs, SignActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::monitor::Monitor;
use bsv_wallet_toolbox_rs::services::PostBeefResult;
use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{Error, StorageSqlx, Wallet, WalletStorageManager};
use chrono::Utc;
use serde_json::Value;
use several::{add_user, close, connect, dump, wallet_of, Several, Users, SHARED};
use standing::*;

const WAY_OUT: &str =
    "copied with getSyncChunk out of this one and sync_to_writer into a fresh one";
const TABLES: [&str; 12] = [
    "proven_txs",
    "output_baskets",
    "output_tags",
    "tx_labels",
    "transactions",
    "outputs",
    "tx_labels_map",
    "output_tags_map",
    "certificates",
    "certificate_fields",
    "commissions",
    "proven_tx_reqs",
];

fn json<T: serde::de::DeserializeOwned>(text: &str) -> T {
    serde_json::from_str(text).unwrap()
}

/// Whether `answer` is the refusal, naming the store of `key` and the way out.
fn refused<T>(answer: Result<T, Error>, key: &str) -> bool {
    answer.is_err_and(|e| {
        let text = e.to_string();
        matches!(e, Error::SharedStore { .. }) && text.contains(key) && text.contains(WAY_OUT)
    })
}

async fn dump_of(store: &StorageSqlx) -> String {
    dump(&mut store.writer().acquire().await.unwrap()).await
}

fn chunk_of(who: &str) -> SyncChunk {
    SyncChunk {
        output_baskets: Some(vec![sync_support::basket(7, "brought")]),
        ..sync_support::chunk_for(who)
    }
}

/// A second identity, by each road that adds a user or brings one's rows, over
/// the store, a manager and a client: refused, typed, nothing written. The
/// identity the store holds is answered as before.
#[tokio::test]
async fn a_second_identity_is_refused_and_nothing_is_written() {
    let second = one_wallet::key("bb");
    for name in ["store", "client"] {
        let f = one_wallet::Fixture::new().await;
        let r = roads::road(&f, name).await;
        f.store.make_available().await.unwrap();
        let before = dump_of(&f.store).await;

        let made = r.storage.find_or_insert_user(&second).await;
        assert!(refused(made, one_wallet::STORE_KEY), "{name}");
        let args = sync_support::args_for(&second);
        let brought = r.storage.process_sync_chunk(args, chunk_of(&second)).await;
        assert!(refused(brought, one_wallet::STORE_KEY), "{name}");
        assert_eq!(dump_of(&f.store).await, before, "{name}");

        let (user, new) = r
            .storage
            .find_or_insert_user(&one_wallet::key("aa"))
            .await
            .unwrap();
        assert_eq!((user.user_id, new), (f.a, false), "{name}");
    }
    let f = one_wallet::Fixture::new().await;
    f.store.make_available().await.unwrap();
    let before = dump_of(&f.store).await;
    let made = f.store.insert_user(&second, SHARED).await;
    assert!(refused(made, one_wallet::STORE_KEY));
    // A manager answers for its own identity alone: the second's manager.
    let store = Arc::new(f.store.clone());
    let manager = WalletStorageManager::new(second, Some(store), None);
    assert!(refused(
        manager.make_available().await,
        one_wallet::STORE_KEY
    ));
    assert_eq!(dump_of(&f.store).await, before);
}

/// Two identities at once in an empty store, by one handle or by two of the
/// file: one of them is the store's, the other is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn of_two_identities_at_once_one_is_the_stores() {
    for handles in [1, 2] {
        for _ in 0..8 {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("one.db");
            let first = StorageSqlx::open(path.to_str().unwrap()).await.unwrap();
            first.migrate("one", SHARED).await.unwrap();
            let other = match handles {
                1 => first.clone(),
                _ => StorageSqlx::open(path.to_str().unwrap()).await.unwrap(),
            };
            let (a, b) = (one_wallet::key("aa"), one_wallet::key("bb"));
            let (one, two) =
                tokio::join!(first.find_or_insert_user(&a), other.find_or_insert_user(&b));
            assert!(one.is_ok() != two.is_ok(), "{one:?} {two:?}");
            assert!(refused(one.and(two), SHARED));
            let users = sync_support::count(&first, "SELECT COUNT(*) FROM users").await;
            assert_eq!(users, 1);
        }
    }
}

/// A token of a transaction scope, given by a store of one wallet.
async fn token_of_another() -> TrxToken {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.begin_transaction().await.unwrap()
}

/// The store each call is made on: one handle for all of them, or, with
/// `added`, for each a store opened while its file held its first user alone,
/// the others added since, so that the call is the first the store hears of.
struct At<'a> {
    store: StorageSqlx,
    added: Option<&'a Several>,
    /// Every row as the store was given: the call on it moves none.
    given: std::sync::Mutex<Option<String>>,
}

impl At<'_> {
    async fn next(&self) -> StorageSqlx {
        let Some(f) = self.added else {
            return self.store.clone();
        };
        self.unmoved(f).await;
        let mut users = Users::of(&f.path).await;
        users.are(&f.owners[..1]).await;
        let store = f.open().await;
        store.make_available().await.unwrap();
        store.set_chain_tracker(Arc::new(Headers)).await;
        WalletStorageProvider::set_services(&store, Arc::new(unspent()));
        users.are(&f.owners).await;
        *self.given.lock().unwrap() = Some(dump(&mut users.0).await);
        store
    }

    async fn unmoved(&self, f: &Several) {
        let given = self.given.lock().unwrap().take();
        if let Some(given) = given {
            let now = dump(&mut f.file().await).await;
            assert!(now == given, "a row or a table moved");
        }
    }
}

/// Collects the calls that answered anything but the refusal.
macro_rules! refuse {
    ($wrong:ident, $s:ident = $at:ident, $($call:expr),+ $(,)?) => {$({
        let store = $at.next().await;
        let $s = &store;
        let answer = $call.await;
        let text = format!("{:?}", answer.as_ref().map(|_| "an answer"));
        if !refused(answer, SHARED) {
            $wrong.push(format!("{}: {text}", stringify!($call)));
        }
    })+};
}

/// Every read and write of a store of several, each on the store `at` gives.
async fn calls(at: &At<'_>, f: &Several) -> Vec<String> {
    let s = &at.store;
    let mut wrong = Vec::new();
    let auth = &f.owners[0].auth();
    let (user, txid) = (f.owners[0].user_id, &f.mined[..]);
    let txids = &[f.mined.clone()][..];
    let outcome = &BroadcastOutcome::Success;
    let purge = || PurgeParams {
        max_age_days: 0,
        purge_completed: true,
        purge_failed: true,
    };
    let purge_nothing = || PurgeParams {
        purge_completed: false,
        purge_failed: false,
        ..purge()
    };
    let process = |is_new_tx: bool| StorageProcessActionArgs {
        is_new_tx,
        is_send_with: !is_new_tx,
        is_no_send: false,
        is_delayed: false,
        reference: is_new_tx.then(|| "any".to_string()),
        txid: is_new_tx.then(|| f.seen.clone()),
        raw_tx: is_new_tx.then(|| one_wallet::raw(None, 1, 1).1),
        send_with: vec![f.seen.clone()],
    };
    let held = s
        .get_sync_chunk(args_out(&auth.identity_key))
        .await
        .unwrap();
    let mut certificate = held.certificates.unwrap().remove(0);
    certificate.serial_number = "new".into();
    let field = || TableCertificateField {
        certificate_field_id: 0,
        certificate_id: 1,
        user_id: user,
        field_name: "f".into(),
        field_value: "v".into(),
        master_key: "k".into(),
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let door = || CreateActionDoor {
        offer: None,
        must_spend: &[],
        sign_and_process: None,
    };
    let paid = common::paying_derived(
        &f.owners[0].root,
        &f.owners[1].root.public_key(),
        PREFIX,
        SUFFIXES[1],
    );
    let sender = f.owners[1].identity.clone();
    let internalize = bsv_rs::wallet::InternalizeActionArgs {
        tx: paid.0,
        outputs: vec![common::payment(0, PREFIX, SUFFIXES[1], &sender)],
        description: "a payment in".into(),
        labels: None,
        seek_permission: None,
    };
    let word: &[PostBeefResult] = &[];
    let services = unspent();
    WalletStorageProvider::set_services(s, Arc::new(unspent()));
    let list_outputs = r#"{"basket":"default"}"#;
    let relinquish = format!(r#"{{"basket":"default","output":"{txid}.0"}}"#);
    let certificate_named = r#"{"type":"dHlwZQ==","serialNumber":"s","certifier":"c"}"#;
    let reference = || AbortActionArgs {
        reference: f.seen.clone(),
    };

    // WalletStorageReader.
    refuse!(
        wrong,
        s = at,
        s.find_certificates(auth, Default::default()),
        s.find_output_baskets(auth, Default::default()),
        s.find_outputs(auth, Default::default()),
        s.find_proven_tx_reqs(Default::default()),
        s.find_transactions(Default::default()),
        s.list_actions(auth, json(r#"{"labels":[]}"#)),
        s.list_certificates(auth, json(r#"{"certifiers":[],"types":[]}"#)),
        s.list_outputs(auth, json(list_outputs)),
    );
    // WalletStorageWriter.
    refuse!(
        wrong,
        s = at,
        s.migrate("another", SHARED),
        s.destroy(),
        s.find_or_insert_user("02ab"),
        s.commit_transaction(token_of_another().await),
        s.rollback_transaction(token_of_another().await),
        s.abort_action(auth, reference()),
        s.create_action(auth, payment_of(1_000, true, false)),
        async {
            let made = s.create_action_at_door(auth, payment_of(1_000, true, false), door());
            made.await.map_err(|refusal| refusal.into_error())
        },
        s.create_action_offering(auth, payment_of(1_000, true, false), &[1], &[]),
        s.process_action(auth, process(true)),
        s.process_action(auth, process(false)),
        s.internalize_action(auth, internalize.clone()),
        s.mark_internalized_tx_failed(txid),
        s.insert_certificate(auth, certificate.clone()),
        s.insert_certificate_field(auth, field()),
        s.insert_certificate_with_fields(auth, certificate.clone(), vec![field()]),
        s.relinquish_certificate(auth, json(certificate_named)),
        s.relinquish_output(auth, json(&relinquish)),
        s.begin_transaction(),
        s.update_transaction_status_after_broadcast(txid, outcome),
        s.update_transaction_status_after_post(txid, outcome, word, None),
        WalletStorageWriter::review_status(s, auth, Utc::now()),
        WalletStorageWriter::purge_data(s, auth, purge()),
    );
    // WalletStorageSync.
    let args = || sync_support::args_for(&f.owners[0].identity);
    let brought = || chunk_of(&f.owners[0].identity);
    refuse!(
        wrong,
        s = at,
        s.find_or_insert_sync_state(auth, SHARED, "s"),
        s.set_active(auth, "another"),
        s.process_sync_chunk(args(), brought()),
        s.process_sync_chunk_mapped(args(), brought(), &mut SyncMap::default()),
    );
    // MonitorStorage.
    refuse!(
        wrong,
        s = at,
        s.max_acceptable_proof_height(),
        s.set_max_acceptable_proof_height(1),
        s.load_header_tracker_state(),
        s.save_header_tracker_state(&HeaderTrackerState::default()),
        s.find_proven_txs_by_block_hash("ab"),
        s.find_proven_txs_in_heights(0, u32::MAX),
        s.demote_stale_proof(txid),
        s.announce_lost_proof(txid),
        s.note_lost_proof_refusal(txid, "no"),
        s.set_proven_tx_block_hash_if_empty(txid, "ab"),
        s.ask_for_proof_next(txid),
        s.synchronize_transaction_statuses(),
        s.send_waiting_transactions(Duration::ZERO),
        s.abort_abandoned(Duration::ZERO),
        s.un_fail(),
        MonitorStorage::review_status(s),
        MonitorStorage::purge_data(s, purge()),
        s.compact_input_beefs(),
        s.try_acquire_task_lock("a", "b", Duration::from_secs(1)),
        s.update_proven_tx_req_status(1, ProvenTxReqStatus::Invalid),
        s.mark_transaction_seen_on_network(&f.seen),
        s.mark_transaction_seen_on_network_by(&f.seen, "a"),
        s.mark_transaction_rejected(&f.seen, false),
        s.mark_transaction_rejected_by(&f.seen, "a", true),
        s.queue_competitor_proof_asks(&f.seen, std::slice::from_ref(&f.mined)),
        s.ingest_push_proof(&f.seen, &path_of(&f.seen), HEIGHT, "ab"),
    );
    // The store's own.
    refuse!(
        wrong,
        s = at,
        s.find_user("02ab"),
        s.get_sync_chunk(args_out("02ab")),
        s.release_task_lock("a", "b"),
        s.queue_competitor_proof_asks(&f.seen, &[]),
        s.index_inputs_again(),
        s.write_tx(),
        s.find_user_by_id(user),
        s.insert_user("02ab", SHARED),
        s.update_user_active_storage(user, SHARED),
        s.find_outputs_internal(user, &Default::default()),
        s.find_output_by_outpoint(user, txid, 0),
        s.allocate_change_input(user, 1, 1, false, 1),
        s.count_change_inputs(user, 1, false),
        s.find_output_baskets_internal(user, &Default::default()),
        s.find_or_create_default_basket(user),
        s.find_certificates_internal(user, &Default::default()),
        s.find_certificate_fields(1),
        s.find_proven_tx_reqs_internal(&Default::default()),
        s.get_proven_or_raw_tx(txid),
        s.find_or_insert_sync_state_internal(user, SHARED, "s"),
        s.get_labels_for_transaction_id(1),
        s.get_tags_for_output_id(1),
        s.admin_stats(""),
        s.adopt_unproven_transactions(),
        s.insert_commission(user, 1, 1, &[0x51], "k"),
        s.get_unredeemed_commissions(user),
        s.redeem_commission(1),
        s.log_monitor_event("e", None),
        s.get_monitor_events(1, None),
        s.cleanup_monitor_events(Duration::ZERO),
        s.ingest_merkle_proof(&f.seen, &path_of(&f.seen), HEIGHT, "ab", None),
        s.ingest_merkle_proof(&f.seen, b"no path", HEIGHT, "ab", None),
        WalletStorageWriter::purge_data(s, auth, purge_nothing()),
        MonitorStorage::purge_data(s, purge_nothing()),
        s.retire_undeliverable_txid(&services, &f.seen, "invalid"),
        s.retire_poisoned_chain(&services, &f.seen, "invalid", true),
        s.retire_poisoned_chain_from(&services, &f.seen, "invalid", true, 0),
        s.poisoned_root_of(&services, &f.seen, 0),
        s.poisoned_descendants(&f.seen),
        s.adopt_locked_inputs(),
        s.locked_inputs_pending(),
        s.locked_input_next_check(1),
        s.recheck_locked_inputs(&services, 1, true),
        s.broadcast_records(None, txids),
        s.broadcast_seen_any(txids),
        s.broadcast_seen_for("a", txids),
        s.broadcast_status_of(txid, "a"),
        s.get_broadcast_pref("k"),
        s.set_broadcast_pref("k", "v"),
        s.record_broadcast_seen(txid, "a", "seen"),
        s.record_broadcast_status(txid, "a", "seen"),
    );
    wrong
}

/// A store of several, opened: its settings, the users it holds and their
/// chunks are answered; every other read, write and pass is the refusal, the
/// monitor's tasks too; and none of this moves a row of it or a table. The
/// same where the tables of the versions after 0.13.10 are not there yet.
#[tokio::test]
async fn a_store_of_several_answers_the_way_out_and_nothing_else() {
    for before_010 in [false, true] {
        let f = Several::new().await;
        let mut file = f.file().await;
        if before_010 {
            for table in [
                "tx_inputs",
                "spenders",
                "action_relations",
                "output_marks",
                "action_records",
                "writer_floor",
            ] {
                let drop = format!("DROP TABLE {table}");
                ::sqlx::raw_sql(::sqlx::AssertSqlSafe(drop))
                    .execute(&mut file)
                    .await
                    .unwrap();
            }
        }
        let before = dump(&mut file).await;
        let s = f.open().await;

        let settings = s.make_available().await.unwrap();
        assert_eq!(settings.storage_identity_key, SHARED);
        assert_eq!(s.get_settings().storage_name, "several");
        for owner in &f.owners {
            let found = s.find_user(&owner.identity).await.unwrap().unwrap();
            assert_eq!(found.user_id, owner.user_id);
            let (held, new) = s.find_or_insert_user(&owner.identity).await.unwrap();
            assert_eq!((held.user_id, new), (owner.user_id, false));
            let chunk = s.get_sync_chunk(args_out(&owner.identity)).await.unwrap();
            assert_eq!(chunk.user.unwrap().user_id, owner.user_id);
        }
        let at = At {
            store: s.clone(),
            added: None,
            given: Default::default(),
        };
        let wrong = calls(&at, &f).await;
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        // The one call that cannot ask the file.
        assert!(refused(s.set_offer_pace(Default::default()), SHARED));

        // A wallet and a manager over it: no action, no list, no backup in.
        let w = Wallet::new(Some(f.owners[0].root.clone()), s.clone(), unspent()).await;
        if let Ok(w) = w {
            let paid = w.create_action(payment_of(1_000, true, true), APP).await;
            assert!(paid.unwrap_err().to_string().contains(WAY_OUT));
            let listed = w.list_outputs(json(r#"{"basket":"default"}"#), APP).await;
            assert!(listed.unwrap_err().to_string().contains(WAY_OUT));
        }

        // The monitor: no task runs or is set up, by either way to run it.
        let monitor = Monitor::new(Arc::new(s.clone()), Arc::new(unspent()));
        assert!(refused(monitor.run_once().await, SHARED));
        assert!(refused(monitor.start().await, SHARED));
        assert!(!monitor.is_running());
        assert_eq!(monitor.health().await.task_count, 0);

        close(s).await;
        assert!(dump(&mut file).await == before, "a row or a table moved");
    }
}

/// EVERY CALL SEES THE FILE'S USERS, a read as a write, and every pass: made
/// as the first call after another program added users to the open store, each
/// is the refusal, the monitor's two doors too, with no service asked and no
/// row moved.
#[tokio::test]
async fn the_first_call_after_a_second_user_is_added_is_refused() {
    let f = Several::new().await;
    let at = At {
        store: f.open().await,
        added: Some(&f),
        given: Default::default(),
    };
    let wrong = calls(&at, &f).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    for start in [false, true] {
        let services = Arc::new(unspent());
        let monitor = Monitor::new(Arc::new(at.next().await), services.clone());
        let ran = match start {
            true => monitor.start().await,
            false => monitor.run_once().await.map(drop),
        };
        assert!(refused(ran, SHARED), "start: {start}");
        assert!(!monitor.is_running());
        assert_eq!(monitor.health().await.task_count, 0);
        assert!(services.call_history().is_empty());
    }
    at.unmoved(&f).await;
}

/// ANOTHER PROGRAM ADDS A SECOND USER WHILE THE STORE IS OPEN. The store
/// serves the wallet it was opened with and no other, whatever its rows say;
/// its next call, by any road, finds the second user, writes nothing and
/// makes it a store of several for every handle of it: from then the way out
/// alone is answered, for both.
#[tokio::test]
async fn a_second_user_added_to_an_open_store_ends_its_writes() {
    type Next = fn(StorageSqlx, Arc<W>, AuthId) -> futures::future::BoxFuture<'static, String>;
    fn told<T>(answer: Result<T, Error>) -> String {
        answer.map_or_else(|e| e.to_string(), |_| "answered".into())
    }
    // Each next write: a payment, one statement alone, a setting of the
    // broadcast memory's, a pass, an opening again of this handle.
    let next: [(&str, Next); 7] = [
        ("pays", |_, w, _| {
            Box::pin(async move {
                let paid = w.create_action(payment_of(1_000, true, true), APP).await;
                paid.map_or_else(|e| e.to_string(), |_| "answered".into())
            })
        }),
        ("sync state", |s, _, a| {
            Box::pin(async move { told(s.find_or_insert_sync_state(&a, "ab", "s").await) })
        }),
        ("one statement", |s, _, _| {
            Box::pin(async move { told(s.log_monitor_event("e", None).await) })
        }),
        ("preference", |s, _, _| {
            Box::pin(async move { told(s.set_broadcast_pref("k", "v").await) })
        }),
        ("proof gate", |s, _, _| {
            Box::pin(async move { told(s.set_max_acceptable_proof_height(1).await) })
        }),
        ("send waiting", |s, _, _| {
            Box::pin(async move { told(s.synchronize_transaction_statuses().await) })
        }),
        ("chunk", |s, _, a| {
            Box::pin(async move {
                // Its own is answered: the way out.
                let chunk = s.get_sync_chunk(args_out(&a.identity_key)).await.unwrap();
                assert!(chunk.proven_tx_reqs.is_some_and(|reqs| !reqs.is_empty()));
                told(s.abort_abandoned(Duration::ZERO).await)
            })
        }),
    ];
    for (name, next) in next {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("w.db").to_str().unwrap().to_string();
        let s = StorageSqlx::open(&path).await.unwrap();
        s.migrate("one", SHARED).await.unwrap();
        s.make_available().await.unwrap();
        let root = bsv_rs::primitives::PrivateKey::from_hex(&"11".repeat(32)).unwrap();
        let first = root.public_key().to_hex();
        let (user, _) = s.find_or_insert_user(&first).await.unwrap();
        let auth = AuthId::with_user_id(&first, user.user_id);
        let w = Arc::new(wallet_of(&root, &s).await);
        fund(&root, &w, SUFFIXES[0]).await;
        fund(&root, &w, SUFFIXES[1]).await;
        let handle = s.clone();

        let mut file = connect(&path).await;
        let second = one_wallet::key("bb");
        add_user(&mut file, 2, &second).await;
        let of_second = "INSERT INTO output_baskets (user_id, name, number_of_desired_utxos, minimum_desired_utxo_value, is_deleted) VALUES (2, 'default', 6, 10000, 0)";
        ::sqlx::raw_sql(of_second).execute(&mut file).await.unwrap();
        let before = dump(&mut file).await;

        // The next call, and from then every call but the way out.
        let answer = next(s.clone(), w.clone(), auth.clone()).await;
        assert!(answer.contains(WAY_OUT), "{name}: {answer}");
        for s in [&s, &handle] {
            let read = s.find_outputs(&auth, Default::default()).await;
            assert!(refused(read, SHARED), "{name}");
            assert!(
                refused(
                    s.broadcast_seen_any(&[])
                        .await
                        .and(s.get_broadcast_pref("k").await),
                    SHARED
                ),
                "{name}"
            );
            assert!(refused(
                s.find_or_insert_sync_state(&auth, SHARED, "s").await,
                SHARED
            ));
            assert!(refused(MonitorStorage::review_status(s).await, SHARED));
            assert!(refused(s.find_user_by_id(2).await, SHARED), "{name}");
            let auth_2 = AuthId::with_user_id(&second, 2);
            let paid = s.create_action(&auth_2, payment_of(1_000, true, false));
            assert!(refused(paid.await, SHARED), "{name}");
            s.make_available().await.unwrap();
            assert!(refused(s.write_tx().await, SHARED), "{name}");
            for who in [&first, &second] {
                let chunk = s.get_sync_chunk(args_out(who)).await.unwrap();
                assert_eq!(&chunk.user.unwrap().identity_key, who, "{name}");
            }
        }
        assert!(dump(&mut file).await == before, "{name}: a row moved");
    }
}

/// A monitor that runs when its store comes to hold a second user ends: at
/// its next write or at another's no task of it is left.
#[tokio::test]
async fn a_running_monitor_ends_with_a_second_user() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db").to_str().unwrap().to_string();
    let s = StorageSqlx::open(&path).await.unwrap();
    s.migrate("one", SHARED).await.unwrap();
    s.make_available().await.unwrap();
    s.find_or_insert_user(&one_wallet::key("aa")).await.unwrap();
    let monitor = Monitor::new(Arc::new(s.clone()), Arc::new(unspent()));
    monitor.start().await.unwrap();
    assert!(monitor.health().await.task_count > 0);
    add_user(&mut connect(&path).await, 2, &one_wallet::key("bb")).await;
    assert!(refused(s.log_monitor_event("e", None).await, SHARED));
    for _ in 0..100 {
        if monitor.health().await.task_count == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!monitor.is_running());
    assert_eq!(monitor.health().await.task_count, 0);
    assert!(refused(monitor.start().await, SHARED));
}

fn args_out(identity: &str) -> RequestSyncChunkArgs {
    RequestSyncChunkArgs {
        from_storage_identity_key: SHARED.into(),
        ..sync_support::args_for(identity)
    }
}

/// The rows `filter` picks of `table`, each without the numbers a store gives
/// and without what a store says of its own passes.
async fn rows(conn: &mut SqliteConnection, table: &str, filter: &str) -> Vec<String> {
    let columns: Vec<String> = ::sqlx::query_scalar("SELECT name FROM pragma_table_info(?)")
        .bind(table)
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    let told = columns.iter().filter(|name| {
        let number =
            name.ends_with("_id") || ["spent_by", "script_offset"].contains(&name.as_str());
        let of_the_request = table == "proven_tx_reqs"
            && ["notify", "history", "input_beef"].contains(&name.as_str());
        !(number || of_the_request || name.ends_with("_at"))
    });
    // The sync writes empty what is null here: the txid and the script of an
    // output not signed yet, and the batch of a request sent alone.
    let cell = |name: &String| match (table, name.as_str()) {
        ("outputs", "txid") => "quote(COALESCE(txid, ''))".to_string(),
        ("proven_tx_reqs", "batch") => "quote(COALESCE(batch, ''))".to_string(),
        ("outputs", "script_length") => "COALESCE(script_length, 0)".to_string(),
        _ => format!("quote(\"{name}\")"),
    };
    let cells: Vec<String> = told.map(cell).collect();
    let sql = format!(
        "SELECT {} FROM {table} WHERE {filter} ORDER BY 1",
        cells.join(" || '|' || ")
    );
    ::sqlx::query_scalar(::sqlx::AssertSqlSafe(sql))
        .fetch_all(conn)
        .await
        .unwrap()
}

/// The rows of `table` that are the user's.
fn owned(table: &str, user: i64) -> String {
    let held = format!("(SELECT txid FROM transactions WHERE user_id = {user})");
    match table {
        "proven_txs" | "proven_tx_reqs" => format!("txid IN {held}"),
        "tx_labels_map" => {
            format!("transaction_id IN (SELECT transaction_id FROM transactions WHERE user_id = {user})")
        }
        "output_tags_map" => {
            format!("output_id IN (SELECT output_id FROM outputs WHERE user_id = {user})")
        }
        _ => format!("user_id = {user}"),
    }
}

/// The numbers under `keys` anywhere in `value`.
fn numbers(value: &Value, keys: &[&str], into: &mut BTreeSet<i64>) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                if keys.contains(&key.as_str()) {
                    let listed = value.as_array().cloned();
                    let all = listed.unwrap_or_else(|| vec![value.clone()]);
                    into.extend(all.iter().filter_map(Value::as_i64));
                }
                numbers(value, keys, into);
            }
        }
        Value::Array(all) => all.iter().for_each(|value| numbers(value, keys, into)),
        _ => {}
    }
}

/// What a user's chunk says of the store: its own rows alone, by number, in
/// what a request notifies and in its history; and of a payment that two
/// users hold, what it is built on and no more.
#[tokio::test]
async fn a_chunk_out_of_a_store_of_several_names_its_users_rows_alone() {
    let f = Several::new().await;
    let s = f.open().await;
    let mut file = f.file().await;
    let mut wrong = Vec::new();
    for (owner, name) in f.owners.iter().zip(["Alice", "Bob", "Carol"]) {
        let chunk = s.get_sync_chunk(args_out(&owner.identity)).await.unwrap();
        let ids: Vec<i64> =
            ::sqlx::query_scalar("SELECT transaction_id FROM transactions WHERE user_id = ?")
                .bind(owner.user_id)
                .fetch_all(&mut file)
                .await
                .unwrap();
        let ids = BTreeSet::from_iter(ids);
        let own_coins: Vec<i64> =
            ::sqlx::query_scalar("SELECT output_id FROM outputs WHERE user_id = ?")
                .bind(owner.user_id)
                .fetch_all(&mut file)
                .await
                .unwrap();
        let own_coins = BTreeSet::from_iter(own_coins);
        for request in chunk.proven_tx_reqs.as_ref().unwrap() {
            for text in [&request.notify, &request.history] {
                let said: Value = json(text);
                let (mut rows, mut users) = (BTreeSet::new(), BTreeSet::new());
                numbers(&said, &["transactionId", "transactionIds"], &mut rows);
                numbers(&said, &["user", "userId"], &mut users);
                users.remove(&owner.user_id);
                let mut coins = BTreeSet::new();
                numbers(&said, &["outputs", "closed"], &mut coins);
                if !rows.is_subset(&ids) || !users.is_empty() || !coins.is_subset(&own_coins) {
                    wrong.push(format!("{name}, {}: {text}", request.txid));
                }
            }
            let beef = request.input_beef.as_deref().unwrap_or_default();
            if name == "Carol" && !beef.is_empty() {
                let beef = bsv_rs::transaction::Beef::from_binary(beef).unwrap();
                if beef.txs().iter().any(|tx| tx.id() == f.beside) {
                    wrong.push(format!("{name}, {}: another payment", request.txid));
                }
            }
        }
        let mine = |user: i64| user == owner.user_id;
        let outputs = chunk.outputs.unwrap();
        assert!(outputs.iter().all(|o| mine(o.user_id)));
        let spent: BTreeSet<i64> = outputs.iter().filter_map(|o| o.spent_by).collect();
        if !spent.is_subset(&ids) {
            wrong.push(format!("{name}: spent by {spent:?}"));
        }
        let listed = chunk.transactions.unwrap();
        assert_eq!(listed.len(), ids.len());
        assert!(listed.iter().all(|t| mine(t.user_id)));
        assert!(chunk.certificates.unwrap().iter().all(|c| mine(c.user_id)));
        assert!(chunk.commissions.unwrap().iter().all(|c| mine(c.user_id)));
        let fields = chunk.certificate_fields.unwrap();
        assert!(fields.iter().all(|c| mine(c.user_id)));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// THE WAY OUT: each wallet of a store of several is copied into a store of
/// its own. Every row of that user is there and no row of another; the copy
/// signs the action it brought, makes, signs and lists as any store of one
/// wallet, runs the monitor's passes, and takes no second identity.
#[tokio::test]
async fn each_wallet_of_a_store_of_several_comes_out_whole_and_works() {
    let f = Several::new().await;
    let mut file = f.file().await;
    let before = dump(&mut file).await;
    let old = Arc::new(f.open().await);
    for (at, owner) in f.owners.iter().enumerate() {
        let (copy_dir, key) = (tempfile::tempdir().unwrap(), format!("{at}").repeat(64));
        let path = copy_dir.path().join("own.db");
        let own = StorageSqlx::open(path.to_str().unwrap()).await.unwrap();
        own.migrate("own", &key).await.unwrap();

        let manager = WalletStorageManager::new(owner.identity.clone(), Some(old.clone()), None);
        manager.make_available().await.unwrap();
        let writer = Arc::new(own.clone());
        manager
            .sync_to_writer(&owner.identity, writer)
            .await
            .unwrap();

        let mut conn = own.writer().acquire().await.unwrap();
        let users: Vec<String> = ::sqlx::query_scalar("SELECT identity_key FROM users")
            .fetch_all(&mut *conn)
            .await
            .unwrap();
        assert_eq!(users, std::slice::from_ref(&owner.identity));
        for table in TABLES {
            let theirs = rows(&mut file, table, &owned(table, owner.user_id)).await;
            assert!(!theirs.is_empty(), "user {at}, {table}");
            let copied = rows(&mut conn, table, "1").await;
            assert_eq!(copied.len(), theirs.len(), "user {at}, {table}");
            for (copied, held) in copied.iter().zip(&theirs) {
                assert_eq!(copied, held, "user {at}, {table}");
            }
        }
        drop(conn);
        close(own).await;

        // Opened alone, as a wallet's store is.
        let own = StorageSqlx::open(path.to_str().unwrap()).await.unwrap();
        own.make_available().await.unwrap();
        let w = wallet_of(&owner.root, &own).await;
        let brought: String =
            ::sqlx::query_scalar("SELECT reference FROM transactions WHERE status = 'unsigned'")
                .fetch_one(own.pool())
                .await
                .unwrap();
        let listed = listed(&w).await;
        assert!(!listed.is_empty(), "user {at}");
        let signable = unsigned(&w, 900).await;
        let sign = SignActionArgs {
            spends: Default::default(),
            reference: bsv_rs::primitives::to_base64(&signable),
            options: None,
        };
        w.sign_action(sign, APP).await.unwrap();
        abort(&w, &brought).await;
        let paid = pay(&w, 800).await;
        let actions = w
            .list_actions(json(r#"{"labels":[],"limit":100}"#), APP)
            .await
            .unwrap();
        assert!(actions.actions.iter().any(|a| a.txid == paid.as_str()));
        let held = "SELECT COUNT(*) FROM transactions WHERE status <> 'failed'";
        let count = sync_support::count(&own, held).await;
        assert_eq!(i64::from(actions.total_actions), count);

        let monitor = Monitor::new(Arc::new(own.clone()), Arc::new(unspent()));
        for (task, result) in monitor.run_once().await.unwrap() {
            let refusal = result.errors.iter().any(|e| e.contains(WAY_OUT));
            assert!(!refusal, "{task:?}: {result:?}");
        }
        assert!(refused(own.find_or_insert_user("02ab").await, &key));
        close(own).await;
    }
    assert!(dump(&mut file).await == before, "the old store moved");
}

/// A TABLE OR AN INDEX IS MADE AS ANY WRITE IS. Into a file that lacks what
/// later versions added, a store that holds several, when it was opened or
/// since, puts nothing, by any call that makes what it lacks. A store of one
/// is given all of it.
#[tokio::test]
async fn a_store_of_several_is_given_no_table_and_no_index() {
    const LATER: &str =
        "DROP TABLE IF EXISTS broadcast_seen; DROP TABLE IF EXISTS broadcast_prefs; \
        DROP TABLE IF EXISTS locked_input_checks; DROP INDEX IF EXISTS idx_transactions_updated_at";
    async fn schema(f: &Several) -> Vec<String> {
        ::sqlx::query_scalar("SELECT name FROM sqlite_master ORDER BY name")
            .fetch_all(&mut f.file().await)
            .await
            .unwrap()
    }
    let f = Several::new().await;
    let whole = schema(&f).await;
    ::sqlx::raw_sql(LATER)
        .execute(&mut f.file().await)
        .await
        .unwrap();
    let lacking = schema(&f).await;
    assert!(lacking.len() < whole.len());
    let mut users = Users::of(&f.path).await;
    let mut wrong = Vec::new();
    for added in [false, true] {
        for call in 0..8 {
            if added {
                users.are(&f.owners[..1]).await;
            }
            let s = f.open().await;
            users.are(&f.owners).await;
            let services = unspent();
            let (name, answer) = match call {
                0 => ("seen", s.record_broadcast_seen("ab", "a", "seen").await),
                1 => ("preference", s.set_broadcast_pref("k", "v").await),
                2 => ("adopt", s.adopt_locked_inputs().await.map(drop)),
                3 => ("pending", s.locked_inputs_pending().await.map(drop)),
                4 => ("next", s.locked_input_next_check(1).await.map(drop)),
                5 => {
                    let asked = s.recheck_locked_inputs(&services, 1, true).await;
                    ("recheck", asked.map(drop))
                }
                6 => ("migrate", s.migrate("again", SHARED).await.map(drop)),
                // Its settings are the way out's.
                _ => ("open", s.make_available().await.map(drop)),
            };
            if name != "open" && !refused(answer, SHARED) {
                wrong.push(format!("added {added}: {name} is no refusal"));
            }
            if schema(&f).await != lacking {
                wrong.push(format!("added {added}: {name} made something"));
                let mut file = f.file().await;
                ::sqlx::raw_sql(LATER).execute(&mut file).await.unwrap();
            }
            close(s).await;
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    users.are(&f.owners[..1]).await;
    let s = f.open().await;
    s.make_available().await.unwrap();
    assert_eq!(schema(&f).await, whole);
}
