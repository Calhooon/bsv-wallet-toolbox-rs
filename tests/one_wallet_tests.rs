//! A STORE HOLDS ONE WALLET (#981). A second identity is refused on every
//! road that would add one. A file that already holds several, as an earlier
//! version made it, is not opened, and none of it changes (a user that holds
//! nothing is no wallet: `one_wallet_by_holding_tests.rs`). Where another
//! program adds one to the file of an open store, the store's next write is
//! refused with nothing written, and it answers nothing after.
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

use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bsv_rs::wallet::{AbortActionArgs, WalletInterface};
use bsv_wallet_toolbox_rs::monitor::Monitor;
use bsv_wallet_toolbox_rs::services::post_answer::{Said, StatusWord};
use bsv_wallet_toolbox_rs::services::PostBeefResult;
use bsv_wallet_toolbox_rs::storage::entities::*;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{Error, StorageSqlx, WalletStorageManager};
use chrono::Utc;
use several::{add_user, certificate_of, close, connect, dump, Several, Users, SHARED};
use standing::*;

/// What the refusal tells a host whose store holds several.
const COPY: &str = "with the version that wrote it, copy each wallet into a fresh store";

fn json<T: serde::de::DeserializeOwned>(text: &str) -> T {
    serde_json::from_str(text).unwrap()
}

/// Whether `answer` is the refusal, naming the store of `key` and what a host does.
fn refused<T>(answer: Result<T, Error>, key: &str) -> bool {
    answer.is_err_and(|e| {
        let text = e.to_string();
        matches!(e, Error::SharedStore { .. }) && text.contains(key) && text.contains(COPY)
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
/// file: each has its row, and the first to hold something is the store's,
/// the other is refused.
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
            let (one, two) = (one.unwrap().0.user_id, two.unwrap().0.user_id);
            let (a, b) = (AuthId::with_user_id(a, one), AuthId::with_user_id(b, two));
            let (one, two) = tokio::join!(
                first.find_or_insert_sync_state(&a, SHARED, "s"),
                other.find_or_insert_sync_state(&b, SHARED, "s")
            );
            assert!(one.is_ok() != two.is_ok(), "{one:?} {two:?}");
            assert!(refused(one.and(two), SHARED));
            let held = sync_support::count(&first, "SELECT COUNT(*) FROM sync_states").await;
            assert_eq!(held, 1);
        }
    }
}

/// A token of a transaction scope, given by a store of one wallet.
async fn token_of_another() -> TrxToken {
    let store = StorageSqlx::in_memory().await.unwrap();
    store.begin_transaction().await.unwrap()
}

/// The store each call is made on: `ended`, or for each one opened while its
/// file held its first user alone, the other added since.
struct At<'a> {
    f: &'a Several,
    ended: Option<StorageSqlx>,
}

/// What a step of [`ask`] awaits: made and held outside the frame that asks.
type Step<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// The step `make` makes.
fn step<'a, T, F: Future<Output = T> + 'a>(make: impl FnOnce() -> F) -> Step<'a, T> {
    Box::pin(make())
}

impl At<'_> {
    /// The store of the next call, and what its file holds before it.
    fn before(&self) -> Step<'_, (Box<StorageSqlx>, String)> {
        Box::pin(async {
            let store = Box::new(self.next().await);
            let given = dump(&mut self.f.file().await).await;
            (store, given)
        })
    }

    async fn next(&self) -> StorageSqlx {
        match &self.ended {
            Some(store) => store.clone(),
            None => with_a_user_added(self.f).await,
        }
    }

    /// The call is over: it moved no row of the file and made nothing in it.
    fn over<'a>(&'a self, store: Box<StorageSqlx>, given: &'a str, call: &'a str) -> Step<'a, ()> {
        Box::pin(async move {
            if self.ended.is_none() {
                close(*store).await;
            }
            let now = dump(&mut self.f.file().await).await;
            assert!(now == given, "{call} moved a row or a table");
        })
    }
}

/// The store of the first user of `f`, open, and the other added since.
async fn with_a_user_added(f: &Several) -> StorageSqlx {
    let mut users = Users::of(&f.path).await;
    users.are(&f.owners[..1]).await;
    let store = StorageSqlx::open(&f.path).await.unwrap();
    store.make_available().await.unwrap();
    store.set_chain_tracker(Arc::new(Headers)).await;
    WalletStorageProvider::set_services(&store, Arc::new(unspent()));
    users.are(&f.owners).await;
    store
}

/// Collects the names of the calls that answered anything but the refusal.
///
/// An unoptimised build gives every call its own room in the one frame that
/// asks them all, so each future is made in a frame that ends before it is
/// awaited ([`step`]'s, `before`'s and `over`'s) and a box of it is all
/// that stays: one more call costs that frame next to nothing.
macro_rules! ask {
    ($answered:ident, $s:ident = $at:ident, $($call:expr),+ $(,)?) => {$({
        let (store, given) = $at.before().await;
        let $s = &*store;
        let call = stringify!($call);
        if !step(|| async { refused($call.await, SHARED) }).await {
            $answered.push(name_of(call));
        }
        $at.over(store, &given, call).await;
    })+};
}

/// The method a call written out names.
fn name_of(call: &str) -> String {
    let called = call.strip_prefix("s.").unwrap_or(call);
    let name = called.split(['(', ' ', '\n']).next().unwrap();
    name.rsplit("::").next().unwrap().to_string()
}

/// [`answered`]'s calls of `WalletStorageProvider`, in a frame of their own.
async fn of_a_provider(at: &At<'_>, tx: &[u8], txids: &[String]) -> Vec<String> {
    let mut answered = Vec::new();
    ask!(
        answered,
        s = at,
        s.set_received_take(bsv_wallet_toolbox_rs::ReceivedTake::CheckedProof),
        s.received_take(),
        s.host_post(tx, txids),
        s.report_host_post(txids, &[], &[]),
    );
    answered
}

/// [`answered`]'s calls of `WalletStorageReader`, in a frame of their own.
async fn of_a_reader(at: &At<'_>, auth: &AuthId, txid: &str) -> Vec<String> {
    let mut answered = Vec::new();
    ask!(
        answered,
        s = at,
        s.find_certificates(auth, Default::default()),
        s.find_output_baskets(auth, Default::default()),
        s.find_outputs(auth, Default::default()),
        s.find_proven_tx_reqs(Default::default()),
        s.post_record(auth, txid),
        s.received_standing(auth, txid),
        s.received_payments(auth),
        s.sent_standing(auth, txid),
        s.find_transactions(Default::default()),
        s.list_actions(auth, json(r#"{"labels":[]}"#)),
        s.list_certificates(auth, json(r#"{"certifiers":[],"types":[]}"#)),
        s.list_outputs(auth, json(r#"{"basket":"default"}"#)),
    );
    answered
}

/// A purge of all that is over.
fn purge() -> PurgeParams {
    PurgeParams {
        max_age_days: 0,
        purge_completed: true,
        purge_failed: true,
    }
}

/// A purge that asks for nothing.
fn purge_nothing() -> PurgeParams {
    PurgeParams {
        purge_completed: false,
        purge_failed: false,
        ..purge()
    }
}

/// A payment of the second user's to the first.
fn paid_in(f: &Several) -> bsv_rs::wallet::InternalizeActionArgs {
    let paid = common::paying_derived(
        &f.owners[0].root,
        &f.owners[1].root.public_key(),
        PREFIX,
        SUFFIXES[1],
    );
    let sender = f.owners[1].identity.clone();
    bsv_rs::wallet::InternalizeActionArgs {
        tx: paid.0,
        outputs: vec![common::payment(0, PREFIX, SUFFIXES[1], &sender)],
        description: "a payment in".into(),
        labels: None,
        seek_permission: None,
    }
}

/// [`answered`]'s calls of `WalletStorageWriter`, in a frame of their own.
async fn of_a_writer(
    at: &At<'_>,
    f: &Several,
    internalize: &bsv_rs::wallet::InternalizeActionArgs,
) -> Vec<String> {
    let mut answered = Vec::new();
    let auth = &f.owners[0].auth();
    let (user, txid) = (f.owners[0].user_id, &f.mined[..]);
    let outcome = &BroadcastOutcome::Success;
    let process = |is_new_tx: bool| StorageProcessActionArgs {
        is_new_tx,
        is_send_with: !is_new_tx,
        is_no_send: false,
        is_delayed: false,
        reference: is_new_tx.then(|| "any".to_string()),
        txid: is_new_tx.then(|| f.waits.clone()),
        raw_tx: is_new_tx.then(|| one_wallet::raw(None, 1, 1).1),
        send_with: vec![f.waits.clone()],
    };
    let (mut certificate, _) = certificate_of(&f.owners[0]);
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
    let word: &[PostBeefResult] = &[];
    let relinquish = format!(r#"{{"basket":"default","output":"{txid}.0"}}"#);
    let certificate_named = r#"{"type":"dHlwZQ==","serialNumber":"s","certifier":"c"}"#;
    let reference = || AbortActionArgs {
        reference: f.waits.clone(),
    };

    ask!(
        answered,
        s = at,
        s.migrate("another", SHARED),
        s.destroy(),
        s.destroy_for(&f.owners[0].identity),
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
    );
    answered
}

/// [`answered`]'s calls of `WalletStorageWriter` that tidy, in a frame of their own.
async fn of_a_tidying_writer(at: &At<'_>, auth: &AuthId) -> Vec<String> {
    let mut answered = Vec::new();
    ask!(
        answered,
        s = at,
        WalletStorageWriter::review_status(s, auth, Utc::now()),
        WalletStorageWriter::purge_data(s, auth, purge()),
    );
    answered
}

/// [`answered`]'s calls of `WalletStorageSync`, in a frame of their own.
async fn of_a_sync(at: &At<'_>, f: &Several) -> Vec<String> {
    let mut answered = Vec::new();
    let auth = &f.owners[0].auth();
    let args = || sync_support::args_for(&f.owners[0].identity);
    let brought = || chunk_of(&f.owners[0].identity);
    ask!(
        answered,
        s = at,
        s.find_or_insert_sync_state(auth, SHARED, "s"),
        s.set_active(auth, "another"),
        s.process_sync_chunk(args(), brought()),
        s.process_sync_chunk_mapped(args(), brought(), &mut SyncMap::default()),
    );
    answered
}

/// [`answered`]'s calls of `MonitorStorage`, in a frame of their own.
async fn of_a_monitor(at: &At<'_>, f: &Several) -> Vec<String> {
    let mut answered = Vec::new();
    let txid = &f.mined[..];
    let refused = Said {
        word: Some(StatusWord::Rejected),
        ..Said::default()
    };
    ask!(
        answered,
        s = at,
        s.max_acceptable_proof_height(),
        s.set_max_acceptable_proof_height(1),
        s.load_header_tracker_state(),
        s.save_header_tracker_state(&HeaderTrackerState::default()),
        s.claim_task_run("a task", Duration::ZERO, Duration::ZERO),
        s.keep_task_run("a task"),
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
        s.mark_transaction_seen_on_network(&f.waits),
        s.mark_transaction_seen_on_network_by(&f.waits, "a"),
        s.mark_transaction_rejected(&f.waits, false),
        s.mark_transaction_rejected_by(&f.waits, "a", true),
        s.hear_pushed_word(&f.waits, "a", &refused),
        s.queue_competitor_proof_asks(&f.waits, std::slice::from_ref(&f.mined)),
        s.ingest_push_proof(&f.waits, &path_of(&f.waits), HEIGHT, "ab"),
    );
    answered
}

/// [`answered`]'s calls of the store's own, in a frame of their own.
async fn of_the_store(at: &At<'_>, f: &Several) -> Vec<String> {
    let mut answered = Vec::new();
    let auth = &f.owners[0].auth();
    let (user, txid) = (f.owners[0].user_id, &f.mined[..]);
    let txids = &[f.mined.clone()][..];
    let services = unspent();
    ask!(
        answered,
        s = at,
        s.find_user("02ab"),
        s.get_sync_chunk(args_out("02ab")),
        s.release_task_lock("a", "b"),
        s.queue_competitor_proof_asks(&f.waits, &[]),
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
        s.ingest_merkle_proof(&f.waits, &path_of(&f.waits), HEIGHT, "ab", None),
        s.ingest_merkle_proof(&f.waits, b"no path", HEIGHT, "ab", None),
        WalletStorageWriter::purge_data(s, auth, purge_nothing()),
        MonitorStorage::purge_data(s, purge_nothing()),
        s.retire_undeliverable_txid(&services, &f.waits, "invalid"),
        s.retire_poisoned_chain(&services, &f.waits, "invalid", true),
        s.retire_poisoned_chain_from(&services, &f.waits, "invalid", true, 0),
        s.poisoned_root_of(&services, &f.waits, 0),
        s.poisoned_descendants(&f.waits),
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
    answered
}

/// Every read and write of a store, each on the store `at` gives: the names of
/// those that answered anything but the refusal.
async fn answered(at: &At<'_>, f: &Several) -> Vec<String> {
    let mut answered = Vec::new();
    let auth = &f.owners[0].auth();
    let internalize = paid_in(f);
    answered.extend(of_a_reader(at, auth, &f.mined).await);
    answered.extend(of_a_writer(at, f, &internalize).await);
    answered.extend(of_a_provider(at, &internalize.tx, std::slice::from_ref(&f.mined)).await);
    answered.extend(of_a_tidying_writer(at, auth).await);
    answered.extend(of_a_sync(at, f).await);
    answered.extend(of_a_monitor(at, f).await);
    answered.extend(of_the_store(at, f).await);
    answered
}

/// Every file of a folder, by name: its bytes and when it was written.
fn files(folder: &Path) -> BTreeMap<String, (Vec<u8>, std::time::SystemTime)> {
    let entries = std::fs::read_dir(folder).unwrap().map(Result::unwrap);
    entries
        .map(|entry| {
            let written = entry.metadata().unwrap().modified().unwrap();
            let name = entry.file_name().into_string().unwrap();
            (name, (std::fs::read(entry.path()).unwrap(), written))
        })
        .collect()
}

/// Every way to open the file at `path` is the refusal.
async fn refused_by_every_opening(path: &str, case: &str) {
    let options = bsv_wallet_toolbox_rs::storage::sqlx::StorageSqlxOptions::default;
    let url = format!("sqlite:{path}");
    let read_only = format!("{url}?mode=ro");
    let openings = [
        StorageSqlx::open(path).await,
        StorageSqlx::open_with_options(path, options()).await,
        StorageSqlx::new(&url).await,
        StorageSqlx::new_with_options(&url, options()).await,
        StorageSqlx::new(&read_only).await,
        StorageSqlx::new(&format!("{url}?mode=rwc")).await,
    ];
    for (at, opening) in openings.into_iter().enumerate() {
        assert!(refused(opening.map(drop), SHARED), "{case}, opening {at}");
    }
}

/// A FILE THAT HOLDS SEVERAL IS NOT OPENED, by any constructor: the refusal
/// says what to do, and not one byte changes, no file is left beside it. The
/// same for a file as 0.13.10 left it, one kept with a rollback journal, and
/// one no table of which names a store. With one user again it opens.
#[tokio::test]
async fn a_file_that_holds_several_is_not_opened_and_not_changed() {
    let f = Several::new().await;
    let older = "DROP TABLE tx_inputs; DROP TABLE spenders; DROP TABLE action_relations; \
        DROP TABLE output_marks; DROP TABLE action_records; DROP TABLE writer_floor; \
        DROP TABLE broadcast_seen; DROP TABLE broadcast_prefs; DROP TABLE locked_input_checks; \
        DROP INDEX idx_transactions_updated_at";
    for (case, sql) in [
        ("as this version left it", "SELECT 1"),
        ("as an older one did", older),
        ("a rollback journal", "PRAGMA journal_mode = DELETE"),
    ] {
        let mut file = f.file().await;
        ::sqlx::raw_sql(sql).execute(&mut file).await.unwrap();
        ::sqlx::Connection::close(file).await.unwrap();
        let before = files(f.dir.path());
        assert_eq!(before.len(), 1, "{case}");
        refused_by_every_opening(&f.path, case).await;
        assert!(files(f.dir.path()) == before, "{case}: a file changed");
    }
    let mut users = Users::of(&f.path).await;
    users.are(&f.owners[..1]).await;
    let store = StorageSqlx::open(&f.path).await.unwrap();
    store.make_available().await.unwrap();
    let auth = f.owners[0].auth();
    assert!(store.find_outputs(&auth, Default::default()).await.is_ok());
}

/// The second user may be in the journal alone: one a program that stopped
/// left behind, or one that has the file open. It counts, and neither the
/// file nor its journal changes.
#[tokio::test]
async fn a_second_user_in_the_journal_counts() {
    let f = Several::new().await;
    let mut users = Users::of(&f.path).await;
    users.are(&f.owners[..1]).await;
    ::sqlx::raw_sql("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(&mut users.0)
        .await
        .unwrap();
    users.are(&f.owners).await;
    let left = tempfile::tempdir().unwrap();
    let path = left.path().join("several.db");
    let journal = left.path().join("several.db-wal");
    std::fs::copy(&f.path, &path).unwrap();
    std::fs::copy(format!("{}-wal", f.path), &journal).unwrap();
    for (case, folder) in [("open elsewhere", f.dir.path()), ("left", left.path())] {
        let path = folder.join("several.db");
        let mut before = files(folder);
        refused_by_every_opening(path.to_str().unwrap(), case).await;
        let mut after = files(folder);
        // SQLite's index of the journal, which holds nothing of the store.
        before.remove("several.db-shm");
        after.remove("several.db-shm");
        assert!(after == before, "{case}: a file changed");
    }
}

/// The calls that write nothing where there is nothing to write, or answer
/// for want of what they were asked about, on a store whose file has a second
/// user no write has met yet. Every other call is the refusal at once.
const ANSWERED_BEFORE: &[&str] = &[
    "find_certificates",
    "find_output_baskets",
    "find_outputs",
    "find_proven_tx_reqs",
    "post_record",
    "received_standing",
    "received_payments",
    "sent_standing",
    "find_transactions",
    "list_actions",
    "list_certificates",
    "list_outputs",
    "commit_transaction",
    "rollback_transaction",
    "create_action_offering",
    "begin_transaction",
    "received_take",
    "review_status",
    "max_acceptable_proof_height",
    "load_header_tracker_state",
    "find_proven_txs_by_block_hash",
    "find_proven_txs_in_heights",
    "ask_for_proof_next",
    "send_waiting_transactions",
    "abort_abandoned",
    "compact_input_beefs",
    "try_acquire_task_lock",
    "release_task_lock",
    "queue_competitor_proof_asks",
    "find_user_by_id",
    "find_outputs_internal",
    "find_output_by_outpoint",
    "count_change_inputs",
    "find_output_baskets_internal",
    "find_or_create_default_basket",
    "find_certificates_internal",
    "find_certificate_fields",
    "find_proven_tx_reqs_internal",
    "get_proven_or_raw_tx",
    "get_labels_for_transaction_id",
    "get_tags_for_output_id",
    "admin_stats",
    "adopt_unproven_transactions",
    "get_unredeemed_commissions",
    "get_monitor_events",
    "ingest_merkle_proof",
    "purge_data",
    "purge_data",
    "poisoned_root_of",
    "poisoned_descendants",
    "locked_inputs_pending",
    "locked_input_next_check",
    "broadcast_records",
    "broadcast_seen_any",
    "broadcast_seen_for",
    "broadcast_status_of",
    "get_broadcast_pref",
];

/// The calls that touch no row (a scope's token, a task's lock, a proof that
/// is none, a purge or an ask of nothing): a store that has ended answers them.
const ANSWERED_AFTER: &[&str] = &[
    "find_transactions",
    "commit_transaction",
    "rollback_transaction",
    "begin_transaction",
    "try_acquire_task_lock",
    "release_task_lock",
    "queue_competitor_proof_asks",
    "ingest_merkle_proof",
    "purge_data",
    "purge_data",
];

/// ANOTHER PROGRAM ADDS A SECOND USER WHILE THE STORE IS OPEN: whichever call
/// comes first, it writes nothing, and one that would write is the refusal.
#[tokio::test]
async fn the_first_write_after_a_second_user_is_added_is_refused() {
    let f = Several::new().await;
    let at = At { f: &f, ended: None };
    assert_eq!(answered(&at, &f).await, ANSWERED_BEFORE);
}

/// From that write the store answers the refusal to every call, by every
/// handle, those that touch no row aside: its reads, its writes, and the
/// monitor's tasks. Nothing is written by any of them.
#[tokio::test]
async fn a_store_whose_write_met_a_second_user_answers_nothing_after() {
    let f = Several::new().await;
    let store = with_a_user_added(&f).await;
    let auth = f.owners[0].auth();
    let w = wallet_of_open(&f, &store).await;
    // Until then its reads serve the wallet it was opened with, and no other.
    assert!(!listed(&w).await.is_empty());
    let other = f.owners[1].auth();
    let asked = store.find_outputs(&other, Default::default()).await;
    assert!(refused(asked, SHARED));
    assert!(store.find_outputs(&auth, Default::default()).await.is_ok());

    let handle = store.clone();
    let paid = w.create_action(payment_of(1_000, true, true), APP).await;
    assert!(paid.unwrap_err().to_string().contains(COPY));
    let listed = w.list_outputs(json(r#"{"basket":"default"}"#), APP).await;
    assert!(listed.unwrap_err().to_string().contains(COPY));

    let before = dump(&mut f.file().await).await;
    let monitor = Monitor::new(Arc::new(handle.clone()), Arc::new(unspent()));
    for (task, result) in monitor.run_once().await.unwrap() {
        let refusal = result.errors.iter().any(|e| e.contains(COPY));
        assert!(
            refusal || result.items_processed == 0,
            "{task:?}: {result:?}"
        );
    }
    assert!(dump(&mut f.file().await).await == before);

    let ended = Some(handle);
    assert_eq!(answered(&At { f: &f, ended }, &f).await, ANSWERED_AFTER);
}

/// A wallet over an open store, which it writes nothing to.
async fn wallet_of_open(f: &Several, store: &StorageSqlx) -> W {
    let root = f.owners[0].root.clone();
    W::new(Some(root), store.clone(), unspent()).await.unwrap()
}

/// A first transaction of the user `user_id`, which makes it a wallet (#1016).
async fn add_transaction(conn: &mut ::sqlx::SqliteConnection, user_id: i64) {
    ::sqlx::query(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, description) \
         VALUES (?1, 'unsigned', 'of ' || ?1, 1, 'an action')",
    )
    .bind(user_id)
    .execute(conn)
    .await
    .unwrap();
}

/// A store that had no user when it was opened, and has two wallets of another
/// program's before it was asked for one, serves neither.
#[tokio::test]
async fn a_store_opened_empty_serves_neither_of_two_added_since() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db").to_str().unwrap().to_string();
    let store = StorageSqlx::open(&path).await.unwrap();
    store.migrate("one", SHARED).await.unwrap();
    let (a, b) = (one_wallet::key("aa"), one_wallet::key("bb"));
    let mut file = connect(&path).await;
    for (number, who) in [(1, &a), (2, &b)] {
        add_user(&mut file, number, who).await;
        add_transaction(&mut file, number).await;
    }
    let before = dump(&mut file).await;
    for who in [&a, &b] {
        assert!(refused(store.find_user(who).await, SHARED));
        assert!(refused(store.find_or_insert_user(who).await, SHARED));
        let auth = AuthId::with_user_id(who, 1);
        let read = store.find_outputs(&auth, Default::default()).await;
        assert!(refused(read, SHARED));
    }
    assert!(dump(&mut file).await == before);
}

fn args_out(identity: &str) -> RequestSyncChunkArgs {
    RequestSyncChunkArgs {
        from_storage_identity_key: SHARED.into(),
        ..sync_support::args_for(identity)
    }
}

/// A copy of the file of `f` in a folder of its own, kept with a rollback
/// journal.
async fn with_a_rollback_journal(f: &Several, users: &[several::Owner]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("several.db");
    std::fs::copy(&f.path, &path).unwrap();
    let mut file = Users::of(path.to_str().unwrap()).await;
    file.are(users).await;
    ::sqlx::raw_sql("PRAGMA journal_mode = DELETE")
        .execute(&mut file.0)
        .await
        .unwrap();
    ::sqlx::Connection::close(file.0).await.unwrap();
    dir
}

/// Another program inside a write to the file at `path`: some of it is in the
/// file already, and what it replaced is in the journal beside it.
async fn in_a_write(path: &Path) -> ::sqlx::SqliteConnection {
    let mut other = connect(path.to_str().unwrap()).await;
    ::sqlx::raw_sql(
        "PRAGMA cache_size = 2; BEGIN IMMEDIATE; \
         UPDATE transactions SET description = hex(randomblob(4000)); \
         UPDATE proven_tx_reqs SET history = hex(randomblob(9000))",
    )
    .execute(&mut other)
    .await
    .unwrap();
    let journal = std::fs::metadata(path.with_extension("db-journal")).unwrap();
    assert!(journal.len() > 0);
    other
}

fn bytes(folder: &Path) -> BTreeMap<String, Vec<u8>> {
    let files = files(folder).into_iter();
    files.map(|(name, (bytes, _))| (name, bytes)).collect()
}

/// The files of `from` in a folder of their own, as a crash leaves them.
fn left(from: &Path) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (name, bytes) in bytes(from) {
        std::fs::write(dir.path().join(name), bytes).unwrap();
    }
    dir
}

/// A store of several whose last write a crash cut short is refused by every
/// opening, and its file is what SQLite's own recovery leaves: no journal mode
/// set, no table made. A read-only opening, which cannot undo that write, is
/// the refusal too and changes nothing. A store of one opens.
#[tokio::test]
async fn a_write_cut_short_is_undone_and_nothing_else_is_done() {
    let f = Several::new().await;
    let whole = with_a_rollback_journal(&f, &f.owners).await;
    let before = bytes(whole.path());
    let other = in_a_write(&whole.path().join("several.db")).await;
    let cut = left(whole.path());
    drop(other);
    let found = bytes(cut.path());
    assert_eq!(found.len(), 2);

    let recovered = left(cut.path());
    let path = |dir: &tempfile::TempDir| dir.path().join("several.db").display().to_string();
    let mut sqlite = connect(&path(&recovered)).await;
    let users: i64 = ::sqlx::query_scalar("SELECT COUNT(*) FROM users")
        .fetch_one(&mut sqlite)
        .await
        .unwrap();
    assert_eq!(users, 2);
    ::sqlx::Connection::close(sqlite).await.unwrap();
    let recovered = bytes(recovered.path());
    assert!(recovered == before);

    let read_only = StorageSqlx::new(&format!("sqlite:{}?mode=ro", path(&cut))).await;
    assert!(refused(read_only.map(drop), SHARED));
    assert!(bytes(cut.path()) == found);

    for url in ["sqlite:", "sqlite:file:"] {
        let dir = left(cut.path());
        let opened = StorageSqlx::new(&format!("{url}{}", path(&dir))).await;
        assert!(refused(opened.map(drop), SHARED), "{url}");
        assert!(bytes(dir.path()) == recovered, "{url}: a file changed");
        refused_by_every_opening(&path(&dir), url).await;
        assert!(bytes(dir.path()) == recovered, "{url}: a file changed");
    }

    let one = with_a_rollback_journal(&f, &f.owners[..1]).await;
    let other = in_a_write(&one.path().join("several.db")).await;
    let cut = left(one.path());
    drop(other);
    let store = StorageSqlx::open(&path(&cut)).await.unwrap();
    store.make_available().await.unwrap();
    assert!(store
        .find_user(&f.owners[0].identity)
        .await
        .unwrap()
        .is_some());
}

/// A store of several that another program holds is not opened, whenever that
/// program lets go of it, and only that program changes its file.
#[tokio::test]
async fn a_busy_store_is_not_changed_before_its_users_are_counted() {
    let f = Several::new().await;
    // Let go while the users are waited for, and after an opening has given up.
    for (held, counted) in [(1_000, true), (6_500, false)] {
        let dir = with_a_rollback_journal(&f, &f.owners).await;
        let before = bytes(dir.path());
        let path = dir.path().join("several.db");
        let mut other = in_a_write(&path).await;
        let (opened, ()) = tokio::join!(StorageSqlx::open(path.to_str().unwrap()), async {
            tokio::time::sleep(Duration::from_millis(held)).await;
            ::sqlx::raw_sql("ROLLBACK")
                .execute(&mut other)
                .await
                .unwrap();
        });
        ::sqlx::Connection::close(other).await.unwrap();
        match counted {
            true => assert!(refused(opened.map(drop), SHARED)),
            false => assert!(matches!(opened.map(drop), Err(Error::StoreBusy { .. }))),
        }
        assert!(
            bytes(dir.path()) == before,
            "held {held} ms: a file changed"
        );
    }
    let dir = with_a_rollback_journal(&f, &f.owners[..1]).await;
    let path = dir.path().join("several.db");
    let mut other = in_a_write(&path).await;
    let (opened, ()) = tokio::join!(StorageSqlx::open(path.to_str().unwrap()), async {
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        ::sqlx::raw_sql("ROLLBACK")
            .execute(&mut other)
            .await
            .unwrap();
    });
    opened.unwrap();
}

/// A second user in the journal counts where the store is opened by a link to
/// its file: the journal stands beside the file, not beside the link.
#[cfg(unix)]
#[tokio::test]
async fn a_store_opened_by_a_link_is_counted_with_its_journal() {
    let f = Several::new().await;
    let mut users = Users::of(&f.path).await;
    users.are(&f.owners[..1]).await;
    ::sqlx::raw_sql("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(&mut users.0)
        .await
        .unwrap();
    users.are(&f.owners).await;
    let dir = left(f.dir.path());
    std::fs::remove_file(dir.path().join("several.db-shm")).unwrap();
    let links = tempfile::tempdir().unwrap();
    let link = links.path().join("link.db");
    std::os::unix::fs::symlink(dir.path().join("several.db"), &link).unwrap();
    let mut before = bytes(dir.path());
    refused_by_every_opening(link.to_str().unwrap(), "a link").await;
    let mut after = bytes(dir.path());
    before.remove("several.db-shm");
    after.remove("several.db-shm");
    assert!(after == before);
}

/// However long the store's name is, the refusal of an ended store is the
/// typed one, with the whole of the name.
#[tokio::test]
async fn a_long_name_is_told_whole() {
    let words = "a \"name\" + 100% & é? ";
    let name: String = words.chars().cycle().take(4_096).collect();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("w.db").to_str().unwrap().to_string();
    let store = StorageSqlx::open(&path).await.unwrap();
    store.migrate(&name, SHARED).await.unwrap();
    let (a, b) = (one_wallet::key("aa"), one_wallet::key("bb"));
    let (user, _) = store.find_or_insert_user(&a).await.unwrap();
    let mut file = connect(&path).await;
    add_transaction(&mut file, user.user_id).await;
    add_user(&mut file, 2, &b).await;
    add_transaction(&mut file, 2).await;
    let auth = AuthId::with_user_id(&a, user.user_id);
    let told_with = |answer: Result<(), Error>, counted: &str| match answer {
        Err(Error::SharedStore { store }) => {
            assert_eq!(store, format!("{name:?} ({SHARED}{counted})"));
        }
        other => panic!("{other:?}"),
    };
    let told = |answer| told_with(answer, "");
    told(MonitorStorage::set_max_acceptable_proof_height(&store, 1).await);
    told(
        store
            .find_outputs(&auth, Default::default())
            .await
            .map(drop),
    );
    told(
        store
            .clone()
            .list_outputs(&auth, json(r#"{"basket":"default"}"#))
            .await
            .map(drop),
    );
    let counted = "; 2 of its 2 users hold a wallet";
    told_with(StorageSqlx::open(&path).await.map(drop), counted);
}
