//! `WalletStorageManager::set_active` beside a wallet that is receiving and
//! spending: every action accepted beside the switch is on the new active,
//! which offers no coin the old one spent; a switch whose backup did not end
//! leaves the manager on the store that holds everything; the shared
//! services' broadcast memory is the active store's. File stores and
//! loopback mocks; nothing touches the network.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
mod sync_support;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::{
    CreateActionArgs, CreateActionOptions, CreateActionOutput, InternalizeActionArgs,
    WalletInterface,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::services::{Services, ServicesOptions};
use bsv_wallet_toolbox_rs::{
    AuthId, Chain, MonitorStorage, StorageSqlx, Wallet, WalletServices, WalletStorageManager,
    WalletStorageProvider, WalletStorageSync, WalletStorageWriter,
};

use common::{other_lock, paying_derived, payment, wallet_on_manager};
use sync_support::cells::{arm, manager_over, rows, setup, state, Cell, Fails, Role, THIRD};
use sync_support::double::Double;
use sync_support::{count, exec, refusal, store, ALICE, DST, SRC};

type ManagedWallet = Wallet<WalletStorageManager, MockWalletServices>;

const PREFIX: &str = "c3dpdGNoLXByZWZpeA==";
const SUFFIX: &str = "c3dpdGNoLXN1ZmZpeA==";
const ORIGIN: Option<&str> = Some("test.local");
/// Rounds of each run beside a switch, `AT_ONCE` of them at a time.
const ROUNDS: usize = 20;
const AT_ONCE: usize = 4;

/// A file store of `sik` whose row of `identity` names A.
async fn file_store(sik: &str, identity: &str, dir: &Path) -> Arc<StorageSqlx> {
    let path = dir.join(format!("{}.db", &sik[..1]));
    let s = Arc::new(StorageSqlx::open(path.to_str().unwrap()).await.unwrap());
    s.migrate("switch", sik).await.unwrap();
    s.make_available().await.unwrap();
    let (user, _) = s.find_or_insert_user(identity).await.unwrap();
    s.update_user_active_storage(user.user_id, SRC)
        .await
        .unwrap();
    s
}

/// A wallet over a manager of the file stores A (active) and B, which
/// takes `delay_ms` to answer its `set_active`, as a store over a network.
async fn wallet_over(
    root: &PrivateKey,
    dir: &Path,
    delay_ms: u64,
) -> (Arc<ManagedWallet>, Arc<StorageSqlx>, Arc<StorageSqlx>) {
    let identity = root.public_key().to_hex();
    let a = file_store(SRC, &identity, dir).await;
    let b = file_store(DST, &identity, dir).await;
    let mut slow_b = Double::new((*b).clone());
    slow_b.set_active_delay_ms = delay_ms;
    let mgr = WalletStorageManager::new(
        identity,
        Some(a.clone() as Arc<dyn MonitorStorage>),
        Some(vec![Arc::new(slow_b) as Arc<dyn MonitorStorage>]),
    );
    mgr.make_available().await.unwrap();
    let services = MockWalletServices::builder().post_beef_success().build();
    let wallet = Arc::new(wallet_on_manager(root, mgr, services).await);
    (wallet, a, b)
}

/// Receives one payment: its txid, or the refusal.
async fn receive(wallet: &ManagedWallet, root: &PrivateKey) -> Result<String, String> {
    let sender = PrivateKey::random().public_key();
    let (tx, txid) = paying_derived(root, &sender, PREFIX, SUFFIX);
    wallet
        .internalize_action(
            InternalizeActionArgs {
                tx,
                outputs: vec![payment(0, PREFIX, SUFFIX, &sender.to_hex())],
                description: "a payment to the wallet".to_string(),
                labels: None,
                seek_permission: None,
            },
            ORIGIN,
        )
        .await
        .map(|_| txid)
        .map_err(|e| e.to_string())
}

/// Makes one payment: its txid, or the refusal.
async fn pay(wallet: &ManagedWallet) -> Result<String, String> {
    wallet
        .create_action(
            CreateActionArgs {
                description: "a payment from the wallet".to_string(),
                input_beef: None,
                inputs: None,
                outputs: Some(vec![CreateActionOutput {
                    locking_script: other_lock().to_binary(),
                    satoshis: 700,
                    output_description: "a payment".to_string(),
                    basket: None,
                    custom_instructions: None,
                    tags: None,
                }]),
                lock_time: None,
                version: None,
                // A received coin is change under this label (the received rule).
                labels: Some(vec!["underReceivedRule".to_string()]),
                options: Some(CreateActionOptions {
                    accept_delayed_broadcast: Some(false),
                    ..Default::default()
                }),
            },
            ORIGIN,
        )
        .await
        .map(|r| r.txid.unwrap().to_string())
        .map_err(|e| e.to_string())
}

async fn texts(s: &StorageSqlx, sql: &str) -> BTreeSet<String> {
    ::sqlx::query_scalar::<_, String>(::sqlx::AssertSqlSafe(sql.to_string()))
        .fetch_all(s.pool())
        .await
        .unwrap()
        .into_iter()
        .collect()
}

async fn txids(s: &StorageSqlx) -> BTreeSet<String> {
    texts(s, "SELECT txid FROM transactions WHERE txid IS NOT NULL").await
}

/// Runs `round` `ROUNDS` times, `AT_ONCE` side by side, each with its own
/// stores; the answers.
async fn rounds<T, F>(round: impl Fn() -> F) -> Vec<T>
where
    T: Send + 'static,
    F: std::future::Future<Output = T> + Send + 'static,
{
    let mut out = Vec::new();
    while out.len() < ROUNDS {
        let batch: Vec<_> = (0..AT_ONCE.min(ROUNDS - out.len()))
            .map(|_| tokio::spawn(round()))
            .collect();
        for task in batch {
            out.push(task.await.unwrap());
        }
    }
    out
}

/// Payments received in four loops beside one `set_active(B)`: each one the
/// wallet accepted is on B, the new active, with no later backup.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_payment_accepted_beside_a_switch_is_on_the_new_active() {
    let answers = rounds(|| async {
        let dir = tempfile::tempdir().unwrap();
        let root = PrivateKey::random();
        let (wallet, _a, b) = wallet_over(&root, dir.path(), 0).await;
        let stop = Arc::new(AtomicBool::new(false));
        let loops: Vec<_> = (0..4)
            .map(|_| {
                let (wallet, root, stop) = (wallet.clone(), root.clone(), stop.clone());
                tokio::spawn(async move {
                    let mut got = Vec::new();
                    while !stop.load(Ordering::SeqCst) {
                        got.push(receive(&wallet, &root).await);
                    }
                    got
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(60)).await;
        let switched = refusal(&wallet.storage().set_active(DST).await);
        tokio::time::sleep(Duration::from_millis(60)).await;
        stop.store(true, Ordering::SeqCst);
        let mut got = Vec::new();
        for l in loops {
            got.extend(l.await.unwrap());
        }
        let on_b = txids(&b).await;
        let refused = got.iter().filter(|r| r.is_err()).count();
        let accepted: Vec<_> = got.into_iter().flatten().collect();
        let lost = accepted.iter().filter(|t| !on_b.contains(*t)).count();
        (switched, accepted.len(), refused, lost)
    })
    .await;
    println!("WITNESS (switch, accepted, refused, not on B) {answers:?}");
    for (switched, accepted, refused, _) in &answers {
        assert_eq!((switched.as_str(), *refused), ("ok", 0));
        assert!(*accepted > 0);
    }
    assert_eq!(answers.iter().map(|a| a.3).sum::<usize>(), 0);
}

/// Payments made in three loops beside one `set_active(B)`: each one is on
/// B, and B holds as spendable no coin A holds as spent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_coin_spent_beside_a_switch_is_offered_by_the_new_active() {
    let answers = rounds(|| async {
        let dir = tempfile::tempdir().unwrap();
        let root = PrivateKey::random();
        let (wallet, a, b) = wallet_over(&root, dir.path(), 30).await;
        for _ in 0..30 {
            receive(&wallet, &root).await.unwrap();
        }
        let stop = Arc::new(AtomicBool::new(false));
        let loops: Vec<_> = (0..3)
            .map(|_| {
                let (wallet, stop) = (wallet.clone(), stop.clone());
                tokio::spawn(async move {
                    let mut got = Vec::new();
                    while !stop.load(Ordering::SeqCst) {
                        got.extend(pay(&wallet).await);
                    }
                    got
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(40)).await;
        let switched = refusal(&wallet.storage().set_active(DST).await);
        stop.store(true, Ordering::SeqCst);
        let mut paid = Vec::new();
        for l in loops {
            paid.extend(l.await.unwrap());
        }
        let on_b = txids(&b).await;
        let lost = paid.iter().filter(|t| !on_b.contains(*t)).count();
        let coins = |spendable: i64| {
            format!(
                "SELECT txid || '.' || vout FROM outputs WHERE spendable = {spendable} AND txid IS NOT NULL"
            )
        };
        let spent_on_a = texts(&a, &coins(0)).await;
        let offered_by_b = texts(&b, &coins(1)).await;
        let offered = spent_on_a.intersection(&offered_by_b).count();
        (switched, paid.len(), lost, offered)
    })
    .await;
    println!("WITNESS (switch, paid, not on B, spent on A and offered by B) {answers:?}");
    for (switched, paid, _, _) in &answers {
        assert_eq!(switched, "ok");
        assert!(*paid > 0);
    }
    let sum = |f: fn(&(String, usize, usize, usize)) -> usize| answers.iter().map(f).sum::<usize>();
    assert_eq!((sum(|a| a.2), sum(|a| a.3)), (0, 0));
}

/// A switch that failed after A's row was written, then a retry whose backup
/// fails after its first page: every row names B, but B does not hold all
/// that A does. The manager stays on A, not enabled; a retry completes on B
/// with everything.
#[tokio::test]
async fn a_switch_whose_backup_did_not_end_stays_on_the_active_it_had() {
    let cell = Cell {
        n: 2,
        switched: false,
        role: Role::Target,
        fails: Fails::SetActive,
    };
    let (doubles, mgr) = setup(cell).await;
    arm(&doubles[1], Fails::SetActive, true);
    let failed = refusal(&mgr.set_active(DST).await);
    arm(&doubles[1], Fails::SetActive, false);
    // More rows than one page of a sync carries.
    exec(
        &doubles[0].inner,
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1500) \
         INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, \
         lock_time, description, created_at, updated_at) \
         SELECT 1, 'completed', 'r' || i, 0, 5, 1, 0, 'a row of A', \
         '2026-01-01 00:00:00', '2026-01-01 00:00:00' FROM n",
    )
    .await;
    arm(&doubles[1], Fails::SyncLost, true);
    let retried = refusal(&mgr.set_active(DST).await);
    arm(&doubles[1], Fails::SyncLost, false);
    let held = "SELECT COUNT(*) FROM transactions";
    let after = (
        rows(&doubles).await,
        state(&mgr).await,
        count(&doubles[1].inner, held).await,
    );
    let done = refusal(&mgr.set_active(DST).await);
    let end = (state(&mgr).await, count(&doubles[1].inner, held).await);
    println!("WITNESS {failed}; {retried}: {after:?}; retry {done}: {end:?}");
    assert_eq!(failed, "Storage error: B refused set_active");
    assert_eq!(retried, "Storage error: B sync answer lost");
    assert_eq!(after.0, vec!["B".to_string(), "B".to_string()]);
    assert!(after.2 < 1500);
    assert_eq!(after.1, ("A".to_string(), false));
    assert_eq!(done, "ok");
    assert_eq!(end, (("B".to_string(), true), 1500));
}

/// While a backup syncs inside `set_active` no other call reads or writes a
/// store: one made then is answered by the new active.
#[tokio::test]
async fn a_call_made_during_a_switch_is_answered_by_the_new_active() {
    let cell = Cell {
        n: 2,
        switched: false,
        role: Role::Target,
        fails: Fails::SetActive,
    };
    let (doubles, mgr) = setup(cell).await;
    doubles[1].hold_sync.store(true, Ordering::SeqCst);
    let switch = {
        let mgr = mgr.clone();
        tokio::spawn(async move { mgr.set_active(DST).await })
    };
    doubles[1].sync_entered.notified().await;
    let call = {
        let mgr = mgr.clone();
        tokio::spawn(async move {
            mgr.run_as_writer(|active| async move { Ok(active.storage_identity_key()) })
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    let waited = !call.is_finished();
    doubles[1].sync_release.notify_one();
    let switched = refusal(&switch.await.unwrap());
    let answered_by = call.await.unwrap().unwrap();
    println!("WITNESS the call waited {waited}; switch {switched}; answered by {answered_by}");
    assert!(waited);
    assert_eq!(switched, "ok");
    assert_eq!(answered_by, DST);
}

/// A pull that waits behind a switch from B to A hands A, the new active, the
/// name A: the rows agree, and a manager made over the stores after is on A,
/// enabled, and takes `set_active(A)`.
#[tokio::test]
async fn a_pull_queued_behind_a_switch_keeps_the_new_actives_name() {
    let cell = Cell {
        n: 2,
        switched: true,
        role: Role::Active,
        fails: Fails::SetActive,
    };
    let (doubles, mgr) = setup(cell).await;
    doubles[0].hold_sync.store(true, Ordering::SeqCst);
    let switch = {
        let mgr = mgr.clone();
        tokio::spawn(async move { mgr.set_active(SRC).await })
    };
    doubles[0].sync_entered.notified().await;
    let pull = {
        let (mgr, reader) = (mgr.clone(), doubles[1].clone());
        tokio::spawn(async move { mgr.sync_from_reader(ALICE, reader).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    let waited = !pull.is_finished();
    doubles[0].sync_release.notify_one();
    let switched = refusal(&switch.await.unwrap());
    let pulled = refusal(&pull.await.unwrap());
    let after = (rows(&doubles).await, state(&mgr).await);
    let restarted = manager_over(&doubles);
    restarted.make_available().await.unwrap();
    let fresh = state(&restarted).await;
    let again = refusal(&restarted.set_active(SRC).await);
    println!("WITNESS the pull waited {waited}; switch {switched}; pull {pulled}: {after:?}; restarted {fresh:?}, set_active(A) {again}");
    assert!(waited);
    assert_eq!([switched, pulled], ["ok"; 2].map(str::to_string));
    let on_a = ("A".to_string(), true);
    assert_eq!(after, (vec!["A".to_string(); 2], on_a.clone()));
    assert_eq!((fresh, again.as_str()), (on_a, "ok"));
}

/// `update_backups` that waits behind a switch from A to B syncs the backup
/// the switch left, A, and not the one it had when it was called.
#[tokio::test]
async fn update_backups_queued_behind_a_switch_syncs_the_backups_it_left() {
    let cell = Cell {
        n: 2,
        switched: false,
        role: Role::Target,
        fails: Fails::SetActive,
    };
    let (doubles, mgr) = setup(cell).await;
    doubles[1].hold_sync.store(true, Ordering::SeqCst);
    let switch = {
        let mgr = mgr.clone();
        tokio::spawn(async move { mgr.set_active(DST).await })
    };
    doubles[1].sync_entered.notified().await;
    let backups = {
        let mgr = mgr.clone();
        tokio::spawn(async move { mgr.update_backups().await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    doubles[0].syncs.lock().unwrap().clear();
    doubles[1].sync_release.notify_one();
    let switched = refusal(&switch.await.unwrap());
    let log = backups.await.unwrap().unwrap();
    let mut to_a = doubles[0].syncs.lock().unwrap().clone();
    to_a.dedup();
    println!("WITNESS switch {switched}; syncs to A {to_a:?}; {log}");
    assert_eq!(switched, "ok");
    assert_eq!(to_a, vec![(DST.to_string(), SRC.to_string())]);
    assert_eq!(log.matches("syncToWriter complete").count(), 1, "{log}");
}

/// A store of `sik` whose row of ALICE names `active`.
async fn named(sik: &str, active: &str) -> Arc<StorageSqlx> {
    let s = store(sik).await;
    let (user, _) = s.find_or_insert_user(ALICE).await.unwrap();
    s.update_user_active_storage(user.user_id, active)
        .await
        .unwrap();
    s
}

/// A store added whose row names another active conflicts: `set_active` and
/// `update_backups` refuse. A host pulls what the store holds, has the store
/// name the manager's active by its own `set_active`, and calls the
/// manager's: every store then agrees and the backups run.
#[tokio::test]
async fn a_store_added_in_conflict_is_resolved_by_naming_the_active_on_it() {
    let denied = "Access denied: Operation requires active storage";
    let (a, c) = (named(SRC, SRC).await, named(THIRD, THIRD).await);
    sync_support::seed_all(&c, 1, 'c', true, true).await;
    let mgr = WalletStorageManager::new(
        ALICE.to_string(),
        Some(a.clone() as Arc<dyn MonitorStorage>),
        None,
    );
    mgr.make_available().await.unwrap();
    let store = c.clone() as Arc<dyn MonitorStorage>;
    let added = refusal(&mgr.add_wallet_storage_provider(store.clone()).await);
    let before = (
        refusal(&mgr.set_active(SRC).await),
        refusal(&mgr.update_backups().await),
        mgr.is_active_enabled().await,
    );
    let pulled = refusal(&mgr.sync_from_reader(ALICE, store).await);
    let auth = AuthId::with_user_id(ALICE, 1);
    WalletStorageSync::set_active(c.as_ref(), &auth, SRC)
        .await
        .unwrap();
    let own = refusal(&mgr.set_active(SRC).await);
    let after = (
        refusal(&mgr.update_backups().await),
        mgr.is_active_enabled().await,
        count(&a, "SELECT COUNT(*) FROM transactions").await,
    );
    println!("WITNESS added {added}: {before:?}; pulled {pulled}; set_active {own}: {after:?}");
    assert_eq!(before, (denied.to_string(), denied.to_string(), false));
    assert_eq!([added, pulled, own], ["ok"; 3].map(str::to_string));
    assert_eq!(after, ("ok".to_string(), true, 1));
}

/// Where the services' record of a broadcast lands, among `stores`.
async fn lands(services: &Services, stores: &[&Arc<StorageSqlx>], names: &str) -> String {
    let (beef, txid) = common::beef_paying(other_lock());
    let answers = services
        .post_beef(&beef, std::slice::from_ref(&txid))
        .await
        .unwrap();
    assert!(answers.iter().any(|a| a.is_success()), "{answers:?}");
    let mut on = String::new();
    for (s, name) in stores.iter().zip(names.chars()) {
        let sql = "SELECT COUNT(*) FROM broadcast_seen";
        if count(s, sql).await > 0 {
            on.push(name);
        }
        exec(s, "DELETE FROM broadcast_seen").await;
    }
    on
}

/// The services shared by the manager's stores record a broadcast in the
/// active store's memory: with A active, after a switch to B, after a store
/// is added, and after a call back to A.
#[tokio::test]
async fn a_broadcast_is_recorded_in_the_active_stores_memory() {
    let mut server = mockito::Server::new_async().await;
    let (_, txid) = common::beef_paying(other_lock());
    let _mock = server
        .mock("POST", mockito::Matcher::Any)
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(format!(
            r#"{{"txid":"{txid}","txStatus":"SEEN_ON_NETWORK","extraInfo":""}}"#
        ))
        .create_async()
        .await;
    let options = ServicesOptions::mainnet()
        .with_arcade(server.url(), None)
        .with_gorillapool(server.url(), None);
    let services = Arc::new(Services::with_options(Chain::Main, options).unwrap());

    let [a, b, c] = [
        named(SRC, SRC).await,
        named(DST, SRC).await,
        named(THIRD, DST).await,
    ];
    let mgr = WalletStorageManager::new(
        ALICE.to_string(),
        Some(a.clone() as Arc<dyn MonitorStorage>),
        Some(vec![b.clone() as Arc<dyn MonitorStorage>]),
    );
    mgr.make_available().await.unwrap();
    let stores = [&a, &b, &c];

    mgr.set_services(services.clone()).await;
    let first = lands(&services, &stores, "ABC").await;
    mgr.set_active(DST).await.unwrap();
    let switched = lands(&services, &stores, "ABC").await;
    mgr.add_wallet_storage_provider(c.clone() as Arc<dyn MonitorStorage>)
        .await
        .unwrap();
    let added = lands(&services, &stores, "ABC").await;
    mgr.set_active(SRC).await.unwrap();
    let back = lands(&services, &stores, "ABC").await;
    println!("WITNESS a broadcast is recorded on: A active {first}; switched to B {switched}; C added {added}; back to A {back}");
    assert_eq!(
        [first, switched, added, back],
        ["A", "B", "B", "A"].map(str::to_string)
    );
    assert!(WalletStorageProvider::broadcast_memory(&mgr).is_some());
}
