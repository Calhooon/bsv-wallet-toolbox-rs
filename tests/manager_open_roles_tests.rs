//! An open of the stores changes the manager's roles only through the
//! partition at its end: while a store being added is opened, and after
//! its open fails, the manager answers on the roles it had. Every wait is
//! bounded.
#![cfg(feature = "sqlite")]

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::WalletStorageManager;

mod sync_support;
use sync_support::cells::*;
use sync_support::*;

const FOURTH: &str = "4444444444444444444444444444444444444444444444444444444444444444";

/// Awaits `f` for at most three seconds: its answer, or the words
/// `no answer` (a call left waiting is part of what a witness reports).
async fn within<F: std::future::Future>(f: F) -> std::result::Result<F::Output, String> {
    tokio::time::timeout(Duration::from_secs(3), f)
        .await
        .map_err(|_| "no answer within 3 s".to_string())
}

/// What the manager answers: a plain write's store, `update_backups`'
/// count of backups and its error, `is_active_enabled`.
async fn answers(mgr: &Arc<WalletStorageManager>) -> (String, String, bool) {
    let write = within(mgr.run_as_writer(|active| async move {
        Ok(name(&active.storage_identity_key()).to_string())
    }))
    .await
    .map(|r| r.unwrap_or_else(|e| e.to_string()))
    .unwrap_or_else(|e| e);
    let backups = within(mgr.update_backups())
        .await
        .map(|r| match r {
            Ok(log) => log.lines().next().unwrap_or_default().to_string(),
            Err(e) => e.to_string(),
        })
        .unwrap_or_else(|e| e);
    let enabled = within(mgr.is_active_enabled()).await.unwrap_or(false);
    (write, backups, enabled)
}

fn synced(doubles: &[Arc<sync_support::double::Double>]) -> usize {
    doubles.iter().map(|d| d.syncs.lock().unwrap().len()).sum()
}

/// A store added whose open is held in its user read: meanwhile a plain
/// write lands on the active, `update_backups` syncs the two backups the
/// manager had and `is_active_enabled` answers true, as `get_stores` does
/// for the active. The held open then fails: the add answers the store's
/// error, the same three answers hold,
/// and `get_stores` lists the store with no key (not open). The next open
/// tries it again and takes it in.
#[tokio::test]
async fn an_add_whose_open_is_held_or_fails_leaves_every_role() {
    let cell = Cell {
        n: 3,
        switched: false,
        role: Role::Active,
        fails: Fails::SetActive,
    };
    let (doubles, mgr) = setup(cell).await;
    let fourth = Arc::new(sync_support::double::Double::new(
        (*store(FOURTH).await).clone(),
    ));
    {
        let (u, _) = fourth.inner.find_or_insert_user(ALICE).await.unwrap();
        fourth
            .inner
            .update_user_active_storage(u.user_id, SRC)
            .await
            .unwrap();
    }
    fourth.hold_user_read.store(true, Ordering::SeqCst);
    let add = {
        let (mgr, fourth) = (mgr.clone(), fourth.clone());
        tokio::spawn(async move {
            mgr.add_wallet_storage_provider(fourth as Arc<dyn MonitorStorage>)
                .await
        })
    };
    bounded(
        "the added store's open reaches its user read",
        fourth.user_read_entered.notified(),
    )
    .await;

    let before = synced(&doubles);
    let held = answers(&mgr).await;
    let held_syncs = synced(&doubles) - before;
    // `get_stores` answers the active's `is_enabled` as `is_active_enabled`.
    let listed_enabled = within(mgr.get_stores())
        .await
        .unwrap_or_default()
        .iter()
        .any(|s| s.is_active && s.is_enabled);

    fourth.refuse_user_reads.store(true, Ordering::SeqCst);
    fourth.user_read_release.notify_one();
    let added = bounded("the add once its store fails", add).await.unwrap();
    let before = synced(&doubles);
    let failed = answers(&mgr).await;
    let failed_syncs = synced(&doubles) - before;
    let stores = within(mgr.get_stores()).await.unwrap_or_default();
    let listed: Vec<String> = stores
        .iter()
        .map(|s| name(&s.storage_identity_key).to_string())
        .collect();
    let available = within(mgr.is_available()).await.unwrap_or(false);

    fourth.refuse_user_reads.store(false, Ordering::SeqCst);
    let again = within(mgr.make_available()).await.map(|r| refusal(&r));
    let again_ok = again == Ok("ok".to_string());
    let backups_after = mgr.get_backup_stores().await.len();
    println!(
        "WITNESS an add held, then failing: while held (write, update_backups, enabled) {held:?}, chunks synced {held_syncs}, get_stores' active enabled {listed_enabled}; add {}; after (write, update_backups, enabled) {failed:?}, chunks synced {failed_syncs}; get_stores {listed:?}; is_available {available}; the next open {again:?}, backups {backups_after}",
        refusal(&added)
    );
    let expected = (
        "A".to_string(),
        "BACKUP CURRENT ACTIVE TO 2 STORES".to_string(),
        true,
    );
    assert_eq!(held, expected);
    assert!(held_syncs >= 2, "{held_syncs}");
    assert_eq!(listed_enabled, held.2);
    assert_eq!(refusal(&added), "Storage error: rows refused the user read");
    assert_eq!(failed, expected);
    assert!(failed_syncs >= 2, "{failed_syncs}");
    assert_eq!(listed, vec!["A", "B", "C", "?"]);
    assert!(stores
        .get(3)
        .is_some_and(|s| s.storage_identity_key.is_empty()));
    assert!(available);
    assert!(again_ok, "{again:?}");
    assert_eq!(backups_after, 3);
}

/// A `set_active` from A to C whose transition has begun (held in B's
/// backup sync), then a store added whose open is held: the transition's
/// backup syncs every backup it had (B and C), completes while the add's
/// open is held, and a row written to A before the switch is read back
/// from C after it. The added store's row names A, so once its open ends
/// it is conflicting, as it would be were it added after the switch.
#[tokio::test]
async fn a_switch_beside_an_add_backs_up_every_backup_it_had() {
    let cell = Cell {
        n: 3,
        switched: false,
        role: Role::Active,
        fails: Fails::SetActive,
    };
    let (doubles, mgr) = setup(cell).await;
    let (uid, _) = doubles[0].inner.find_or_insert_user(ALICE).await.unwrap();
    exec(
        &doubles[0].inner,
        &format!(
            "INSERT INTO output_baskets (user_id,name,number_of_desired_utxos,minimum_desired_utxo_value,created_at,updated_at) VALUES ({},'held-row',6,1000,'2026-01-01 00:00:00','2026-01-01 00:00:00')",
            uid.user_id
        ),
    )
    .await;
    for d in &doubles {
        d.syncs.lock().unwrap().clear();
    }
    doubles[1].hold_sync.store(true, Ordering::SeqCst);
    let mut switch = {
        let mgr = mgr.clone();
        tokio::spawn(async move { mgr.set_active(THIRD).await })
    };
    bounded(
        "the transition's backup sync of B begins",
        doubles[1].sync_entered.notified(),
    )
    .await;

    let fourth = Arc::new(sync_support::double::Double::new(
        (*store(FOURTH).await).clone(),
    ));
    {
        let (u, _) = fourth.inner.find_or_insert_user(ALICE).await.unwrap();
        fourth
            .inner
            .update_user_active_storage(u.user_id, SRC)
            .await
            .unwrap();
    }
    fourth.hold_user_read.store(true, Ordering::SeqCst);
    let add = {
        let (mgr, fourth) = (mgr.clone(), fourth.clone());
        tokio::spawn(async move {
            mgr.add_wallet_storage_provider(fourth as Arc<dyn MonitorStorage>)
                .await
        })
    };
    let reached = within(fourth.user_read_entered.notified()).await.is_ok();
    doubles[1].sync_release.notify_one();
    let early = tokio::time::timeout(Duration::from_secs(3), &mut switch)
        .await
        .ok();
    let ended_while_held = early.is_some();
    let mut writers: Vec<String> = doubles
        .iter()
        .flat_map(|d| d.syncs.lock().unwrap().clone())
        .filter(|(from, _)| from == SRC)
        .map(|(_, to)| name(&to).to_string())
        .collect();
    writers.dedup();
    let on_target = count(
        &doubles[2].inner,
        "SELECT COUNT(*) FROM output_baskets WHERE name = 'held-row'",
    )
    .await;

    fourth.user_read_release.notify_one();
    let switched = match early {
        Some(r) => r.unwrap(),
        None => bounded("set_active once the open ends", switch)
            .await
            .unwrap(),
    };
    let added = bounded("the add", add).await.unwrap();
    let active = mgr
        .get_active_store()
        .await
        .map(|k| name(&k).to_string())
        .map_err(|e| e.to_string());
    let conflicting = mgr.get_conflicting_stores().await;
    let retry = mgr.set_active(THIRD).await;
    println!(
        "WITNESS a switch beside an add: the add's open reached its store {reached}; ended while the open was held {ended_while_held}; A synced to {writers:?}; the row on C {on_target}; set_active {}; add {}; active {active:?}; conflicting {}; a retry {}",
        refusal(&switched),
        refusal(&added),
        conflicting.len(),
        refusal(&retry)
    );
    assert!(reached, "the add waited for the backup's sync");
    assert!(ended_while_held, "the switch waited for the add's open");
    assert_eq!(writers, vec!["B", "C"]);
    assert_eq!(on_target, 1);
    assert_eq!(refusal(&switched), "ok");
    assert_eq!(refusal(&added), "ok");
    assert_eq!(active, Ok("C".to_string()));
    assert_eq!(conflicting, vec![FOURTH.to_string()]);
    assert_eq!(
        refusal(&retry),
        "Access denied: Operation requires active storage"
    );
}

/// A store added whose open never answers: a `set_active` to the active
/// answers unchanged, a `set_active` to a backup completes the switch, and
/// a plain write and `update_backups` answer, none waiting for that open.
/// A manager never opened would wait for it (no roles yet).
#[tokio::test]
async fn a_store_added_that_never_answers_keeps_no_set_active_waiting() {
    let cell = Cell {
        n: 3,
        switched: false,
        role: Role::Active,
        fails: Fails::SetActive,
    };
    let (_doubles, mgr) = setup(cell).await;
    let fourth = Arc::new(sync_support::double::Double::new(
        (*store(FOURTH).await).clone(),
    ));
    fourth.hang_user_reads.store(true, Ordering::SeqCst);
    let add = {
        let (mgr, fourth) = (mgr.clone(), fourth.clone());
        tokio::spawn(async move {
            mgr.add_wallet_storage_provider(fourth as Arc<dyn MonitorStorage>)
                .await
        })
    };
    bounded("the new store is pushed", async {
        while mgr.get_stores().await.len() < 4 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let word = |r: std::result::Result<bsv_wallet_toolbox_rs::Result<String>, String>| match r {
        Ok(Ok(log)) => log.lines().next().unwrap_or_default().to_string(),
        Ok(Err(e)) => e.to_string(),
        Err(e) => e,
    };
    let no_op = word(within(mgr.set_active(SRC)).await);
    let switch = word(within(mgr.set_active(DST)).await);
    let (write, backups, enabled) = answers(&mgr).await;
    let add_waits = !add.is_finished();
    println!(
        "WITNESS a store added that never answers: set_active to the active {no_op}; set_active to B {switch}; write {write}; update_backups {backups}; enabled {enabled}; the add still waiting {add_waits}"
    );
    assert_eq!(no_op, format!("setActive to {SRC} unchanged"));
    assert_eq!(switch, format!("setActive to {DST}"));
    assert_eq!(write, "B");
    assert_eq!(backups, "BACKUP CURRENT ACTIVE TO 2 STORES");
    assert!(enabled);
    assert!(add_waits);
    add.abort();
}

/// A store `sik` whose row of the wallet's user names `active`.
async fn naming(sik: &str, active: &str) -> Arc<bsv_wallet_toolbox_rs::StorageSqlx> {
    let s = store(sik).await;
    let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
    s.update_user_active_storage(u.user_id, active)
        .await
        .unwrap();
    s
}

const DENIED: &str = "Access denied: Operation requires active storage";

/// On B, `set_active(A)` fails at B and leaves the rows A, B; a certificate
/// is then written on B and a store is added. The manager stays on B, not
/// enabled, and still answers the certificate. A store that names B, or A
/// (the switch's other side), joins as a backup, and `set_active` to either
/// store completes with the certificate there.
#[tokio::test]
async fn a_store_added_after_a_failed_switch_never_moves_the_active() {
    let cell = Cell {
        n: 2,
        switched: true,
        role: Role::Active,
        fails: Fails::SetActive,
    };
    for names in [DST, SRC] {
        for to in [SRC, DST] {
            let (doubles, mgr) = setup(cell).await;
            arm(&doubles[1], Fails::SetActive, true);
            let failed = refusal(&mgr.set_active(SRC).await);
            arm(&doubles[1], Fails::SetActive, false);
            let written = plain_write(&doubles, &mgr).await;
            let c = naming(THIRD, names).await;
            let added = refusal(&mgr.add_wallet_storage_provider(c.clone()).await);
            let after = state(&mgr).await;
            let backups = mgr.get_backup_stores().await;
            let auth = mgr.get_auth(false).await.unwrap();
            let seen = mgr
                .find_certificates(&auth, FindCertificatesArgs::default())
                .await
                .unwrap()
                .len();
            let done = refusal(&mgr.set_active(to).await);
            let end = state(&mgr).await;
            let certificates = "SELECT COUNT(*) FROM certificates";
            let on_new = match to {
                SRC => count(&doubles[0].inner, certificates).await,
                _ => count(&doubles[1].inner, certificates).await,
            };
            println!("WITNESS C names {}: {failed}; written on {written:?}; add {added}: {after:?}, seen {seen}; set_active({}) {done}: {end:?}, on it {on_new}", name(names), name(to));
            assert_eq!(failed, "Storage error: B refused set_active");
            assert_eq!(written, vec!["B".to_string()]);
            assert_eq!(added, "ok");
            assert_eq!(after, ("B".to_string(), false));
            assert_eq!(backups, vec![SRC.to_string(), THIRD.to_string()]);
            assert_eq!(seen, 1);
            assert_eq!(done, "ok");
            assert_eq!((end, on_new), ((name(to).to_string(), true), 1));
        }
    }
}

/// As above, the store added naming itself: it conflicts, the manager stays
/// on B, and `set_active` is refused, as with any conflicting store. Once
/// the host has that store name B, `set_active` finishes the switch.
#[tokio::test]
async fn a_conflicting_store_added_after_a_failed_switch_never_moves_the_active() {
    let cell = Cell {
        n: 2,
        switched: true,
        role: Role::Active,
        fails: Fails::SetActive,
    };
    for to in [SRC, DST] {
        let (doubles, mgr) = setup(cell).await;
        arm(&doubles[1], Fails::SetActive, true);
        let failed = refusal(&mgr.set_active(SRC).await);
        arm(&doubles[1], Fails::SetActive, false);
        plain_write(&doubles, &mgr).await;
        let c = naming(THIRD, THIRD).await;
        let added = refusal(&mgr.add_wallet_storage_provider(c.clone()).await);
        let after = (state(&mgr).await, mgr.get_conflicting_stores().await);
        let refused = [
            refusal(&mgr.set_active(DST).await),
            refusal(&mgr.set_active(SRC).await),
        ];
        let still = state(&mgr).await;
        c.set_active(&AuthId::with_user_id(ALICE, 1), DST)
            .await
            .unwrap();
        let done = refusal(&mgr.set_active(to).await);
        let end = state(&mgr).await;
        println!("WITNESS C names C: {failed}; add {added}: {after:?}; set_active(B), (A) {refused:?}: {still:?}; C names B: set_active({}) {done}: {end:?}", name(to));
        let on_b = ("B".to_string(), false);
        assert_eq!(added, "ok");
        assert_eq!(after, (on_b.clone(), vec![THIRD.to_string()]));
        assert_eq!(refused, [DENIED; 2].map(str::to_string));
        assert_eq!(still, on_b);
        assert_eq!(done, "ok");
        assert_eq!(end, (name(to).to_string(), true));
        assert_eq!(rows(&doubles).await, vec![name(to).to_string(); 2]);
    }
}

/// A switch from A to B whose backup did not end: every row names B, which
/// holds a part of A's 1,500 rows. A store added then leaves the manager on
/// A, not enabled; `set_active(B)` finishes the switch and B holds them all.
#[tokio::test]
async fn a_store_added_after_an_unfinished_backup_never_moves_the_active() {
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
    let c = naming(THIRD, DST).await;
    let added = refusal(&mgr.add_wallet_storage_provider(c.clone()).await);
    let held = "SELECT COUNT(*) FROM transactions";
    let after = (state(&mgr).await, count(&doubles[1].inner, held).await);
    let done = word(&mgr.set_active(DST).await);
    let end = (state(&mgr).await, count(&doubles[1].inner, held).await);
    println!("WITNESS {failed}; {retried}; add {added}: {after:?}; set_active(B) {done}: {end:?}");
    assert_eq!(retried, "Storage error: B sync answer lost");
    assert_eq!(added, "ok");
    assert_eq!(after.0, ("A".to_string(), false));
    assert!(after.1 < 1500);
    assert_eq!(done, "ok");
    assert_eq!(end, (("B".to_string(), true), 1500));
}

/// A manager running on A alone, whose row names B; B is added, naming
/// itself. The manager stays on A, not enabled, B conflicting; `set_active`
/// to A is refused, since B may hold what A does not, a failed switch to B
/// before it or not, and `set_active(B)` moves to the store both rows name,
/// what A holds with it.
#[tokio::test]
async fn a_store_the_rows_name_becomes_the_active_by_set_active_alone() {
    let a = naming(SRC, DST).await;
    let b = Arc::new(sync_support::double::Double::new(
        (*naming(DST, DST).await).clone(),
    ));
    seed_all(&a, 1, 'a', true, true).await;
    let mgr = WalletStorageManager::new(ALICE.to_string(), Some(a.clone()), None);
    mgr.make_available().await.unwrap();
    let alone = state(&mgr).await;
    let added = refusal(&mgr.add_wallet_storage_provider(b.clone()).await);
    let after = (state(&mgr).await, mgr.get_conflicting_stores().await);
    let to_a = refusal(&mgr.set_active(SRC).await);
    arm(&b, Fails::SyncLost, true);
    let lost = refusal(&mgr.set_active(DST).await);
    arm(&b, Fails::SyncLost, false);
    let to_a_again = refusal(&mgr.set_active(SRC).await);
    let still = state(&mgr).await;
    let to_b = refusal(&mgr.set_active(DST).await);
    let end = state(&mgr).await;
    let on_b = count(&b.inner, "SELECT COUNT(*) FROM transactions").await;
    println!("WITNESS A alone {alone:?}; add B {added}: {after:?}; set_active(A) {to_a}; set_active(B) {lost}; set_active(A) {to_a_again}: {still:?}; set_active(B) {to_b}: {end:?}, A's rows on B {on_b}");
    let on_a = ("A".to_string(), false);
    assert_eq!((&alone, &still), (&on_a, &on_a));
    assert_eq!(added, "ok");
    assert_eq!(after, (on_a, vec![DST.to_string()]));
    assert_eq!([to_a, to_a_again], [DENIED; 2].map(str::to_string));
    assert_eq!(lost, "Storage error: rows sync answer lost");
    assert_eq!(to_b, "ok");
    assert_eq!((end, on_b), (("B".to_string(), true), 1));
}

/// Two adds whose stores refuse, then an open where the first answers and
/// the second still refuses: the first takes its role all the same, and
/// `set_active` to it carries the active's rows. `set_active` to the second
/// answers its refusal while it refuses, and moves there once it answers.
#[tokio::test]
async fn a_store_that_answers_beside_one_that_refuses_takes_its_role() {
    let cell = Cell {
        n: 2,
        switched: false,
        role: Role::Active,
        fails: Fails::SetActive,
    };
    let (doubles, mgr) = setup(cell).await;
    seed_all(&doubles[0].inner, 1, 'a', true, true).await;
    let mut added = Vec::new();
    for sik in [THIRD, FOURTH] {
        let d = Arc::new(sync_support::double::Double::new(
            (*naming(sik, SRC).await).clone(),
        ));
        d.refuse_user_reads.store(true, Ordering::SeqCst);
        assert!(mgr.add_wallet_storage_provider(d.clone()).await.is_err());
        added.push(d);
    }
    added[0].refuse_user_reads.store(false, Ordering::SeqCst);
    let open = refusal(&mgr.make_available().await);
    let backups = mgr.get_backup_stores().await;
    let to_fourth = refusal(&mgr.set_active(FOURTH).await);
    let to_third = refusal(&mgr.set_active(THIRD).await);
    let on_third = (
        state(&mgr).await,
        count(&added[0].inner, "SELECT COUNT(*) FROM transactions").await,
    );
    println!("WITNESS open {open}; backups {}; set_active(D) {to_fourth}; set_active(C) {to_third}: {on_third:?}", backups.len());
    let refused = "Storage error: rows refused the user read";
    assert_eq!([open.as_str(), &to_fourth], [refused; 2]);
    assert_eq!(to_third, "ok");
    assert_eq!(on_third, (("C".to_string(), true), 1));
    assert_eq!(backups, vec![DST.to_string(), THIRD.to_string()]);
}
