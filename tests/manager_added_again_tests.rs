//! A store is the object the manager is given, listed once: one added again,
//! after an add dropped at any await or after one that ended, holds one place
//! and one role, is written once by a backup, and is never synced onto
//! itself. Two objects are two stores, one storage identity key or not: each
//! is listed, holds a role and is written by a backup. In-memory stores.
#![cfg(feature = "sqlite")]

use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Poll;

use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{Result, StorageSqlx, WalletStorageManager};

mod sync_support;
use sync_support::cells::*;
use sync_support::double::Double;
use sync_support::*;

/// A manager running on A with the backup B, and C, not added, whose row
/// names A.
async fn before_an_add() -> (Vec<Arc<Double>>, Arc<WalletStorageManager>, Arc<Double>) {
    let cell = Cell {
        n: 2,
        switched: false,
        role: Role::Target,
        fails: Fails::SetActive,
    };
    let (doubles, mgr) = setup(cell).await;
    (doubles, mgr, handle(&*naming_a(THIRD).await))
}

async fn naming_a(sik: &str) -> Arc<StorageSqlx> {
    let s = store(sik).await;
    let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
    s.update_user_active_storage(u.user_id, SRC).await.unwrap();
    s
}

/// A handle of its own on the store.
fn handle(s: &StorageSqlx) -> Arc<Double> {
    Arc::new(Double::new(s.clone()))
}

/// Polls `call` until it has answered pending `polls` times, then drops it;
/// whether it ended first. `burn` units of tokio's budget are spent ahead of
/// each poll: at 127 a lock that is free is an await to be dropped at too.
async fn dropped_after<T>(polls: usize, burn: usize, call: impl Future<Output = T>) -> bool {
    let mut call = std::pin::pin!(call);
    let mut pending = 0;
    std::future::poll_fn(|cx| {
        for _ in 0..burn {
            let _ = std::pin::pin!(tokio::task::consume_budget()).poll(cx);
        }
        match call.as_mut().poll(cx) {
            Poll::Ready(_) => Poll::Ready(true),
            Poll::Pending => {
                pending += 1;
                if pending == polls {
                    Poll::Ready(false)
                } else {
                    Poll::Pending
                }
            }
        }
    })
    .await
}

/// Each listed store's name and how many roles it holds.
async fn roles(mgr: &WalletStorageManager) -> Vec<(&'static str, usize)> {
    mgr.get_stores()
        .await
        .iter()
        .map(|s| {
            let held = [s.is_active, s.is_backup, s.is_conflicting];
            (
                name(&s.storage_identity_key),
                held.into_iter().filter(|r| *r).count(),
            )
        })
        .collect()
}

/// The syncs `update_backups` ran.
async fn backup(mgr: &WalletStorageManager) -> usize {
    let log = mgr.update_backups().await.unwrap();
    log.matches("syncToWriter complete").count()
}

/// What the manager over A, B and C, all listed, answers wrong: nothing when
/// each store is listed once.
async fn wrong(mgr: &WalletStorageManager, stores: &[&Arc<Double>]) -> Vec<String> {
    wrong_listing(mgr, stores, &["A", "B", "C"]).await
}

/// What the manager whose stores are `names`, in that order and A ahead,
/// answers wrong: nothing when each holds one role, each backup is written
/// once and `set_active` moves to a key one store carries and refuses a key
/// two carry.
async fn wrong_listing(
    mgr: &WalletStorageManager,
    stores: &[&Arc<Double>],
    names: &[&str],
) -> Vec<String> {
    let syncs = (names.len() - 1).to_string();
    let one_key_each = (1..names.len()).all(|i| !names[..i].contains(&names[i]));
    let mut wrong = Vec::new();
    let mut check = |what: &str, is: String, want: String| {
        if is != want {
            wrong.push(format!("{what}: {is}, not {want}"));
        }
    };
    let once = format!("{:?}", names.iter().map(|n| (*n, 1)).collect::<Vec<_>>());
    check("listed", format!("{:?}", roles(mgr).await), once.clone());
    let backups = mgr.get_backup_stores().await;
    check(
        "backups",
        format!("{:?}", backups.iter().map(|k| name(k)).collect::<Vec<_>>()),
        format!("{:?}", &names[1..]),
    );
    check(
        "backup syncs on A",
        backup(mgr).await.to_string(),
        syncs.clone(),
    );
    let mut on = "A";
    for to in [THIRD, SRC] {
        let (to, answer) = (name(to), word(&mgr.set_active(to).await));
        let carry = names.iter().filter(|n| **n == to).count();
        let want = if carry > 1 {
            "refused"
        } else if to == on {
            "unchanged"
        } else {
            on = to;
            "ok"
        };
        let shared = format!("is the key of {carry} managed stores");
        let answer = if answer.contains(&shared) {
            "refused".into()
        } else {
            answer
        };
        check(&format!("set_active({to})"), answer, want.into());
        check(
            &format!("state on {on}"),
            format!("{:?}", state(mgr).await),
            format!("{:?}", (on, true)),
        );
        check(
            &format!("roles on {on}"),
            format!("{:?}", roles(mgr).await),
            once.clone(),
        );
        check(
            &format!("backup syncs on {on}"),
            backup(mgr).await.to_string(),
            syncs.clone(),
        );
    }
    for store in stores {
        for (from, to) in store.syncs.lock().unwrap().iter() {
            if one_key_each && from == to {
                wrong.push(format!("{} synced onto itself", name(to)));
            }
        }
    }
    wrong
}

#[tokio::test]
async fn a_store_added_again_after_an_add_dropped_at_any_await_is_listed_once() {
    let (mut drops, mut bad) = (0, Vec::new());
    for burn in [0, 127] {
        for polls in 1.. {
            let (doubles, mgr, c) = before_an_add().await;
            let add = mgr.add_wallet_storage_provider(c.clone());
            let ended = dropped_after(polls, burn, add).await;
            tokio::task::yield_now().await;
            let again = refusal(&mgr.add_wallet_storage_provider(c.clone()).await);
            assert_eq!(again, "ok", "dropped at pending poll {polls}, burn {burn}");
            let wrong = wrong(&mgr, &[&doubles[0], &doubles[1], &c]).await;
            if !wrong.is_empty() {
                bad.push((burn, polls, wrong));
            }
            if ended {
                break;
            }
            drops += 1;
        }
    }
    println!(
        "WITNESS {drops} drop points, wrong after {}: {:?}",
        bad.len(),
        bad.first()
    );
    assert!(drops > 0);
    assert!(bad.is_empty());
}

#[tokio::test]
async fn a_store_added_twice_is_listed_once() {
    let (doubles, mgr, c) = before_an_add().await;
    for _ in 0..2 {
        mgr.add_wallet_storage_provider(c.clone()).await.unwrap();
    }
    // One the manager was built with, too.
    mgr.add_wallet_storage_provider(doubles[1].clone())
        .await
        .unwrap();
    let wrong = wrong(&mgr, &[&doubles[0], &doubles[1], &c]).await;
    println!("WITNESS added twice: {wrong:?}");
    assert!(wrong.is_empty());
}

#[tokio::test]
async fn two_adds_of_one_store_at_once_list_it_once() {
    let (doubles, mgr, c) = before_an_add().await;
    c.hold_user_read.store(true, Ordering::SeqCst);
    let (one, two, _) = bounded("two adds of one store", async {
        tokio::join!(
            mgr.add_wallet_storage_provider(c.clone()),
            mgr.add_wallet_storage_provider(c.clone()),
            async {
                c.user_read_entered.notified().await;
                c.user_read_release.notify_one();
            }
        )
    })
    .await;
    let wrong = wrong(&mgr, &[&doubles[0], &doubles[1], &c]).await;
    println!("WITNESS two adds at once: {one:?} {two:?} {wrong:?}");
    assert!(one.is_ok() && two.is_ok() && wrong.is_empty());
}

/// An add that fails lists the store not open; while the store still refuses,
/// the second add answers its refusal, as the first did, and lists nothing.
#[tokio::test]
async fn a_store_that_refuses_its_open_answers_each_add_the_same() {
    let (doubles, mgr, c) = before_an_add().await;
    c.refuse_user_reads.store(true, Ordering::SeqCst);
    let first = refusal(&mgr.add_wallet_storage_provider(c.clone()).await);
    let second = refusal(&mgr.add_wallet_storage_provider(c.clone()).await);
    let listed = mgr.get_stores().await.len();
    c.refuse_user_reads.store(false, Ordering::SeqCst);
    let third = refusal(&mgr.add_wallet_storage_provider(c.clone()).await);
    let wrong = wrong(&mgr, &[&doubles[0], &doubles[1], &c]).await;
    println!("WITNESS {first}; {second}; listed {listed}; {third}: {wrong:?}");
    assert_eq!([first.as_str(), &second], [REFUSED; 2]);
    assert_eq!((listed, third.as_str()), (3, "ok"));
    assert!(wrong.is_empty());
}

const REFUSED: &str = "Storage error: rows refused the user read";

/// Another object with a listed store's key, whether that store is open or
/// its add failed, is a store of its own: listed beside it, with a role, the
/// services and the backups' rows.
#[tokio::test]
async fn another_store_with_a_listed_stores_key_is_listed_beside_it() {
    for first_fails in [false, true] {
        let (doubles, mgr, _) = before_an_add().await;
        mgr.set_services(Arc::new(MockWalletServices::new())).await;
        let (listed, given) = (
            handle(&*naming_a(THIRD).await),
            handle(&*naming_a(THIRD).await),
        );
        listed
            .refuse_user_reads
            .store(first_fails, Ordering::SeqCst);
        let first = refusal(&mgr.add_wallet_storage_provider(listed.clone()).await);
        listed.refuse_user_reads.store(false, Ordering::SeqCst);
        let second = refusal(&mgr.add_wallet_storage_provider(given.clone()).await);
        let all = [&doubles[0], &doubles[1], &listed, &given];
        let wrong = wrong_listing(&mgr, &all, &["A", "B", "C", "C"]).await;
        let synced = [&listed, &given].map(|d| !d.syncs.lock().unwrap().is_empty());
        let services = [&listed, &given].map(|d| d.get_services().is_ok());
        println!("WITNESS first {first}; another store {second}: {wrong:?}; (listed, given) synced {synced:?}, services {services:?}");
        assert_eq!(first, if first_fails { REFUSED } else { "ok" });
        assert_eq!(second, "ok");
        assert!(wrong.is_empty());
        assert_eq!((synced, services), ([true; 2], [true; 2]));
    }
}

/// `n` transactions of the store's user, dated `day` of January 2026.
async fn fill(s: &StorageSqlx, tag: &str, n: usize, day: usize) {
    exec(
        s,
        &format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {n}) \
             INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
             version, lock_time, description, created_at, updated_at) \
             SELECT 1, 'completed', '{tag}' || i, 0, 5, 1, 0, 'a row', \
             '2026-01-0{day} 00:00:00', '2026-01-0{day} 00:00:00' FROM n"
        ),
    )
    .await;
}

/// Two databases with one storage identity key, 40 rows and 7, given to `new`
/// or added: both are listed, each with its role, and a backup copies the
/// active's rows to the other. After a `set_active` to a third store a backup
/// copies to both, and so it does after a call back, refused.
#[tokio::test]
async fn two_databases_with_one_key_are_two_stores_and_the_backup_copies() {
    let mut seen = Vec::new();
    for add in [false, true] {
        let (a, b, c) = (
            naming_a(SRC).await,
            naming_a(SRC).await,
            naming_a(THIRD).await,
        );
        fill(&a, "a", 40, 1).await;
        fill(&b, "b", 7, 1).await;
        let (da, db, dc) = (handle(&a), handle(&b), handle(&c));
        let mgr = if add {
            manager_over(&[da])
        } else {
            manager_over(&[da, db.clone()])
        };
        mgr.make_available().await.unwrap();
        if add {
            mgr.add_wallet_storage_provider(db).await.unwrap();
        }
        let held: Vec<_> = mgr
            .get_stores()
            .await
            .iter()
            .map(|s| (name(&s.storage_identity_key), s.is_active, s.is_backup))
            .collect();
        let rows = || async {
            let mut rows = Vec::new();
            for s in [&a, &b, &c] {
                rows.push(count(s, "SELECT COUNT(*) FROM transactions").await);
            }
            rows
        };
        let first = (backup(&mgr).await, rows().await);
        mgr.add_wallet_storage_provider(dc).await.unwrap();
        let to_c = word(&mgr.set_active(THIRD).await);
        fill(&c, "c", 3, 2).await;
        let on_c = (backup(&mgr).await, rows().await);
        let to_a = word(&mgr.set_active(SRC).await);
        fill(&c, "d", 2, 3).await;
        let still_c = (backup(&mgr).await, rows().await);
        println!("WITNESS add {add}: {held:?}; backups and rows {first:?}; set_active(C) {to_c} {on_c:?}; set_active(A) {to_a} {still_c:?}");
        seen.push((held, first, to_c, on_c, to_a, still_c));
    }
    for (held, first, to_c, on_c, to_a, still_c) in seen {
        assert_eq!(held, [("A", true, false), ("A", false, true)]);
        assert_eq!(first, (1, vec![40, 47, 0]));
        assert_eq!(to_c, "ok");
        assert!(to_a.contains("is the key of 2 managed stores"));
        assert_eq!(on_c, (2, vec![43, 50, 43]));
        assert_eq!(still_c, (2, vec![45, 52, 45]));
    }
}

/// A manager not yet opened: an add of a store it was built with lists
/// nothing, and a new one is listed. An add dropped while its store does not
/// answer lists nothing.
#[tokio::test]
async fn an_add_ahead_of_the_first_open_lists_a_store_once() {
    let (one, two, three) = (
        handle(&*naming_a(SRC).await),
        handle(&*naming_a(DST).await),
        handle(&*naming_a(THIRD).await),
    );
    let mgr = manager_over(&[one.clone(), two.clone()]);
    two.hang_make_available.store(true, Ordering::SeqCst);
    let dropped = tokio::select! {
        r = mgr.add_wallet_storage_provider(two.clone()) => refusal(&r),
        _ = two.make_available_entered.notified() => "dropped".to_string(),
    };
    let after_drop = mgr.get_stores().await.len();
    two.hang_make_available.store(false, Ordering::SeqCst);
    for d in [&two, &three, &one] {
        let add = mgr.add_wallet_storage_provider(d.clone());
        bounded("an add", add).await.unwrap();
    }
    let wrong = wrong(&mgr, &[&one, &two, &three]).await;
    println!("WITNESS {dropped}, {after_drop} listed; then {wrong:?}");
    assert_eq!((dropped.as_str(), after_drop), ("dropped", 2));
    assert!(wrong.is_empty());
}

/// A manager built over stores some of which are named twice.
struct Built {
    mgr: WalletStorageManager,
    /// The objects given, each once, in the order given.
    stores: Vec<Arc<Double>>,
    /// Their names.
    names: Vec<&'static str>,
}

/// The manager built over the stores `order` names (A is 0, B 1, C 2), the
/// ones named again by the same object or, with `other`, by another store
/// with the same key.
async fn built_over(order: &[usize], other: bool) -> Built {
    let keys = [SRC, DST, THIRD];
    let (mut given, mut stores, mut names) = (Vec::new(), Vec::new(), Vec::new());
    for (at, &i) in order.iter().enumerate() {
        let first = order[..at].iter().position(|&n| n == i);
        if let (Some(first), false) = (first, other) {
            given.push(Arc::clone(&given[first]));
            continue;
        }
        let store = handle(&*naming_a(keys[i]).await);
        given.push(store.clone());
        stores.push(store);
        names.push(name(keys[i]));
    }
    let mgr = manager_over(&given);
    Built { mgr, stores, names }
}

impl Built {
    /// Adds the store.
    async fn add(&self, c: &Arc<Double>) -> Result<()> {
        self.mgr.add_wallet_storage_provider(c.clone()).await
    }

    /// What `wrong_listing` finds, and each store without the services.
    async fn wrong(&self) -> Vec<String> {
        let all: Vec<_> = self.stores.iter().collect();
        let mut wrong = wrong_listing(&self.mgr, &all, &self.names).await;
        self.mgr
            .set_services(Arc::new(MockWalletServices::new()))
            .await;
        for (d, name) in self.stores.iter().zip(&self.names) {
            if d.get_services().is_err() {
                wrong.push(format!("{name} has no services"));
            }
        }
        wrong
    }
}

/// A store given to `new` twice, as the active and a backup or twice among
/// the backups: the same object is listed once, at its earliest place;
/// another store with its key is listed beside it.
#[tokio::test]
async fn an_object_given_twice_to_new_is_listed_once() {
    let mut bad = Vec::new();
    for order in [[0, 0, 1, 2], [0, 1, 2, 0], [0, 1, 1, 2], [0, 1, 2, 1]] {
        for other in [false, true] {
            let built = built_over(&order, other).await;
            let listed = built.mgr.get_stores().await.len();
            built.mgr.make_available().await.unwrap();
            let wrong = built.wrong().await;
            println!("WITNESS {order:?} another store {other}: listed {listed}, {wrong:?}");
            if listed != if other { 4 } else { 3 } || !wrong.is_empty() {
                bad.push((order, other));
            }
        }
    }
    assert!(bad.is_empty(), "{bad:?}");
}

/// The first open dropped at each await, or failed by a store, then run
/// again; and an add of C ahead of the first open, dropped the same way.
#[tokio::test]
async fn stores_given_twice_to_new_are_listed_right_after_a_first_open_that_did_not_end() {
    let (mut drops, mut bad) = (0, Vec::new());
    for add in [false, true] {
        let order: &[usize] = if add { &[0, 1, 0, 1] } else { &[0, 1, 0, 1, 2] };
        for polls in 1.. {
            let mut built = built_over(order, true).await;
            let c = handle(&*naming_a(THIRD).await);
            let call = || async {
                if add {
                    built.add(&c).await
                } else {
                    built.mgr.make_available().await.map(|_| ())
                }
            };
            // At 127 a lock that is free is an await to be dropped at too.
            let ended = dropped_after(polls, 127, call()).await;
            tokio::task::yield_now().await;
            bounded("the call again", call()).await.unwrap();
            if add {
                built.stores.push(c.clone());
                built.names.push("C");
            }
            let wrong = built.wrong().await;
            if !wrong.is_empty() {
                bad.push((add, true, polls, wrong));
            }
            if ended {
                break;
            }
            drops += 1;
        }
    }
    // Each store's failure in turn.
    for (other, stores) in [(false, 3), (true, 5)] {
        for refuses in 0..stores {
            let built = built_over(&[0, 1, 0, 1, 2], other).await;
            let d = &built.stores[refuses];
            d.refuse_user_reads.store(true, Ordering::SeqCst);
            let first = refusal(&built.mgr.make_available().await);
            d.refuse_user_reads.store(false, Ordering::SeqCst);
            built.mgr.make_available().await.unwrap();
            let mut wrong = built.wrong().await;
            if first != REFUSED {
                wrong.push(format!("store {refuses} refused: {first}"));
            }
            if !wrong.is_empty() {
                bad.push((false, other, refuses, wrong));
            }
        }
    }
    println!(
        "WITNESS {drops} drop points, wrong after {}: {:?}",
        bad.len(),
        bad.first()
    );
    assert!(drops > 0);
    assert!(bad.is_empty());
}

/// An add of C while the first open waits on A: C is listed beside the
/// stores the open had copied out, and each takes one role.
#[tokio::test]
async fn an_add_beside_the_first_open_lists_each_store_once() {
    for other in [false, true] {
        let mut built = built_over(&[0, 1, 0, 1], other).await;
        let (a, c) = (built.stores[0].clone(), handle(&*naming_a(THIRD).await));
        built.stores.push(c.clone());
        built.names.push("C");
        a.hold_make_available.store(true, Ordering::SeqCst);
        let (open, add, _) = bounded("an open and an add", async {
            tokio::join!(built.mgr.make_available(), built.add(&c), async {
                a.make_available_entered.notified().await;
                while built.mgr.get_stores().await.len() != built.stores.len() {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                a.make_available_release.notify_one();
            })
        })
        .await;
        let wrong = built.wrong().await;
        println!(
            "WITNESS an add beside the open, another store {other}: {open:?} {add:?} {wrong:?}"
        );
        assert!(open.is_ok() && add.is_ok() && wrong.is_empty());
    }
}

/// A store of that name and key whose row names A.
async fn named(name: &str, sik: &str) -> Arc<Double> {
    let s = StorageSqlx::in_memory().await.unwrap();
    s.migrate(name, sik).await.unwrap();
    s.make_available().await.unwrap();
    let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
    s.update_user_active_storage(u.user_id, SRC).await.unwrap();
    Arc::new(Double::new(s))
}

/// The places of the active and of the stores a backup writes, whether the
/// active is enabled, the stores' rows and the syncs each took.
async fn held(mgr: &WalletStorageManager, stores: &[Arc<Double>]) -> String {
    let listed = mgr.get_stores().await;
    let places = |held: fn(&WalletStorageInfo) -> bool| {
        let places = listed.iter().enumerate().filter(|(_, s)| held(s));
        places.map(|(i, _)| i).collect::<Vec<_>>()
    };
    let syncs: Vec<_> = stores
        .iter()
        .map(|d| d.syncs.lock().unwrap().len())
        .collect();
    format!(
        "active {:?}, backups {:?}, enabled {}, rows {:?}, syncs {syncs:?}",
        places(|s| s.is_active),
        places(|s| s.is_backup),
        mgr.is_active_enabled().await,
        rows(stores).await,
    )
}

/// `set_active` with a key two listed stores carry is refused and changes
/// nothing: the active one of them, neither the active, or the second listed
/// and not open. The key one store carries moves the manager, before and
/// after a refusal.
#[tokio::test]
async fn set_active_refuses_a_key_two_stores_carry() {
    let names = r#""first" (active), "second""#;
    let mut bad = Vec::new();
    for (case, refusal_names) in [
        ("one of them active", names),
        ("the third active", r#""first", "second""#),
        ("the second not open", names),
    ] {
        let stores = [
            named("first", SRC).await,
            named("third", THIRD).await,
            named("second", SRC).await,
        ];
        let mgr = manager_over(&stores[..2]);
        mgr.make_available().await.unwrap();
        let not_open = case == "the second not open";
        stores[2]
            .refuse_user_reads
            .store(not_open, Ordering::SeqCst);
        let add = mgr.add_wallet_storage_provider(stores[2].clone()).await;
        assert_eq!(add.is_err(), not_open);
        if case == "the third active" {
            mgr.set_active(THIRD).await.unwrap();
        }
        let before = held(&mgr, &stores).await;
        let answer = word(&mgr.set_active(SRC).await);
        let after = held(&mgr, &stores).await;
        stores[2].refuse_user_reads.store(false, Ordering::SeqCst);
        let third = word(&mgr.set_active(THIRD).await);
        let on = mgr.get_active_store().await.unwrap();
        println!("WITNESS {case}: {before}; set_active(A) {answer}; {after}; set_active(C) {third}, on {}", name(&on));
        let want = format!(
            "Invalid argument: Storage {SRC} is the key of 2 managed stores: {refusal_names}. \
             set_active chooses a store by its storage identity key: give each store a key of its own"
        );
        if answer != want || after != before || on != THIRD {
            bad.push(case);
        }
    }
    assert!(bad.is_empty(), "{bad:?}");
}
