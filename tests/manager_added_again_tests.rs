//! A store is listed once: one added again, after an add dropped at any
//! await or after one that ended, or by another handle with its storage
//! identity key, holds one place and one role, is written once by a backup,
//! and is never synced onto itself. In-memory stores.
#![cfg(feature = "sqlite")]

use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::task::Poll;

use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{StorageSqlx, WalletStorageManager};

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
    let mut wrong = Vec::new();
    let mut check = |what: &str, is: String, want: String| {
        if is != want {
            wrong.push(format!("{what}: {is}, not {want}"));
        }
    };
    let once = format!("{:?}", [("A", 1), ("B", 1), ("C", 1)]);
    check("listed", format!("{:?}", roles(mgr).await), once.clone());
    let backups = mgr.get_backup_stores().await;
    check(
        "backups",
        format!("{:?}", backups.iter().map(|k| name(k)).collect::<Vec<_>>()),
        format!("{:?}", ["B", "C"]),
    );
    check(
        "backup syncs on A",
        backup(mgr).await.to_string(),
        "2".into(),
    );
    for to in [THIRD, SRC] {
        let on = name(to);
        check(
            &format!("set_active({on})"),
            word(&mgr.set_active(to).await),
            "ok".into(),
        );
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
            "2".into(),
        );
    }
    for store in stores {
        for (from, to) in store.syncs.lock().unwrap().iter() {
            if from == to {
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

/// Another handle with a listed store's key, whether that store is open or
/// its add failed: the add answers `Ok` with the listed store open. The
/// handle listed is the one the manager uses; the one given gets no services
/// and no sync.
#[tokio::test]
async fn another_handle_on_a_listed_store_answers_ok_and_is_not_used() {
    for first_fails in [false, true] {
        let (doubles, mgr, _) = before_an_add().await;
        mgr.set_services(Arc::new(MockWalletServices::new())).await;
        let c = naming_a(THIRD).await;
        // A second store of C's key, so what each is given is told apart.
        let (listed, given) = (handle(&c), handle(&*naming_a(THIRD).await));
        listed
            .refuse_user_reads
            .store(first_fails, Ordering::SeqCst);
        let first = refusal(&mgr.add_wallet_storage_provider(listed.clone()).await);
        listed.refuse_user_reads.store(false, Ordering::SeqCst);
        let second = refusal(&mgr.add_wallet_storage_provider(given.clone()).await);
        let wrong = wrong(&mgr, &[&doubles[0], &doubles[1], &listed, &given]).await;
        let synced = [&listed, &given].map(|d| !d.syncs.lock().unwrap().is_empty());
        let services = [&listed, &given].map(|d| d.get_services().is_ok());
        println!("WITNESS first {first}; another handle {second}: {wrong:?}; (listed, given) synced {synced:?}, services {services:?}");
        assert_eq!(first, if first_fails { REFUSED } else { "ok" });
        assert_eq!(second, "ok");
        assert!(wrong.is_empty());
        assert_eq!((synced, services), ([true, false], [true, false]));
    }
}

/// A manager not yet opened: its stores' keys are asked for, so an add of a
/// store it was built with, by the same object or another handle, lists
/// nothing, and a new one is listed. A store that does not answer for its key
/// is the add's answer, and nothing is listed.
#[tokio::test]
async fn an_add_ahead_of_the_first_open_lists_a_store_once() {
    let (a, b, c) = (
        naming_a(SRC).await,
        naming_a(DST).await,
        naming_a(THIRD).await,
    );
    let (one, two, three) = (handle(&a), handle(&b), handle(&c));
    let mgr = manager_over(&[one.clone(), two.clone()]);
    two.hang_make_available.store(true, Ordering::SeqCst);
    let dropped = tokio::select! {
        r = mgr.add_wallet_storage_provider(handle(&b)) => refusal(&r),
        _ = two.make_available_entered.notified() => "dropped".to_string(),
    };
    let after_drop = mgr.get_stores().await.len();
    two.hang_make_available.store(false, Ordering::SeqCst);
    for d in [&handle(&b), &two, &three, &one] {
        let add = mgr.add_wallet_storage_provider(d.clone());
        bounded("an add", add).await.unwrap();
    }
    let wrong = wrong(&mgr, &[&one, &two, &three]).await;
    println!("WITNESS {dropped}, {after_drop} listed; then {wrong:?}");
    assert_eq!((dropped.as_str(), after_drop), ("dropped", 2));
    assert!(wrong.is_empty());
}

/// The manager built over the stores `order` names (A is 0, B 1, C 2), the
/// ones named again by the same object or, with `other`, by another handle.
/// The handles listed, the ones given again and the manager.
async fn built_over(
    order: &[usize],
    other: bool,
) -> (Vec<Arc<Double>>, Vec<Arc<Double>>, WalletStorageManager) {
    let keys = [SRC, DST, THIRD];
    let mut listed = Vec::new();
    for key in keys {
        listed.push(handle(&*naming_a(key).await));
    }
    let (mut given, mut again) = (Vec::new(), Vec::new());
    for (at, &i) in order.iter().enumerate() {
        if other && order[..at].contains(&i) {
            // A second store of that key, so what each is given is told apart.
            again.push(handle(&*naming_a(keys[i]).await));
            given.push(again[again.len() - 1].clone());
        } else {
            given.push(listed[i].clone());
        }
    }
    let mgr = manager_over(&given);
    (listed, again, mgr)
}

/// What `wrong` finds, and each handle given again that the manager synced to
/// or hands its services.
async fn wrong_built(
    mgr: &WalletStorageManager,
    listed: &[Arc<Double>],
    again: &[Arc<Double>],
) -> Vec<String> {
    let all: Vec<_> = listed.iter().chain(again).collect();
    let mut wrong = wrong(mgr, &all).await;
    mgr.set_services(Arc::new(MockWalletServices::new())).await;
    for d in listed {
        if d.get_services().is_err() {
            wrong.push("a listed handle has no services".into());
        }
    }
    for d in again {
        if !d.syncs.lock().unwrap().is_empty() || d.get_services().is_ok() {
            wrong.push("a handle given again is used".into());
        }
    }
    wrong
}

/// A store given to `new` twice, as the active and a backup or twice among
/// the backups: the same object is listed once from the start, another handle
/// from the first open on. The first listing stands.
#[tokio::test]
async fn a_store_given_twice_to_new_is_listed_once() {
    let mut bad = Vec::new();
    for order in [[0, 0, 1, 2], [0, 1, 2, 0], [0, 1, 1, 2], [0, 1, 2, 1]] {
        for other in [false, true] {
            let (listed, again, mgr) = built_over(&order, other).await;
            let built = mgr.get_stores().await.len();
            mgr.make_available().await.unwrap();
            let wrong = wrong_built(&mgr, &listed, &again).await;
            println!("WITNESS {order:?} other handle {other}: built {built}, {wrong:?}");
            if built != if other { 4 } else { 3 } || !wrong.is_empty() {
                bad.push((order, other));
            }
        }
    }
    assert!(bad.is_empty(), "{bad:?}");
}

/// The first open dropped at each await, or failed by a store, then run
/// again; and an add of C ahead of the first open, dropped the same way.
#[tokio::test]
async fn a_store_given_twice_to_new_is_listed_once_after_a_first_open_that_did_not_end() {
    let (mut drops, mut bad) = (0, Vec::new());
    for add in [false, true] {
        let order: &[usize] = if add { &[0, 1, 0, 1] } else { &[0, 1, 0, 1, 2] };
        for polls in 1.. {
            let (listed, again, mgr) = built_over(order, true).await;
            let call = || async {
                if add {
                    mgr.add_wallet_storage_provider(listed[2].clone()).await
                } else {
                    mgr.make_available().await.map(|_| ())
                }
            };
            // At 127 a lock that is free is an await to be dropped at too.
            let ended = dropped_after(polls, 127, call()).await;
            tokio::task::yield_now().await;
            bounded("the call again", call()).await.unwrap();
            let wrong = wrong_built(&mgr, &listed, &again).await;
            if !wrong.is_empty() {
                bad.push((add, polls, wrong));
            }
            if ended {
                break;
            }
            drops += 1;
        }
    }
    // Each store's failure in turn, one given again among them.
    for refuses in 0..5 {
        let (listed, again, mgr) = built_over(&[0, 1, 0, 1, 2], true).await;
        let d = listed.iter().chain(&again).nth(refuses).unwrap();
        d.refuse_user_reads.store(true, Ordering::SeqCst);
        let first = refusal(&mgr.make_available().await);
        d.refuse_user_reads.store(false, Ordering::SeqCst);
        mgr.make_available().await.unwrap();
        let mut wrong = wrong_built(&mgr, &listed, &again).await;
        // A handle given again is not asked for its row.
        if first != if refuses < 3 { REFUSED } else { "ok" } {
            wrong.push(format!("store {refuses} refused: {first}"));
        }
        if !wrong.is_empty() {
            bad.push((false, refuses, wrong));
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

/// An add of C while the first open waits on A: the add asks every store for
/// its key and drops the handles given again, then the open goes on over the
/// stores it had copied out.
#[tokio::test]
async fn an_add_beside_the_first_open_of_stores_given_twice_lists_each_once() {
    let (listed, again, mgr) = built_over(&[0, 1, 0, 1], true).await;
    let (a, c) = (&listed[0], &listed[2]);
    a.hold_make_available.store(true, Ordering::SeqCst);
    let (open, add, _) = bounded("an open and an add", async {
        tokio::join!(
            mgr.make_available(),
            mgr.add_wallet_storage_provider(c.clone()),
            async {
                a.make_available_entered.notified().await;
                while mgr.get_stores().await.len() != 3
                    || c.make_available_calls.load(Ordering::SeqCst) == 0
                {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                a.make_available_release.notify_one();
            }
        )
    })
    .await;
    let wrong = wrong_built(&mgr, &listed, &again).await;
    println!("WITNESS an add beside the open: {open:?} {add:?} {wrong:?}");
    assert!(open.is_ok() && add.is_ok() && wrong.is_empty());
}
