//! The partition against a dropped call, and a call that finds the mark set:
//! these hold the manager's own locks and fields, so they live beside it.

use super::*;
use crate::storage::StorageSqlx;

const ALICE: &str = "02a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90";
const A: &str = "partition-store-a";
const B: &str = "partition-store-b";

/// Two stores whose rows of the user name A; B numbers the user apart (its
/// numbers start at 2), so the user id moves with the active.
async fn manager() -> (Vec<Arc<StorageSqlx>>, WalletStorageManager, i64, i64) {
    let mut stores = Vec::new();
    let mut ids = Vec::new();
    for (sik, from_two) in [(A, false), (B, true)] {
        let s = StorageSqlx::in_memory().await.unwrap();
        s.migrate(sik, sik).await.unwrap();
        s.make_available().await.unwrap();
        if from_two {
            sqlx::query("INSERT INTO sqlite_sequence (name, seq) VALUES ('users', 1)")
                .execute(s.writer())
                .await
                .unwrap();
        }
        let (u, _) = s.find_or_insert_user(ALICE).await.unwrap();
        s.update_user_active_storage(u.user_id, A).await.unwrap();
        ids.push(u.user_id);
        stores.push(Arc::new(s));
    }
    assert_ne!(ids[0], ids[1]);
    let a: Arc<dyn MonitorStorage> = stores[0].clone();
    let b: Arc<dyn MonitorStorage> = stores[1].clone();
    let mgr = WalletStorageManager::new(ALICE.to_string(), Some(a), Some(vec![b]));
    mgr.make_available().await.unwrap();
    (stores, mgr, ids[0], ids[1])
}

/// The fields the partition writes: (active index, backups, conflicting,
/// user id, is_active, cached settings' key).
async fn fields(
    mgr: &WalletStorageManager,
) -> (
    Option<usize>,
    Vec<usize>,
    Vec<usize>,
    Option<i64>,
    Option<bool>,
    String,
) {
    let auth = mgr.auth_id.read().await.clone();
    let key = lock_read(&mgr.cached_settings)
        .unwrap()
        .as_ref()
        .map(|t| t.storage_identity_key.clone())
        .unwrap_or_default();
    (
        *mgr.active_index.read().await,
        mgr.backup_indices.read().await.clone(),
        mgr.conflicting_indices.read().await.clone(),
        auth.user_id,
        auth.is_active,
        key,
    )
}

async fn rows(stores: &[Arc<StorageSqlx>]) -> Vec<Option<String>> {
    let mut out = Vec::new();
    for s in stores {
        out.push(s.find_or_insert_user(ALICE).await.unwrap().0.active_storage);
    }
    out
}

#[tokio::test]
async fn a_call_dropped_inside_the_partition_leaves_every_field_as_it_was() {
    let (stores, mgr, id_a, id_b) = manager().await;
    let old = (
        Some(0),
        vec![1],
        vec![],
        Some(id_a),
        Some(true),
        A.to_string(),
    );
    assert_eq!(fields(&mgr).await, old);
    assert!(mgr.is_available().await);

    // A reader of the auth holds its lock: the partition, the transition's
    // last step, waits on it, and the host's timeout drops the call there.
    let held = mgr.auth_id.read().await;
    let answer = tokio::time::timeout(Duration::from_secs(3), mgr.set_active(B)).await;
    assert!(
        answer.is_err(),
        "set_active answered while the auth was held"
    );
    drop(held);

    // Every store's row was written: the call was inside the partition.
    let both_b = vec![Some(B.to_string()), Some(B.to_string())];
    assert_eq!(rows(&stores).await, both_b);
    let after = fields(&mgr).await;
    eprintln!("WITNESS dropped inside the partition: {after:?}");
    assert_eq!(after, old, "a dropped partition left mixed fields");
    assert!(mgr.is_available().await);
    assert!(!mgr.is_active_enabled().await);

    // A retry: every field and the answer agree with the rows (all B).
    let retry = mgr.set_active(B).await;
    let after = fields(&mgr).await;
    eprintln!("WITNESS retry: {retry:?} {after:?}");
    retry.unwrap();
    assert_eq!(
        after,
        (
            Some(1),
            vec![0],
            vec![],
            Some(id_b),
            Some(true),
            B.to_string()
        )
    );
    assert_eq!(rows(&stores).await, both_b);
    assert!(mgr.is_available().await);
    assert!(mgr.is_active_enabled().await);
    assert_eq!(mgr.get_active_store().await.unwrap(), B);
}

#[tokio::test]
async fn a_call_that_finds_the_mark_set_partitions_from_the_rows() {
    let (stores, mgr, id_a, _) = manager().await;
    let good = (
        Some(0),
        vec![1],
        vec![],
        Some(id_a),
        Some(true),
        A.to_string(),
    );

    // What an earlier call dropped with the mark set may have left: the
    // fields apart from the rows (every row still names A).
    assert!(mgr.is_available().await);
    mgr.set_switch_unfinished(true);
    *mgr.backup_indices.write().await = Vec::new();
    mgr.auth_id.write().await.user_id = Some(id_a + 100);
    *lock_write(&mgr.cached_settings).unwrap() = Some(TableSettings {
        storage_identity_key: B.to_string(),
        ..TableSettings::default()
    });

    let answer = mgr.set_active(A).await.unwrap();
    let after = fields(&mgr).await;
    eprintln!("WITNESS no-op with the mark set: {answer:?} {after:?}");
    assert!(answer.contains("unchanged"), "{answer}");
    assert_eq!(
        after, good,
        "the no-op answered from fields it did not rebuild"
    );
    assert_eq!(
        rows(&stores).await,
        vec![Some(A.to_string()), Some(A.to_string())]
    );
    assert!(mgr.is_available().await);
    assert!(mgr.is_active_enabled().await);
}

/// Two rebuilds from different rows: one reads the rows (every row naming
/// A) and waits on the index lock (held by a reader here); the rows then
/// move to B and a second rebuild reads them. The row write waits for the
/// earlier rebuild's writes (it holds the stores read lock through them),
/// so the earlier writes from the rows as they stood and the later from
/// the new rows: the manager's fields are the newer rows'.
#[tokio::test]
async fn a_rebuild_from_older_rows_never_writes_after_one_from_newer_rows() {
    let (_stores, mgr, _, id_b) = manager().await;
    let mgr = Arc::new(mgr);
    let held = mgr.active_index.read().await;
    let older = {
        let mgr = mgr.clone();
        tokio::spawn(async move { mgr.partition().await })
    };
    tokio::task::yield_now().await;

    // The rows move to B (as a re-read of the stores would leave them).
    let move_rows = |mgr: Arc<WalletStorageManager>| async move {
        for store in mgr.stores.write().await.iter_mut() {
            store.user.as_mut().unwrap().active_storage = Some(B.to_string());
        }
    };
    let moved = tokio::spawn(move_rows(mgr.clone()));
    let early = tokio::time::timeout(Duration::from_millis(300), async {
        while !moved.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok();
    drop(held);
    older.await.unwrap().unwrap();
    moved.await.unwrap();
    let newer = mgr.partition_on(B).await.unwrap();
    let after = fields(&mgr).await;
    eprintln!(
        "WITNESS two rebuilds: rows moved while the older waited: {early}; {} {after:?}",
        newer.storage_identity_key
    );
    assert!(
        !early,
        "a row moved between a rebuild's read and its writes"
    );
    assert_eq!(
        after,
        (
            Some(1),
            vec![0],
            vec![],
            Some(id_b),
            Some(true),
            B.to_string()
        )
    );
    assert!(mgr.is_available().await);
    assert!(mgr.is_active_enabled().await);
}

const C: &str = "partition-store-c";

/// The manager over A and B, A holding `rows` transactions, and a store C
/// whose row of the user names A, not yet added.
async fn before_an_add(rows: usize) -> (Arc<StorageSqlx>, WalletStorageManager) {
    let (stores, mgr, id_a, _) = manager().await;
    sqlx::query(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?) \
         INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, version, \
         lock_time, description, created_at, updated_at) \
         SELECT ?, 'completed', 'r' || i, 0, 5, 1, 0, 'a row of A', \
         '2026-01-01 00:00:00', '2026-01-01 00:00:00' FROM n",
    )
    .bind(rows as i64)
    .bind(id_a)
    .execute(stores[0].writer())
    .await
    .unwrap();
    let c = StorageSqlx::in_memory().await.unwrap();
    c.migrate(C, C).await.unwrap();
    c.make_available().await.unwrap();
    let (u, _) = c.find_or_insert_user(ALICE).await.unwrap();
    c.update_user_active_storage(u.user_id, A).await.unwrap();
    (Arc::new(c), mgr)
}

async fn transactions(s: &StorageSqlx) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM transactions")
        .fetch_one(s.pool())
        .await
        .unwrap()
}

/// The open stores that hold no role.
async fn open_with_no_role(mgr: &WalletStorageManager) -> Vec<usize> {
    let (active, backups, conflicting, ..) = fields(mgr).await;
    mgr.open_storages()
        .await
        .into_iter()
        .map(|(i, _)| i)
        .filter(|i| active != Some(*i) && !backups.contains(i) && !conflicting.contains(i))
        .collect()
}

/// An add dropped while its partition waits on a state lock, then
/// `set_active` to the store: it holds every row of the active it replaced.
#[tokio::test]
async fn an_add_dropped_at_its_partition_leaves_no_open_store_without_a_role() {
    let (c, mgr) = before_an_add(1500).await;
    let held = mgr.auth_id.read().await;
    let add = tokio::time::timeout(
        Duration::from_secs(1),
        mgr.add_wallet_storage_provider(c.clone()),
    )
    .await;
    assert!(add.is_err(), "the add answered while the auth was held");
    drop(held);
    let no_role = open_with_no_role(&mgr).await;
    let moved = mgr.set_active(C).await.map(|_| ());
    let on_c = transactions(&c).await;
    let enabled = mgr.is_active_enabled().await;
    eprintln!("WITNESS add dropped at its partition: open with no role {no_role:?}; set_active(C) {moved:?}, enabled {enabled}, {on_c} of 1500 rows on C");
    moved.unwrap();
    assert_eq!(mgr.get_active_store().await.unwrap(), C);
    assert!(enabled);
    assert_eq!(on_c, 1500);
    assert!(no_role.is_empty(), "{no_role:?}");
}

/// Polls `add` until it has answered pending `polls` times, then drops it;
/// whether it ended first. Each poll is left one unit of tokio's budget, so
/// a lock that is free is an await the call can be dropped at too.
async fn dropped_after(polls: usize, add: impl Future<Output = Result<()>>) -> bool {
    let mut add = std::pin::pin!(add);
    let mut pending = 0;
    std::future::poll_fn(|cx| {
        for _ in 0..127 {
            let _ = std::pin::pin!(tokio::task::consume_budget()).poll(cx);
        }
        match add.as_mut().poll(cx) {
            std::task::Poll::Ready(r) => {
                r.unwrap();
                std::task::Poll::Ready(true)
            }
            std::task::Poll::Pending => {
                pending += 1;
                if pending == polls {
                    std::task::Poll::Ready(false)
                } else {
                    std::task::Poll::Pending
                }
            }
        }
    })
    .await
}

/// The add dropped at each await in turn: no open store is without a role,
/// and the next call (`make_available`, or `set_active` to the store) finds
/// the store with one, or not added; a switch to it carries every row.
#[tokio::test]
async fn an_add_dropped_at_any_await_leaves_the_store_with_a_role_or_not_added() {
    const ROWS: usize = 20;
    let (mut listed_drops, mut unlisted_drops) = (0, 0);
    for by_open in [true, false] {
        for polls in 1.. {
            let (c, mgr) = before_an_add(ROWS).await;
            let ended = dropped_after(polls, mgr.add_wallet_storage_provider(c.clone())).await;
            tokio::task::yield_now().await;
            let at = format!("dropped at pending poll {polls}, by_open {by_open}");
            assert!(open_with_no_role(&mgr).await.is_empty(), "{at}");
            let listed = mgr.get_stores().await.len() == 3;
            if by_open {
                mgr.make_available().await.unwrap();
                let backups = mgr.get_backup_stores().await;
                assert_eq!(backups.contains(&C.to_string()), listed, "{at}");
            }
            let moved = mgr.set_active(C).await;
            assert_eq!(moved.is_ok(), listed, "{at}: {moved:?}");
            if listed {
                assert_eq!(transactions(&c).await, ROWS as i64, "{at}");
                assert!(mgr.is_active_enabled().await, "{at}");
            }
            if ended {
                break;
            }
            if listed {
                listed_drops += 1;
            } else {
                unlisted_drops += 1;
            }
        }
    }
    eprintln!(
        "WITNESS adds dropped: {unlisted_drops} before the store was listed, {listed_drops} after"
    );
    assert!(unlisted_drops > 0 && listed_drops > 0);
}

/// The add dropped at each await in turn, then the store added again: the
/// manager's list and the services' list hold it once, in one order.
#[tokio::test]
async fn a_store_added_again_after_a_dropped_add_is_in_each_list_once() {
    let mut wrong = Vec::new();
    for polls in 1.. {
        let (c, mgr) = before_an_add(1).await;
        let ended = dropped_after(polls, mgr.add_wallet_storage_provider(c.clone())).await;
        tokio::task::yield_now().await;
        let lists = || async {
            (
                mgr.stores.read().await.len(),
                mgr.lock_service_stores().all.len(),
            )
        };
        let dropped = lists().await;
        mgr.add_wallet_storage_provider(c.clone()).await.unwrap();
        let again = lists().await;
        if dropped.0 != dropped.1 || again != (3, 3) {
            wrong.push((polls, dropped, again));
        }
        if ended {
            break;
        }
    }
    eprintln!("WITNESS (poll, lists after the drop, after the second add) {wrong:?}");
    assert!(wrong.is_empty());
}

/// The identity key and the name are the active store's, and follow it.
#[tokio::test]
async fn the_identity_key_and_the_name_are_the_active_stores() {
    let (_stores, mgr, _, _) = manager().await;
    let named = |mgr: &WalletStorageManager| {
        (
            WalletStorageProvider::storage_identity_key(mgr),
            WalletStorageProvider::storage_name(mgr),
        )
    };
    assert_eq!(named(&mgr), (A.to_string(), A.to_string()));
    mgr.set_active(B).await.unwrap();
    assert_eq!(named(&mgr), (B.to_string(), B.to_string()));

    let none = WalletStorageManager::new(ALICE.to_string(), None, None);
    assert_eq!(named(&none), (String::new(), String::new()));
}
