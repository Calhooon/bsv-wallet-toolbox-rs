//! A store that holds more than one user takes no sync chunk: the chunk is
//! refused whole, `Error::SharedStore`, and nothing is written. A store of
//! one user syncs. What a shared store sends stays its reader's own. A store
//! whose one user has synced with it takes no second, whoever asks; one of
//! several users takes more, and is left by a sync out of it.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/two_users.rs"]
mod two_users;

#[path = "common/roads.rs"]
mod roads;

mod sync_support;

use std::sync::Arc;

use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::ProtoWallet;
use bsv_wallet_toolbox_rs::storage::client::StorageClient;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{Error, StorageSqlx, WalletStorageManager};
use sync_support::{
    active_storage_of, args_for, basket, chunk_for, count, seed_all, store, transaction, ALICE,
    BOB, DST, SRC,
};
use two_users::{key, raw, Fixture, STORE_KEY};

/// Every row of the store, as text.
async fn dump(s: &StorageSqlx) -> String {
    let mut all = String::new();
    let tables: Vec<String> = ::sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )
    .fetch_all(s.pool())
    .await
    .unwrap();
    for table in tables {
        let columns: Vec<String> = ::sqlx::query_scalar("SELECT name FROM pragma_table_info(?)")
            .bind(&table)
            .fetch_all(s.pool())
            .await
            .unwrap();
        for column in columns {
            let sql = format!("SELECT quote(\"{column}\") FROM \"{table}\" NOT INDEXED");
            let cells: Vec<String> = ::sqlx::query_scalar(::sqlx::AssertSqlSafe(sql))
                .fetch_all(s.pool())
                .await
                .unwrap();
            all.push_str(&format!("{table}.{column}: {cells:?}\n"));
        }
    }
    all
}

/// A chunk of `who`'s with rows to write.
fn chunk(who: &str) -> SyncChunk {
    let mut chunk = chunk_for(who);
    chunk.output_baskets = Some(vec![basket(7, "brought")]);
    chunk.transactions = Some(vec![transaction(9, "brought", Some(&"d".repeat(64)))]);
    chunk
}

async fn of_users(users: &[&str]) -> Arc<StorageSqlx> {
    let s = store(DST).await;
    for user in users {
        s.find_or_insert_user(user).await.unwrap();
    }
    s
}

/// The client of a server whose store is `s`.
async fn client(s: &StorageSqlx) -> (StorageClient<ProtoWallet>, mockito::ServerGuard) {
    let (s, auth) = (s.clone(), AuthId::new(ALICE));
    let server = tokio::task::spawn_blocking(move || roads::serve(s, auth));
    let server = server.await.unwrap();
    let wallet = ProtoWallet::new(Some(PrivateKey::random()));
    let client = StorageClient::new_unauthenticated(wallet, server.url());
    (client, server)
}

/// Over the store, a manager and a client of its server: a chunk with rows
/// and the empty one that ends a sync are refused for either user, and one
/// for an identity a store of another user does not hold is refused as the
/// second user's, none made. The refusal is typed on each road, and no row of
/// any table moves.
#[tokio::test]
async fn a_shared_store_refuses_a_chunk_whole() {
    let mut wrong = Vec::new();
    for (users, who) in [
        (&[ALICE, BOB][..], ALICE),
        (&[ALICE, BOB], BOB),
        (&[ALICE, BOB], THIRD_USER),
        (&[BOB], ALICE),
    ] {
        for rows in [true, false] {
            for road in ["store", "manager", "client"] {
                if road == "manager" && !users.contains(&who) {
                    continue; // An opened manager has made its user.
                }
                let s = of_users(users).await;
                let manager = WalletStorageManager::new(who.into(), Some(s.clone()), None);
                if road == "manager" {
                    manager.make_available().await.unwrap();
                }
                let before = dump(&s).await;
                let chunk = if rows { chunk(who) } else { chunk_for(who) };
                let answer = match road {
                    "store" => s.process_sync_chunk(args_for(who), chunk).await,
                    "manager" => manager.process_sync_chunk(args_for(who), chunk).await,
                    _ => {
                        let (client, _server) = client(&s).await;
                        client.process_sync_chunk(args_for(who), chunk).await
                    }
                };
                let moved = dump(&s).await != before;
                if !matches!(answer, Err(Error::SharedStore { .. })) || moved {
                    wrong.push(format!(
                        "{users:?} {who} rows {rows} {road}: {answer:?}, moved {moved}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const THIRD: &str = "3333333333333333333333333333333333333333333333333333333333333333";
const THIRD_USER: &str = "02cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

/// A store of the chunk's user alone takes it, over the three roads.
#[tokio::test]
async fn a_store_of_one_user_takes_its_chunk() {
    for road in ["store", "manager", "client"] {
        let s = of_users(&[ALICE]).await;
        let (args, chunk) = (args_for(ALICE), chunk(ALICE));
        let answer = match road {
            "store" => s.process_sync_chunk(args, chunk).await,
            "manager" => {
                let manager = WalletStorageManager::new(ALICE.into(), Some(s.clone()), None);
                manager.make_available().await.unwrap();
                manager.process_sync_chunk(args, chunk).await
            }
            _ => {
                let (client, _server) = client(&s).await;
                client.process_sync_chunk(args, chunk).await
            }
        };
        assert_eq!(answer.unwrap().inserts, 2, "{road}");
        let held = "SELECT COUNT(*) FROM transactions WHERE reference = 'brought'";
        assert_eq!(count(&s, held).await, 1, "{road}");
    }
}

/// No second user comes between two chunks of one sync: the store refuses the
/// join, and the sync goes on.
#[tokio::test]
async fn no_second_user_comes_between_two_chunks() {
    let s = of_users(&[ALICE]).await;
    let first = s.process_sync_chunk(args_for(ALICE), chunk(ALICE)).await;
    assert_eq!(first.unwrap().inserts, 2);
    let before = dump(&s).await;
    let join = s.find_or_insert_user(BOB).await;
    assert!(refuses(&join, DST), "{join:?}");
    assert_eq!(dump(&s).await, before);
    let next = s
        .process_sync_chunk(args_for(ALICE), chunk_for(ALICE))
        .await;
    assert!(next.unwrap().done);
}

/// The users are counted inside the chunk's own write: a second user whose
/// insert is under way when the chunk comes is seen, whichever lands first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_user_never_lands_inside_a_chunk() {
    for _ in 0..40 {
        let s = of_users(&[ALICE]).await;
        let mut second = s.write_tx().await.unwrap();
        let chunking = {
            let s = s.clone();
            tokio::spawn(async move { s.process_sync_chunk(args_for(ALICE), chunk(ALICE)).await })
        };
        // The chunk is at the store's one writer by now, or on its way.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        ::sqlx::query("INSERT INTO users (identity_key, active_storage, created_at, updated_at) VALUES (?, '', datetime('now'), datetime('now'))")
            .bind(BOB)
            .execute(&mut *second)
            .await
            .unwrap();
        second.commit().await.unwrap();
        let answer = chunking.await.unwrap();
        assert!(
            matches!(answer, Err(Error::SharedStore { .. })),
            "{answer:?}"
        );
        let held = "SELECT COUNT(*) FROM transactions";
        assert_eq!(count(&s, held).await, 0);
    }
}

async fn put_basket(s: &StorageSqlx, name: &str) {
    let user = s.find_user(ALICE).await.unwrap().unwrap().user_id;
    s.find_or_create_default_basket(user).await.unwrap();
    ::sqlx::query("INSERT INTO output_baskets (user_id, name, created_at, updated_at) VALUES (?, ?, datetime('now'), datetime('now'))")
        .bind(user)
        .bind(name)
        .execute(s.writer())
        .await
        .unwrap();
}

/// A manager whose first backup is a shared store answers the refusal, and
/// the backup after it is brought up to date all the same. A switch of the
/// active is refused too: the manager stays on the active it had, enabled,
/// and no store's row names another. So is a sync to or from that store.
#[tokio::test]
async fn a_manager_answers_the_refusal_of_a_backup() {
    let active = store(SRC).await;
    let shared = store(DST).await;
    let own = store(THIRD).await;
    for s in [&active, &shared, &own] {
        let user = s.find_or_insert_user(ALICE).await.unwrap().0;
        s.update_user_active_storage(user.user_id, SRC)
            .await
            .unwrap();
    }
    shared.find_or_insert_user(BOB).await.unwrap();
    put_basket(&active, "to-back-up").await;
    let manager = WalletStorageManager::new(
        ALICE.into(),
        Some(active.clone()),
        Some(vec![shared.clone(), own.clone()]),
    );
    manager.make_available().await.unwrap();
    assert_eq!(manager.get_backup_stores().await.len(), 2);
    let before = dump(&shared).await;
    let held = "SELECT COUNT(*) FROM output_baskets WHERE name = 'to-back-up'";

    let answer = manager.update_backups().await;
    assert!(
        matches!(answer, Err(Error::SharedStore { .. })),
        "{answer:?}"
    );
    assert_eq!(count(&own, held).await, 1, "the backup after it");

    let pushed = manager.sync_to_writer(ALICE, shared.clone()).await;
    assert!(
        matches!(pushed, Err(Error::SharedStore { .. })),
        "{pushed:?}"
    );

    for target in [THIRD, DST] {
        let switched = manager.set_active(target).await;
        assert!(
            matches!(switched, Err(Error::SharedStore { .. })),
            "{switched:?}"
        );
        assert_eq!(manager.get_active_store().await.unwrap(), SRC);
        assert!(manager.is_active_enabled().await, "{target}");
        for s in [&active, &shared, &own] {
            let named = active_storage_of(s, ALICE).await;
            assert_eq!(named.as_deref(), Some(SRC), "{target}");
        }
    }
    assert_eq!(dump(&shared).await, before);

    // The shared store as the active: nothing is pulled into it, and it is
    // still backed up from.
    let over = store(DST).await;
    for who in [ALICE, BOB] {
        over.find_or_insert_user(who).await.unwrap();
    }
    put_basket(&over, "to-back-up").await;
    let manager = WalletStorageManager::new(ALICE.into(), Some(over.clone()), None);
    manager.make_available().await.unwrap();
    let before = dump(&over).await;
    let pulled = manager.sync_from_reader(ALICE, active.clone()).await;
    assert!(
        matches!(pulled, Err(Error::SharedStore { .. })),
        "{pulled:?}"
    );
    assert_eq!(dump(&over).await, before);
    let backup = store("4".repeat(64).as_str()).await;
    manager.sync_to_writer(ALICE, backup.clone()).await.unwrap();
    assert_eq!(count(&backup, held).await, 1);
}

/// The chunk a user reads names that user's transactions alone in a shared
/// request's `notify`, and carries that user's rows.
#[tokio::test]
async fn a_sync_read_names_the_callers_transactions_alone() {
    let f = Fixture::new().await;
    let t = raw(None, 0x71, 5_000);
    let a = f.tx(f.a, &t, "nosend", "a-payment", true).await;
    let b = f.tx(f.b, &t, "sending", "b-payment", true).await;
    f.req(&t, "unsent", &[a, b], 0).await;
    for (who, user, id) in [("aa", f.a, a), ("bb", f.b, b)] {
        let mut args = args_for(&key(who));
        args.from_storage_identity_key = STORE_KEY.into();
        let chunk = f.store.get_sync_chunk(args).await.unwrap();
        let requests = chunk.proven_tx_reqs.unwrap();
        let notify: Vec<_> = requests.iter().map(|r| r.notify.as_str()).collect();
        assert_eq!(notify, [format!("{{\"transactionIds\":[{id}]}}")], "{who}");
        let rows = chunk.transactions.unwrap();
        assert!(rows.iter().all(|t| t.user_id == user), "{who}");
        assert_eq!(rows.len(), 2, "{who}");
    }
}

/// Whether `answer` is the refusal, naming the store of `key`.
fn refuses<T>(answer: &Result<T, Error>, key: &str) -> bool {
    matches!(answer, Err(e @ Error::SharedStore { .. }) if e.to_string().contains(key))
}

/// The store another wallet, Bob's, has backed up to, and that wallet.
async fn synced_by_bob() -> (Arc<StorageSqlx>, WalletStorageManager) {
    let (theirs, bobs) = (store(DST).await, store(THIRD).await);
    let manager = WalletStorageManager::new(BOB.into(), Some(bobs), None);
    manager.sync_to_writer(BOB, theirs.clone()).await.unwrap();
    (theirs, manager)
}

/// The store itself, or a client of its server.
async fn over(
    road: &str,
    s: &Arc<StorageSqlx>,
) -> (Arc<dyn MonitorStorage>, Option<mockito::ServerGuard>) {
    if road == "store" {
        return (s.clone(), None);
    }
    let (client, server) = client(s).await;
    (Arc::new(client), Some(server))
}

/// A store another wallet has synced with refuses a new user in its own
/// write, whichever call asks: the call that makes a user, and a manager's
/// open, add, switch and sync to it, over the store and over a client of its
/// server. No row of any table of the store moves, and the other wallet still
/// backs up to it.
#[tokio::test]
async fn a_store_a_wallet_syncs_with_takes_no_second_user() {
    let mut wrong = Vec::new();
    for road in ["store", "client"] {
        for door in [
            "the call",
            "open alone",
            "open",
            "open as active",
            "add",
            "switch",
            "sync to it",
        ] {
            let (mine, (theirs, bob)) = (store(SRC).await, synced_by_bob().await);
            let (target, _server) = over(road, &theirs).await;
            let before = dump(&theirs).await;
            let over = |active: Arc<dyn MonitorStorage>, backups| {
                WalletStorageManager::new(ALICE.into(), Some(active), backups)
            };
            let answer = match door {
                "the call" => target.find_or_insert_user(ALICE).await.map(drop),
                "open alone" => over(target, None).make_available().await.map(drop),
                "open" => {
                    let manager = over(mine.clone(), Some(vec![target]));
                    manager.make_available().await.map(drop)
                }
                "open as active" => {
                    let manager = over(target, Some(vec![mine.clone()]));
                    manager.make_available().await.map(drop)
                }
                "sync to it" => {
                    let manager = over(mine.clone(), None);
                    manager.sync_to_writer(ALICE, target).await.map(drop)
                }
                _ => {
                    let manager = over(mine.clone(), None);
                    manager.make_available().await.unwrap();
                    let added = manager.add_wallet_storage_provider(target).await;
                    let answer = if door == "add" {
                        added
                    } else {
                        manager.set_active(DST).await.map(drop)
                    };
                    // The manager stays on its own store and serves.
                    assert_eq!(manager.get_active_store().await.unwrap(), SRC);
                    let auth = manager.get_auth(false).await.unwrap();
                    let args = FindOutputBasketsArgs::default();
                    let held = manager.find_output_baskets(&auth, args).await;
                    assert_eq!(held.unwrap().len(), 1, "{road} {door}");
                    if !manager.is_active_enabled().await {
                        wrong.push(format!("{road} {door}: its own store not enabled"));
                    }
                    answer
                }
            };
            let moved = dump(&theirs).await != before;
            if !refuses(&answer, DST) || moved {
                wrong.push(format!("{road} {door}: {answer:?}, moved {moved}"));
            }
            let backed_up = bob.sync_to_writer(BOB, theirs.clone()).await;
            if backed_up.is_err() {
                wrong.push(format!("{road} {door}: then the other's {backed_up:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Writes `who`'s sync state as a chunk of some version left it.
async fn state_left(s: &StorageSqlx, who: &str, name: &str, map: &str) {
    let user = s.find_user(who).await.unwrap().unwrap().user_id;
    let state = "INSERT INTO sync_states (user_id, storage_identity_key, storage_name, status, init, ref_num, sync_map, created_at, updated_at) \
         VALUES (?, ?, ?, 'unknown', 0, 'r', ?, datetime('now'), datetime('now'))";
    let state = ::sqlx::query(state).bind(user).bind(SRC);
    let state = state.bind(name).bind(map);
    state.execute(s.writer()).await.unwrap();
}

/// What says that a user has synced with the store: any sync state of that
/// user there, whatever its name and whether or not a chunk followed. A wallet
/// that has opened a sync with a store has made it its own.
#[tokio::test]
async fn any_sync_state_of_its_user_closes_the_store_to_a_new_user() {
    let mut wrong = Vec::new();
    // What a chunk leaves beside the states, as this version and one that
    // stored no map leave it.
    for (asked_as, chunk_as, closed) in [
        (None, None, false),
        (Some("a store's name"), None, true),
        (Some("sync"), None, true),
        (None, Some("this version"), true),
        (Some("a store's name"), Some("this version"), true),
        (None, Some("sync"), true),
        (None, Some("a store's name"), true),
    ] {
        let left = format!("asked as {asked_as:?}, a chunk of {chunk_as:?}");
        let s = of_users(&[BOB]).await;
        let bob = s.find_user(BOB).await.unwrap().unwrap().user_id;
        let auth = AuthId::with_user_id(BOB, bob);
        if let Some(name) = asked_as {
            let state = s.find_or_insert_sync_state(&auth, SRC, name);
            assert!(state.await.unwrap().1);
        }
        match chunk_as {
            None => {}
            Some("this version") => {
                let taken = s.process_sync_chunk(args_for(BOB), chunk_for(BOB)).await;
                taken.unwrap();
            }
            Some(name) => state_left(&s, BOB, name, "{}").await,
        }
        let before = dump(&s).await;
        let join = s.find_or_insert_user(ALICE).await;
        let insert = s.insert_user(THIRD_USER, DST).await;
        let as_ruled = refuses(&join, DST) == closed
            && refuses(&insert, DST) == closed
            && join.is_err() == closed
            && (dump(&s).await == before) == closed;
        if !as_ruled {
            wrong.push(format!("{left}: {join:?} {insert:?}"));
        }
        // A user the store holds is answered as before.
        assert!(!s.find_or_insert_user(BOB).await.unwrap().1, "{left}");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A store that already holds several users takes one more, on both roads,
/// though one of them, first or last in, has synced with it: it takes no
/// chunk whoever joins. The store of that one user alone refuses.
#[tokio::test]
async fn a_store_of_several_users_takes_one_more() {
    let (carol, dave) = (key("dd"), key("ee"));
    let mut wrong = Vec::new();
    for road in ["store", "client"] {
        for (name, map) in [("sync", "{}"), ("a store's name", "{}")] {
            for held in [&[BOB][..], &[BOB, &carol], &[BOB, &carol, &dave]] {
                for synced in [held[0], held[held.len() - 1]] {
                    let s = of_users(held).await;
                    state_left(&s, synced, name, map).await;
                    let (target, _server) = over(road, &s).await;
                    let join = target.find_or_insert_user(ALICE).await;
                    let insert = s.insert_user(THIRD_USER, DST).await;
                    let alone = held.len() == 1;
                    let as_ruled = if alone {
                        refuses(&join, DST) && refuses(&insert, DST)
                    } else {
                        matches!(&join, Ok((_, true))) && insert.is_ok()
                    };
                    if !as_ruled {
                        let users = held.len();
                        wrong.push(format!("{road} {name} {users}: {join:?} {insert:?}"));
                    }
                    if !alone {
                        let taken = s.process_sync_chunk(args_for(synced), chunk(synced)).await;
                        assert!(refuses(&taken, DST), "{road} {name}: {taken:?}");
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A manager makes its user in a store no wallet has synced with, on both
/// roads: an empty one, and one another wallet uses. The store of two users
/// then takes no chunk.
#[tokio::test]
async fn a_manager_still_makes_its_user() {
    for road in ["store", "client"] {
        for held in [&[][..], &[BOB]] {
            let (mine, theirs) = (store(SRC).await, of_users(held).await);
            let (target, _server) = over(road, &theirs).await;
            let manager = WalletStorageManager::new(ALICE.into(), Some(mine), Some(vec![target]));
            manager.make_available().await.unwrap();
            let made = theirs.find_user(ALICE).await.unwrap().is_some();
            assert!(made, "{road} {held:?}");
            let backed_up = manager.sync_to_writer(ALICE, theirs.clone()).await;
            let shared = !held.is_empty();
            assert_eq!(refuses(&backed_up, DST), shared, "{road} {backed_up:?}");
            assert_eq!(backed_up.is_err(), shared, "{road} {backed_up:?}");
        }
    }
}

/// Two wallets that join one empty store at once are both made: neither has
/// synced with it. The sync of each is then refused by name, and each keeps
/// every row of its own store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_wallets_at_once_in_an_empty_store_are_each_refused_a_sync() {
    for road in ["store", "client"] {
        for _ in 0..5 {
            let s = store(DST).await;
            let mut joins = Vec::new();
            for who in [ALICE, BOB] {
                let (target, server) = over(road, &s).await;
                let join = tokio::spawn({
                    let target = target.clone();
                    async move { target.find_or_insert_user(who).await }
                });
                joins.push((who, target, server, join));
            }
            for (who, target, _server, join) in joins {
                assert!(join.await.unwrap().unwrap().1, "{road} {who}");
                let mine = store(THIRD).await;
                let user = mine.find_or_insert_user(who).await.unwrap().0.user_id;
                seed_all(&mine, user, 'a', true, true).await;
                let manager = WalletStorageManager::new(who.into(), Some(mine.clone()), None);
                manager.make_available().await.unwrap();
                let (own, shared) = (dump(&mine).await, dump(&s).await);
                let answer = manager.sync_to_writer(who, target).await;
                assert!(refuses(&answer, DST), "{road} {who}: {answer:?}");
                assert_eq!(dump(&mine).await, own, "{road} {who}");
                assert_eq!(dump(&s).await, shared, "{road} {who}");
            }
        }
    }
}

/// A join and the other wallet's chunk at once: one of the two is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_beside_a_chunk_leaves_one_of_them() {
    for _ in 0..40 {
        let s = of_users(&[BOB]).await;
        let (at, to) = (s.clone(), s.clone());
        let chunk =
            tokio::spawn(async move { at.process_sync_chunk(args_for(BOB), chunk(BOB)).await });
        let join = tokio::spawn(async move { to.find_or_insert_user(ALICE).await });
        let (chunk, join) = (chunk.await.unwrap(), join.await.unwrap());
        assert!(chunk.is_ok() != join.is_ok(), "{chunk:?} {join:?}");
        assert!(refuses(&chunk.map(drop).and(join.map(drop)), DST));
    }
}

/// The rows of `who` that `s` sends, each without the numbers its store gave
/// it, in an order of their own.
async fn sent(s: &StorageSqlx, who: &str) -> Vec<(String, Vec<String>)> {
    fn strip(value: &mut serde_json::Value) {
        if let Some(row) = value.as_object_mut() {
            // Each store makes a user's default basket itself, at its time.
            let made = row.get("name").is_some_and(|name| name == "default");
            row.retain(|name, _| {
                !(name.ends_with("Id") || ["notify", "spentBy"].contains(&name.as_str()))
                    && !(made && name.ends_with("At"))
            });
        }
    }
    let chunk = s.get_sync_chunk(args_for(who)).await.unwrap();
    let chunk = serde_json::to_value(chunk).unwrap();
    let mut all = Vec::new();
    for (entity, rows) in chunk.as_object().unwrap() {
        let Some(rows) = rows.as_array() else {
            continue;
        };
        let mut rows = rows.clone();
        rows.iter_mut().for_each(strip);
        let mut rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
        rows.sort();
        all.push((entity.clone(), rows));
    }
    all
}

/// The way out of a store that already holds several users, end to end: the
/// manager over it reads and sends as before, the refusal of a chunk into it
/// says to sync out of it, the wallet's rows arrive whole in a store of its
/// own, and that one is then the active and takes chunks.
#[tokio::test]
async fn a_shared_store_is_left_by_a_sync_out_of_it() {
    let shared = of_users(&[BOB, ALICE]).await;
    for (who, tag) in [(BOB, 'b'), (ALICE, 'a')] {
        let user = shared.find_user(who).await.unwrap().unwrap().user_id;
        seed_all(&shared, user, tag, true, true).await;
    }
    let bobs = sent(&shared, BOB).await;
    let whole = sent(&shared, ALICE).await;
    assert_eq!(whole.len(), 12, "a row of every entity");
    assert!(whole.iter().all(|(_, rows)| !rows.is_empty()), "{whole:?}");

    let manager = WalletStorageManager::new(ALICE.into(), Some(shared.clone()), None);
    let own = store(THIRD).await;
    manager.sync_to_writer(ALICE, own.clone()).await.unwrap();
    assert_eq!(sent(&own, ALICE).await, whole);
    let users = "SELECT COUNT(*) FROM users";
    assert_eq!(count(&own, users).await, 1);

    // Beside its own store the shared one still opens, reads and sends (the
    // own store's row names the shared one while that is the active).
    let user = own.find_user(ALICE).await.unwrap().unwrap().user_id;
    own.update_user_active_storage(user, DST).await.unwrap();
    manager
        .add_wallet_storage_provider(own.clone())
        .await
        .unwrap();
    let auth = manager.get_auth(true).await.unwrap();
    let args = FindOutputBasketsArgs::default();
    let baskets = manager.find_output_baskets(&auth, args).await.unwrap();
    assert_eq!(baskets.len(), 2);
    let read = manager.get_sync_chunk(args_for(ALICE)).await.unwrap();
    assert_eq!(read.transactions.unwrap().len(), 1);
    manager.update_backups().await.unwrap();

    // The wallet moves to its own store; nothing is written back.
    manager.set_active(THIRD).await.unwrap();
    assert_eq!(manager.get_active_store().await.unwrap(), THIRD);
    let refused = manager.update_backups().await;
    assert!(refuses(&refused, DST), "{refused:?}");
    let text = refused.unwrap_err().to_string();
    let way_out = "leaves by a sync out of it, then opens the copy alone, not beside it";
    assert!(text.contains(way_out), "{text}");
    assert_eq!(sent(&shared, BOB).await, bobs);

    let taken = own.process_sync_chunk(args_for(ALICE), chunk(ALICE)).await;
    assert_eq!(taken.unwrap().inserts, 2);
}
