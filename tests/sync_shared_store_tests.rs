//! A store that holds more than one user takes no sync chunk: the chunk is
//! refused whole, `Error::SharedStore`, and nothing is written. A store of
//! one user syncs. What a shared store sends stays its reader's own.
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
    active_storage_of, args_for, basket, chunk_for, count, store, transaction, ALICE, BOB, DST, SRC,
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
            let sql = format!("SELECT quote(\"{column}\") FROM \"{table}\" ORDER BY rowid");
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
                if !matches!(answer, Err(Error::SharedStore)) || moved {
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

/// A second user who comes between two chunks of one sync ends it: the chunk
/// after is refused, what the first one stored stands.
#[tokio::test]
async fn a_second_user_between_two_chunks_ends_the_sync() {
    let s = of_users(&[ALICE]).await;
    let first = s.process_sync_chunk(args_for(ALICE), chunk(ALICE)).await;
    assert_eq!(first.unwrap().inserts, 2);
    s.find_or_insert_user(BOB).await.unwrap();
    let before = dump(&s).await;
    let next = s
        .process_sync_chunk(args_for(ALICE), chunk_for(ALICE))
        .await;
    assert!(matches!(next, Err(Error::SharedStore)), "{next:?}");
    assert_eq!(dump(&s).await, before);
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
        assert!(matches!(answer, Err(Error::SharedStore)), "{answer:?}");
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
    assert!(matches!(answer, Err(Error::SharedStore)), "{answer:?}");
    assert_eq!(count(&own, held).await, 1, "the backup after it");

    let pushed = manager.sync_to_writer(ALICE, shared.clone()).await;
    assert!(matches!(pushed, Err(Error::SharedStore)), "{pushed:?}");

    for target in [THIRD, DST] {
        let switched = manager.set_active(target).await;
        assert!(matches!(switched, Err(Error::SharedStore)), "{switched:?}");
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
    assert!(matches!(pulled, Err(Error::SharedStore)), "{pulled:?}");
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
