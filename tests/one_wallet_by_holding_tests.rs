//! A USERS ROW THAT HOLDS NOTHING IS NOT A SECOND WALLET (#1016): stores the
//! published 0.13.10 wrote, which writes such a row at one read with another
//! key (`fixtures/data/older_version/README.md`), opened by this version.
//! What a store of two wallets answers: `one_wallet_tests.rs`.
#![cfg(all(feature = "sqlite", feature = "remote"))]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/several.rs"]
mod several;
#[path = "common/standing.rs"]
mod standing;

use std::sync::Arc;

use ::sqlx::Connection;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::wallet::WalletInterface;
use bsv_wallet_toolbox_rs::storage::*;
use bsv_wallet_toolbox_rs::{Error, StorageSqlx, WalletStorageManager};
use several::{close, connect, dump, wallet_of};
use standing::*;

const OWNER: &str = "034f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa";
const OTHER: &str = "036360e856310ce5d294e8be33fc807077dc56ac80d95d9cd4ddbd21325eff73f7";
/// The two keys of `second_key_once.sql`: the folder's own, and the other.
const FOLDERS: &str = "0247ff63637ff0d37e437108e0dbe52f2cca65bfa13c265801593617f48ed66af8";
const STRANGERS: &str = "034ddce357c66dc84fda1d81a55a6752ce8a440da08ad8a863b501f12292b68178";

const ONCE: &str = include_str!("fixtures/data/older_version/second_key_once.sql");
const ONLY: &str = include_str!("fixtures/data/older_version/other_only.sql");
const AFTER: &str = include_str!("fixtures/data/older_version/other_after.sql");
const FIRST: &str = include_str!("fixtures/data/older_version/other_first.sql");
const TWO: &str = include_str!("fixtures/data/older_version/two_wallets.sql");

/// The file of a dump, in a folder of its own.
struct File {
    dir: tempfile::TempDir,
    path: String,
}

impl File {
    async fn of(dump: &'static str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wallet.db").to_str().unwrap().to_string();
        let file = Self { dir, path };
        file.run(dump).await;
        file
    }

    /// What another program does to the file.
    async fn run(&self, sql: &'static str) {
        let options = ::sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&self.path)
            .create_if_missing(true);
        let mut conn = ::sqlx::SqliteConnection::connect_with(&options)
            .await
            .unwrap();
        ::sqlx::raw_sql(sql).execute(&mut conn).await.unwrap();
        conn.close().await.unwrap();
    }

    async fn dump(&self) -> String {
        dump(&mut connect(&self.path).await).await
    }

    async fn open(&self) -> Result<StorageSqlx, Error> {
        let store = StorageSqlx::open(&self.path).await?;
        store.make_available().await?;
        Ok(store)
    }

    /// The rows a read with another key left, whole.
    async fn left_of(&self, identity: &str) -> Vec<String> {
        let mut conn = connect(&self.path).await;
        ::sqlx::query_scalar(
            "SELECT concat_ws('|', u.user_id, identity_key, active_storage, u.created_at, \
                              u.updated_at, basket_id, name, b.created_at, b.updated_at) \
             FROM users u JOIN output_baskets b ON b.user_id = u.user_id WHERE identity_key = ?",
        )
        .bind(identity)
        .fetch_all(&mut conn)
        .await
        .unwrap()
    }
}

fn shared<T: std::fmt::Debug>(answer: Result<T, Error>) -> bool {
    matches!(answer, Err(Error::SharedStore { .. }))
}

/// Every road by which `identity` asks is refused, and nothing is written.
async fn refuses(file: &File, store: &StorageSqlx, identity: &str, number: i64) {
    let before = file.dump().await;
    let auth = AuthId::with_user_id(identity, number);
    assert!(shared(store.find_or_insert_user(identity).await));
    assert!(shared(store.insert_user(identity, "").await));
    assert!(shared(store.find_user(identity).await));
    assert!(shared(store.find_user_by_id(number).await));
    assert!(shared(store.find_outputs(&auth, Default::default()).await));
    assert!(file.dump().await == before, "a refused call wrote");
}

/// The owner received and paid, and another key read once, after it or before
/// its first call: the store is the owner's, who goes on paying, and the other
/// key is refused. What its read left stays as it was.
#[tokio::test]
async fn a_store_another_key_read_once_is_its_owners() {
    for (dump, owner, other) in [(AFTER, 1, 2), (FIRST, 2, 1)] {
        let file = File::of(dump).await;
        let left = file.left_of(OTHER).await;
        assert_eq!(left.len(), 1);
        for sats in [700, 600] {
            let store = file.open().await.unwrap();
            refuses(&file, &store, OTHER, other).await;
            let (user, new) = store.find_or_insert_user(OWNER).await.unwrap();
            assert_eq!((user.user_id, new), (owner, false));
            let root = root_of("11");
            let w = wallet_of(&root, &store).await;
            let before = w.balance().await.unwrap().total;
            let paid = pay(&w, sats).await;
            assert!((1..before).contains(&w.balance().await.unwrap().total));
            abort(&w, &paid).await;
            assert_eq!(w.balance().await.unwrap().total, before);
            refuses(&file, &store, OTHER, other).await;
            close(store).await;
        }
        assert_eq!(file.left_of(OTHER).await, left);
    }
}

fn root_of(byte: &str) -> PrivateKey {
    PrivateKey::from_hex(&byte.repeat(32)).unwrap()
}

/// Made for the owner and read once with another key, before the owner's first
/// call: that key's is its one user, and holds nothing. No door refuses either
/// key, a host's guard (`find_user`, straight after the opening) among them.
/// The owner receives and pays; from then on the other key is refused.
#[tokio::test]
async fn a_store_only_another_key_read_is_the_one_that_first_holds() {
    let file = File::of(ONLY).await;
    let left = file.left_of(OTHER).await;
    assert_eq!(left.len(), 1);
    let store = StorageSqlx::open(&file.path).await.unwrap();
    assert!(store.find_user(OWNER).await.unwrap().is_none());
    let other = store.find_user(OTHER).await.unwrap().unwrap();
    assert_eq!(other.user_id, 1);
    let auth = AuthId::with_user_id(OTHER, 1);
    let read = store.find_outputs(&auth, Default::default()).await;
    assert!(read.unwrap().is_empty());
    assert!(store.find_user(OWNER).await.unwrap().is_none());

    store.make_available().await.unwrap();
    let w = wallet_of(&root_of("11"), &store).await;
    let owner = store.find_user(OWNER).await.unwrap().unwrap();
    assert_eq!(owner.user_id, 2);
    assert!(store.find_user(OTHER).await.unwrap().is_some());
    fund(&root_of("11"), &w, SUFFIXES[0]).await;
    refuses(&file, &store, OTHER, 1).await;
    pay(&w, 700).await;
    refuses(&file, &store, OTHER, 1).await;
    close(store).await;

    let store = file.open().await.unwrap();
    refuses(&file, &store, OTHER, 1).await;
    let w = wallet_of(&root_of("11"), &store).await;
    assert!(w.balance().await.unwrap().total > 0);
    assert_eq!(file.left_of(OTHER).await, left);
}

/// Neither key holds anything: the store serves both, by every road, and
/// answers each its own.
#[tokio::test]
async fn a_store_nobody_holds_anything_in_serves_every_key_that_asks() {
    let file = File::of(ONCE).await;
    let store = file.open().await.unwrap();
    for _ in 0..2 {
        for (asks, number) in [(FOLDERS, 2), (STRANGERS, 1)] {
            let auth = AuthId::with_user_id(asks, number);
            let (user, new) = store.find_or_insert_user(asks).await.unwrap();
            assert_eq!((user.user_id, new), (number, false));
            let user = store.find_user(asks).await.unwrap().unwrap();
            assert_eq!(user.user_id, number);
            let user = store.find_user_by_id(number).await.unwrap().unwrap();
            assert_eq!(user.identity_key, asks);
            let read = store.find_outputs(&auth, Default::default()).await;
            assert!(read.unwrap().is_empty());
            store.set_active(&auth, OWNER).await.unwrap();
            let not_its = AuthId::with_user_id(asks, 3 - number);
            let read = store.find_outputs(&not_its, Default::default()).await;
            assert!(matches!(read, Err(Error::AuthenticationRequired)));
        }
    }
}

/// From its first transaction on such a store is that key's alone, however
/// often it is opened; a third key, asked first, is served as in an empty one.
#[tokio::test]
async fn a_store_nobody_held_is_the_one_that_first_holds() {
    let file = File::of(ONCE).await;
    let store = file.open().await.unwrap();
    let w = wallet_of(&root_of("11"), &store).await;
    for (who, number) in [(FOLDERS, 2), (STRANGERS, 1)] {
        let (user, new) = store.find_or_insert_user(who).await.unwrap();
        assert_eq!((user.user_id, new), (number, false));
    }
    fund(&root_of("11"), &w, SUFFIXES[0]).await;
    for (who, number) in [(FOLDERS, 2), (STRANGERS, 1)] {
        refuses(&file, &store, who, number).await;
    }
    close(store).await;
    let store = file.open().await.unwrap();
    for (who, number) in [(FOLDERS, 2), (STRANGERS, 1)] {
        refuses(&file, &store, who, number).await;
    }
    assert!(!store.find_or_insert_user(OWNER).await.unwrap().1);
}

/// A new store of this version and two handles of it, one for each identity:
/// two clones, or the file opened twice.
async fn fresh(opened_twice: bool) -> (File, StorageSqlx, StorageSqlx) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wallet.db").to_str().unwrap().to_string();
    let file = File { dir, path };
    let store = StorageSqlx::open(&file.path).await.unwrap();
    store.migrate("wallet", OWNER).await.unwrap();
    store.make_available().await.unwrap();
    let other = match opened_twice {
        true => file.open().await.unwrap(),
        false => store.clone(),
    };
    (file, store, other)
}

/// A store of this version: both identities are served and have a row, and
/// whichever first receives owns it. The other's calls are then refused at its
/// own handle, and the owner goes on paying.
#[tokio::test]
async fn of_two_identities_the_first_to_hold_owns_the_store() {
    for opened_twice in [false, true] {
        for first in [0, 1] {
            let (file, one, two) = fresh(opened_twice).await;
            let made = [
                (OWNER, 1, wallet_of(&root_of("11"), &one).await),
                (OTHER, 2, wallet_of(&root_of("12"), &two).await),
            ];
            for (who, number, w) in &made {
                let user = w.storage().find_user(who).await.unwrap().unwrap();
                assert_eq!(user.user_id, *number);
                assert_eq!(w.balance().await.unwrap().total, 0);
            }
            let (_, _, owner) = &made[first];
            let (identity, number, other) = &made[1 - first];
            fund(&root_of(["11", "12"][first]), owner, SUFFIXES[0]).await;
            refuses(&file, other.storage(), identity, *number).await;
            let before = file.dump().await;
            let auth = AuthId::with_user_id(*identity, *number);
            assert!(shared(other.storage().set_active(&auth, OWNER).await));
            let paid = other.create_action(payment_of(600, true, true), APP).await;
            assert!(paid.unwrap_err().to_string().contains("Shared store: "));
            assert!(file.dump().await == before, "a refused call wrote");
            pay(owner, 700).await;
        }
    }
}

/// The other identity's write had begun, past its door, when the first came to
/// hold: it is refused by what it reads inside itself, and writes nothing.
#[tokio::test]
async fn a_write_that_waited_reads_that_another_has_come_to_hold() {
    for opened_twice in [false, true] {
        let (file, one, two) = fresh(opened_twice).await;
        one.find_or_insert_user(OWNER).await.unwrap();
        two.find_or_insert_user(OTHER).await.unwrap();
        let mut first = one.write_tx().await.unwrap();
        ::sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, description) \
             VALUES (1, 'unsigned', 'r', 1, 'd')",
        )
        .execute(&mut *first)
        .await
        .unwrap();
        let auth = AuthId::with_user_id(OTHER, 2);
        let now = std::time::Duration::from_millis;
        let (waited, held) = tokio::join!(two.set_active(&auth, "elsewhere"), async {
            tokio::time::sleep(now(300)).await;
            first.commit().await.unwrap();
            file.dump().await
        });
        assert!(shared(waited), "opened twice: {opened_twice}");
        assert!(file.dump().await == held, "a refused write wrote");
        // The store is not ended: it goes on serving the one that holds.
        for store in [&one, &two] {
            assert!(store.find_user(OWNER).await.unwrap().is_some());
            refuses(&file, store, OTHER, 2).await;
            let auth = AuthId::with_user_id(OWNER, 1);
            store.set_active(&auth, OWNER).await.unwrap();
        }
    }
}

/// A store of several users is destroyed whole, by its owner's handle or while
/// nobody holds anything, and the next one in its file is nobody's yet. One
/// whose removal a version before this one was cut short in still opens.
#[tokio::test]
async fn a_store_of_several_users_is_destroyed() {
    for given in [ONLY, ONCE, AFTER, FIRST] {
        let file = File::of(given).await;
        let store = file.open().await.unwrap();
        store.destroy().await.unwrap();
        store.migrate("wallet", OWNER).await.unwrap();
        for who in [OTHER, OWNER] {
            assert!(store.find_user(who).await.unwrap().is_none());
            assert!(store.find_or_insert_user(who).await.unwrap().1);
        }
    }
    let file = File::of(ONLY).await;
    file.run("DROP TABLE sync_states; DROP TABLE outputs").await;
    StorageSqlx::open(&file.path).await.unwrap();
}

/// Two wallets made on a store nobody held, one of which came to hold it: the
/// other's `destroy()` is refused and takes nothing with it, the owner's own
/// removes the store. While nobody holds anything either may.
#[tokio::test]
async fn a_wallet_destroys_no_store_of_anothers() {
    for opened_twice in [false, true] {
        let (file, one, two) = fresh(opened_twice).await;
        let owner = wallet_of(&root_of("11"), &one).await;
        let other = wallet_of(&root_of("12"), &two).await;
        fund(&root_of("11"), &owner, SUFFIXES[0]).await;
        let before = file.dump().await;
        assert!(shared(other.destroy().await), "twice: {opened_twice}");
        assert!(file.dump().await == before, "a refused call removed a row");
        pay(&owner, 700).await;
        owner.destroy().await.unwrap();
        assert!(!file.dump().await.contains(OWNER));

        let (file, _one, two) = fresh(opened_twice).await;
        let other = wallet_of(&root_of("12"), &two).await;
        other.destroy().await.unwrap();
        assert!(!file.dump().await.contains(OTHER));
    }
}

/// The other's `destroy()` had begun, past its door, when the first came to
/// hold: refused by what it reads inside its own write.
#[tokio::test]
async fn a_destroy_that_waited_reads_that_another_has_come_to_hold() {
    for opened_twice in [false, true] {
        let (file, one, two) = fresh(opened_twice).await;
        one.find_or_insert_user(OWNER).await.unwrap();
        let other = wallet_of(&root_of("12"), &two).await;
        let mut first = one.write_tx().await.unwrap();
        ::sqlx::query(
            "INSERT INTO transactions (user_id, status, reference, is_outgoing, description) \
             VALUES (1, 'unsigned', 'r', 1, 'd')",
        )
        .execute(&mut *first)
        .await
        .unwrap();
        let (waited, held) = tokio::join!(other.destroy(), async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            first.commit().await.unwrap();
            file.dump().await
        });
        assert!(shared(waited), "opened twice: {opened_twice}");
        assert!(file.dump().await == held, "a refused call removed a row");
    }
}

/// The same through a manager, which removes none of its stores where one of
/// them is another's, whichever place that one has.
#[tokio::test]
async fn a_manager_destroys_no_store_of_anothers() {
    for its_own_first in [None, Some(true), Some(false)] {
        let (file, one, two) = fresh(false).await;
        let (own_file, own, _) = fresh(false).await;
        let shared_store: Arc<dyn MonitorStorage> = Arc::new(two);
        let own: Arc<dyn MonitorStorage> = Arc::new(own);
        let (active, backups) = match its_own_first {
            None => (shared_store, None),
            Some(true) => (own, Some(vec![shared_store])),
            Some(false) => (shared_store, Some(vec![own])),
        };
        let other = WalletStorageManager::new(OTHER.into(), Some(active), backups);
        other.make_available().await.unwrap();
        let owner = WalletStorageManager::new(OWNER.into(), Some(Arc::new(one.clone())), None);
        owner.make_available().await.unwrap();
        let w = wallet_of(&root_of("11"), &one).await;
        fund(&root_of("11"), &w, SUFFIXES[0]).await;

        let before = (file.dump().await, own_file.dump().await);
        assert!(shared(other.destroy().await), "{its_own_first:?}");
        let not_its = other.destroy_for(OWNER).await;
        assert!(matches!(not_its, Err(Error::AccessDenied(_))));
        let after = (file.dump().await, own_file.dump().await);
        assert!(after == before, "a refused call removed a row");
        owner.destroy().await.unwrap();
        assert!(!file.dump().await.contains(OWNER));
    }
}

/// Two wallets, each with coins: not opened, no byte of it changed, and the
/// refusal says how many of its users hold a wallet.
#[tokio::test]
async fn a_store_two_keys_hold_coins_in_is_not_opened() {
    let file = File::of(TWO).await;
    file.run("INSERT INTO users (identity_key) VALUES ('a third, who holds nothing')")
        .await;
    let before = std::fs::read(&file.path).unwrap();
    let refusal = StorageSqlx::open(&file.path).await.map(drop).unwrap_err();
    let text = refusal.to_string();
    assert!(text.contains("2 of its 3 users hold a wallet"), "{text}");
    assert!(std::fs::read(&file.path).unwrap() == before);
    assert_eq!(std::fs::read_dir(file.dir.path()).unwrap().count(), 1);
}

/// What makes a user a wallet, a row of each table that names a user. The
/// other key's row of it beside the owner's coins is a second wallet, or not.
#[tokio::test]
async fn each_table_says_whether_its_user_is_a_wallet() {
    for row in HOLDS {
        let file = File::of(AFTER).await;
        file.run(row).await;
        assert!(shared(file.open().await.map(drop)), "{row}");
    }
    let names = [
        "INSERT INTO output_baskets (user_id, name) VALUES (2, 'tokens')",
        "INSERT INTO tx_labels (user_id, label) VALUES (2, 'one')",
        "INSERT INTO output_tags (user_id, tag) VALUES (2, 'one')",
    ];
    for row in names {
        let file = File::of(AFTER).await;
        file.run(row).await;
        let store = file.open().await.expect(row);
        refuses(&file, &store, OTHER, 2).await;
        let named: Vec<String> = ::sqlx::query_scalar(
            "SELECT m.name FROM sqlite_master m, pragma_table_info(m.name) c \
             WHERE m.type = 'table' AND c.name = 'user_id' AND m.name <> 'users'",
        )
        .fetch_all(store.pool())
        .await
        .unwrap();
        assert_eq!(named.len(), HOLDS.len() + names.len(), "{named:?}");
    }
}

/// A row of each table that makes its user a wallet, the other key's, as
/// another program writes it beside the owner's.
const HOLDS: [&str; 6] = [
    "INSERT INTO transactions (user_id, status, reference, is_outgoing, description) \
     VALUES (2, 'failed', 'r', 1, 'd')",
    "INSERT INTO outputs (user_id, transaction_id, vout, satoshis, provided_by, purpose, type) \
     VALUES (2, 1, 9, 1, '', '', '')",
    "INSERT INTO certificates (user_id, serial_number, type, certifier, subject, \
                               revocation_outpoint, signature, is_deleted) \
     VALUES (2, 's', 't', 'c', 's', '', '', 1)",
    "INSERT INTO commissions (user_id, transaction_id, satoshis, key_offset, locking_script) \
     VALUES (2, 1, 1, '', '')",
    "INSERT INTO sync_states (user_id, storage_name, ref_num, sync_map) \
     VALUES (2, 'n', 'r', '{}')",
    "INSERT INTO certificates (certificate_id, user_id, serial_number, type, certifier, \
                               subject, revocation_outpoint, signature) \
     VALUES (7, 1, 's', 't', 'c', 's', '', ''); \
     INSERT INTO certificate_fields (user_id, certificate_id, field_name, field_value) \
     VALUES (2, 7, 'n', 'v')",
];

/// Another program at the file of an open store: a `users` row alone refuses
/// nothing; the other key's first row of any table that makes it a wallet,
/// whatever the store itself wrote since, refuses the next write, and nothing
/// is written.
#[tokio::test]
async fn a_write_is_refused_once_another_user_holds_something() {
    for row in HOLDS {
        let file = File::of(AFTER).await;
        let store = file.open().await.unwrap();
        let root = root_of("11");
        let w = wallet_of(&root, &store).await;
        file.run("INSERT INTO users (identity_key) VALUES ('a third')")
            .await;
        let paid = pay(&w, 700).await;
        abort(&w, &paid).await;
        file.run(row).await;
        let before = file.dump().await;
        let paid = w.create_action(payment_of(600, true, true), APP).await;
        let refusal = paid.map(drop).expect_err(row);
        assert!(refusal.to_string().contains("Shared store: "));
        assert!(file.dump().await == before, "{row}: a refused write wrote");
        let auth = AuthId::with_user_id(OWNER, 1);
        assert!(shared(store.find_outputs(&auth, Default::default()).await));
    }
}

/// The tables made anew by another program, whose rows are numbered from the
/// start again: what they hold is read from the start.
#[tokio::test]
async fn a_write_reads_all_of_a_table_made_anew() {
    let file = File::of(AFTER).await;
    let store = file.open().await.unwrap();
    let auth = AuthId::with_user_id(OWNER, 1);
    store.set_active(&auth, OWNER).await.unwrap();
    file.run(
        "DELETE FROM outputs; DELETE FROM sqlite_sequence WHERE name = 'outputs'; \
         INSERT INTO outputs (user_id, transaction_id, vout, satoshis, provided_by, purpose, type) \
         VALUES (2, 1, 9, 1, '', '', '')",
    )
    .await;
    assert!(shared(store.set_active(&auth, OTHER).await));
}

/// Both keys at once where neither holds anything, each with a first row that
/// makes it a wallet: one holds, the other is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn of_two_keys_at_once_one_holds() {
    for turn in 0..16 {
        let file = File::of(ONCE).await;
        let store = file.open().await.unwrap();
        let other = match turn % 2 {
            0 => store.clone(),
            _ => file.open().await.unwrap(),
        };
        let folders = AuthId::with_user_id(FOLDERS, 2);
        let strangers = AuthId::with_user_id(STRANGERS, 1);
        let (one, two) = tokio::join!(
            store.find_or_insert_sync_state(&folders, OWNER, "s"),
            other.find_or_insert_sync_state(&strangers, OWNER, "s")
        );
        assert!(one.is_ok() != two.is_ok(), "{one:?} {two:?}");
        assert!(shared(one.and(two)));
        let mut conn = connect(&file.path).await;
        let held: i64 = ::sqlx::query_scalar("SELECT COUNT(*) FROM sync_states")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(held, 1);
    }
}

/// The same where the store was opened while nobody held anything: the key it
/// has served since may not write beside what the other has come to hold.
#[tokio::test]
async fn a_key_served_first_does_not_write_beside_the_one_that_holds() {
    let file = File::of(ONCE).await;
    let store = file.open().await.unwrap();
    let auth = AuthId::with_user_id(FOLDERS, 2);
    store.set_active(&auth, OWNER).await.unwrap();
    file.run(
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, description) \
         VALUES (1, 'unsigned', 'r', 1, 'd')",
    )
    .await;
    assert!(shared(store.set_active(&auth, OTHER).await));
}

/// A store of this version: a read with another key leaves no row.
#[tokio::test]
async fn a_read_with_another_key_leaves_no_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wallet.db").to_str().unwrap().to_string();
    let file = File { dir, path };
    let store = StorageSqlx::open(&file.path).await.unwrap();
    store.migrate("wallet", OWNER).await.unwrap();
    let owner = root_of("11");
    let other = root_of("12");
    let w = wallet_of(&owner, &store).await;
    fund(&owner, &w, SUFFIXES[0]).await;
    close(store).await;

    let store = file.open().await.unwrap();
    let before = file.dump().await;
    let w = W::new(Some(other), store.clone(), unspent()).await;
    let read = match w {
        Ok(w) => w.balance().await.map(drop).map_err(|e| e.to_string()),
        Err(e) => Err(e.to_string()),
    };
    assert!(read.unwrap_err().contains("Shared store: "));
    assert!(file.dump().await == before);
    assert!(file.left_of(OTHER).await.is_empty());
}
