#[cfg(test)]
mod tests {
    use super::super::{begin_immediate, StorageSqlx, WalletStorageWriter};
    use crate::{AuthId, Error};

    #[tokio::test]
    async fn test_find_or_insert_user() {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage
            .migrate("test-storage", "0".repeat(64).as_str())
            .await
            .unwrap();
        storage.make_available().await.unwrap();

        let identity_key = "a".repeat(66); // Mock public key

        // First insert
        let (user1, is_new1) = storage.find_or_insert_user(&identity_key).await.unwrap();
        assert!(is_new1);
        assert_eq!(user1.identity_key, identity_key);

        // Second lookup should find existing
        let (user2, is_new2) = storage.find_or_insert_user(&identity_key).await.unwrap();
        assert!(!is_new2);
        assert_eq!(user2.user_id, user1.user_id);
    }

    fn shared<T>(answer: Result<T, Error>) -> bool {
        matches!(answer, Err(Error::SharedStore { .. }))
    }

    const TRANSACTION: &str =
        "INSERT INTO transactions (user_id, status, reference, is_outgoing, description) \
         SELECT ?1, 'unsigned', 'of ' || ?1, 1, 'an action'";
    const CERTIFICATE: &str =
        "INSERT INTO certificates (user_id, serial_number, type, certifier, subject, \
                                   revocation_outpoint, signature) \
         SELECT ?1, 's', 't', 'c', 's', '', ''";

    /// A store of two users that hold nothing.
    async fn of_two() -> StorageSqlx {
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage.migrate("two", &"0".repeat(64)).await.unwrap();
        storage.make_available().await.unwrap();
        for (number, who) in [(1, "a"), (2, "b")] {
            let (user, new) = storage.find_or_insert_user(who).await.unwrap();
            assert_eq!((user.user_id, new), (number, true));
        }
        storage
    }

    /// What another program does: no write of the store's own.
    async fn add(storage: &StorageSqlx, row: &'static str, user_id: i64) {
        let writer = storage.writer();
        let added = sqlx::query(row).bind(user_id).execute(writer).await;
        assert_eq!(added.unwrap().rows_affected(), 1);
    }

    /// A write of a caller's is refused by what it reads inside itself where
    /// another user holds a wallet of any kind; one that names no user is not,
    /// and the store goes on serving the user that holds.
    #[tokio::test]
    async fn a_callers_write_reads_who_holds() {
        for row in [TRANSACTION, CERTIFICATE] {
            let storage = of_two().await;
            storage.of_user(2).write_tx().await.unwrap();
            add(&storage, row, 1).await;
            assert!(shared(storage.of_user(2).write_tx().await), "{row}");
            storage.of_user(1).write_tx().await.unwrap();
            storage.write_tx().await.unwrap();
            begin_immediate(storage.writer()).await.unwrap();
            assert!(storage.find_user("a").await.unwrap().is_some());
            assert!(shared(storage.find_user("b").await));
        }
    }

    /// A store that two hold a wallet of any kind in is ended by the write
    /// that meets it: no read of any handle answers after.
    #[tokio::test]
    async fn a_store_of_two_wallets_of_any_kind_is_ended() {
        for row in [TRANSACTION, CERTIFICATE] {
            for asked_before in [false, true] {
                let storage = of_two().await;
                add(&storage, TRANSACTION, 1).await;
                if asked_before {
                    storage.find_user("a").await.unwrap();
                }
                add(&storage, row, 2).await;
                let handle = storage.clone();
                assert!(shared(begin_immediate(storage.writer()).await));
                let auth = AuthId::with_user_id("a", 1);
                assert!(shared(handle.user_id_of(&auth).await) || asked_before);
                assert!(shared(handle.admin_stats("").await), "{row}");
            }
        }
    }
}
