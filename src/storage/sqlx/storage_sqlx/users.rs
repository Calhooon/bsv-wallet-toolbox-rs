use super::WriteOne;
use super::{
    lock_read, lock_write, AuthId, Error, Result, Row, StorageSqlx, TableUser, Utc,
    WalletStorageReader,
};
use crate::storage::sqlx::one_wallet::{
    refusal_on, refuse_another_on, the_one_on, user_on, Served,
};

/// The `users` row as the entity.
fn user_of(row: &sqlx::sqlite::SqliteRow) -> TableUser {
    TableUser {
        user_id: row.get("user_id"),
        identity_key: row.get("identity_key"),
        active_storage: row.get("active_storage"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

impl StorageSqlx {
    // =========================================================================
    // User Repository
    // =========================================================================

    /// Find the store's user by identity key: `None` where it has none yet.
    /// Another identity than the one it serves is refused
    /// (`Error::SharedStore`).
    pub async fn find_user(&self, identity_key: &str) -> Result<Option<TableUser>> {
        if !self.serves(identity_key).await? {
            return Ok(None);
        }
        let row = sqlx::query(
            r#"
            SELECT user_id, identity_key, active_storage, created_at, updated_at
            FROM users
            WHERE identity_key = ?
            "#,
        )
        .bind(identity_key)
        .fetch_optional(&self.reader)
        .await?;

        Ok(row.as_ref().map(user_of))
    }

    /// Find the store's user by its number.
    pub async fn find_user_by_id(&self, user_id: i64) -> Result<Option<TableUser>> {
        let row = sqlx::query(
            r#"
            SELECT user_id, identity_key, active_storage, created_at, updated_at
            FROM users
            WHERE user_id = ?
            "#,
        )
        .bind(user_id)
        .fetch_optional(&self.reader)
        .await?;

        let Some(user) = row.as_ref().map(user_of) else {
            return Ok(None);
        };
        match self.served().await? {
            Some(served) if served.identity_key != user.identity_key => Err(self.refusal().await?),
            _ => Ok(Some(user)),
        }
    }

    /// Insert the store's user. Another identity than the one the store serves
    /// is refused (`Error::SharedStore`), nothing written.
    pub async fn insert_user(&self, identity_key: &str, active_storage: &str) -> Result<TableUser> {
        let now = Utc::now();
        let mut tx = self.write_tx().await?;
        self.refuse_another_on(&mut tx, identity_key).await?;

        let result = sqlx::query(
            r#"
            INSERT INTO users (identity_key, active_storage, created_at, updated_at)
            VALUES (?, ?, ?, ?)
            "#,
        )
        .bind(identity_key)
        .bind(active_storage)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        let user_id = result.last_insert_rowid();
        self.commit_first(tx, Served::new(user_id, identity_key.to_string()))
            .await?;

        Ok(TableUser {
            user_id,
            identity_key: identity_key.to_string(),
            active_storage: Some(active_storage.to_string()),
            created_at: now,
            updated_at: now,
        })
    }

    /// Update user's active storage.
    pub async fn update_user_active_storage(
        &self,
        user_id: i64,
        active_storage: &str,
    ) -> Result<()> {
        let now = Utc::now();

        sqlx::query(
            r#"
            UPDATE users
            SET active_storage = ?, updated_at = ?
            WHERE user_id = ?
            "#,
        )
        .bind(active_storage)
        .bind(now)
        .bind(user_id)
        .write_on(self)
        .await?;

        Ok(())
    }
}

impl StorageSqlx {
    // WHO THE CALLER IS. A store serves one identity, whatever its rows come
    // to say. Every call that names its caller is resolved here.

    /// The store is open: `read` is the user that held it as it was read ahead
    /// of that. Where none was read, it is asked now that it is open.
    pub(super) async fn serve(&self, read: Option<Served>) -> Result<()> {
        *lock_write(&self.one_wallet.served)? = read;
        self.served().await.map(drop)
    }

    /// The user this store serves: the one that held it when it was opened, or
    /// the first it took since. `None` while it has no user, or several of
    /// whom none holds anything and none has asked. A store that came to hold
    /// two wallets before it served either is refused.
    async fn served(&self) -> Result<Option<Served>> {
        if let Some(served) = lock_read(&self.one_wallet.served)?.clone() {
            return Ok(Some(served));
        }
        let mut conn = self.pool().acquire().await?;
        match the_one_on(&mut conn).await? {
            Some(user) => self.take(user).map(Some),
            None => Ok(None),
        }
    }

    /// The user this store serves, where `identity_key` asks: a store in which
    /// nobody holds anything serves the first that does, where it has a user.
    async fn served_to(&self, identity_key: &str) -> Result<Option<Served>> {
        if let Some(served) = self.served().await? {
            return Ok(Some(served));
        }
        let mut conn = self.pool().acquire().await?;
        match user_on(&mut conn, identity_key).await? {
            Some(user) => self.take(user).map(Some),
            None => Ok(None),
        }
    }

    /// Serves `user` from now on, or whoever was first: the first of two
    /// decides for both.
    fn take(&self, user: Served) -> Result<Served> {
        let mut served = lock_write(&self.one_wallet.served)?;
        Ok(served.get_or_insert(user).clone())
    }

    /// Whether `identity_key` is the one this store serves: `false` where it
    /// serves none yet, `Error::SharedStore` where it serves another.
    async fn serves(&self, identity_key: &str) -> Result<bool> {
        match self.served_to(identity_key).await? {
            None => Ok(false),
            Some(served) if served.identity_key == identity_key => Ok(true),
            Some(_) => Err(self.refusal().await?),
        }
    }

    /// Refuses `identity_key` in `tx`, the write that would add its user,
    /// where the store serves or is another's.
    async fn refuse_another_on(
        &self,
        tx: &mut sqlx::SqliteConnection,
        identity_key: &str,
    ) -> Result<()> {
        let served = lock_read(&self.one_wallet.served)?.clone();
        if served.is_some_and(|served| served.identity_key != identity_key) {
            return Err(refusal_on(tx, None).await?);
        }
        refuse_another_on(tx, identity_key).await
    }

    /// Commits `tx`, which made `user`, and serves it. It is served as the
    /// commit begins, so that the next write to add a user, which waits for
    /// this one, finds whom the store serves.
    async fn commit_first(
        &self,
        tx: sqlx::Transaction<'_, sqlx::Sqlite>,
        user: Served,
    ) -> Result<()> {
        *lock_write(&self.one_wallet.served)? = Some(user);
        let committed = super::commit(tx).await;
        if committed.is_err() {
            *lock_write(&self.one_wallet.served)? = None;
        }
        committed
    }

    /// `Error::SharedStore`, naming this store.
    async fn refusal(&self) -> Result<Error> {
        Ok(refusal_on(&mut *self.pool().acquire().await?, None).await?)
    }

    /// The user number `auth` carries, answered only when `auth` is the user
    /// this store serves. Every door that takes an `AuthId` reads its user
    /// here. Another identity is `SharedStore`; no number, and one that is not
    /// that user's, are one refusal, `AuthenticationRequired`.
    pub(super) async fn user_id_of(&self, auth: &AuthId) -> Result<i64> {
        match (auth.user_id, self.served_to(&auth.identity_key).await?) {
            (_, Some(served)) if served.identity_key != auth.identity_key => {
                Err(self.refusal().await?)
            }
            (Some(user_id), Some(served)) if user_id == served.user_id => Ok(user_id),
            _ => Err(Error::AuthenticationRequired),
        }
    }

    pub(super) async fn find_or_insert_user_impl(
        &self,
        identity_key: &str,
    ) -> Result<(TableUser, bool)> {
        // The user the store serves is answered from a reader, another
        // refused there.
        if let Some(user) = self.find_user(identity_key).await? {
            return Ok((user, false));
        }

        // Otherwise one write: the row is inserted only if absent and then
        // read, so callers at once for one identity are answered the same
        // row and exactly one is told it is new; that one also writes the
        // user's default basket, in the same transaction. A second identity
        // is refused in it.
        let active_storage = self.get_settings().storage_identity_key;
        let now = Utc::now();
        let mut tx = self.write_tx().await?;
        self.refuse_another_on(&mut tx, identity_key).await?;
        let inserted = sqlx::query(
            r#"
            INSERT INTO users (identity_key, active_storage, created_at, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(identity_key) DO NOTHING
            "#,
        )
        .bind(identity_key)
        .bind(&active_storage)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?
        .rows_affected()
            == 1;
        let row = sqlx::query(
            r#"
            SELECT user_id, identity_key, active_storage, created_at, updated_at
            FROM users
            WHERE identity_key = ?
            "#,
        )
        .bind(identity_key)
        .fetch_one(&mut *tx)
        .await?;
        let user = user_of(&row);
        if inserted {
            super::baskets::insert_default_basket_on(&mut tx, user.user_id, now).await?;
        }
        self.commit_first(tx, Served::new(user.user_id, user.identity_key.clone()))
            .await?;

        Ok((user, inserted))
    }
}
