use super::WriteOne;
use super::{
    lock_read, lock_write, AuthId, Error, Result, Row, StorageSqlx, TableUser, Utc,
    WalletStorageReader,
};
use crate::storage::sqlx::one_wallet::{refusal_on, refuse_another_on};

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
    /// (`Error::SharedStore`); a store of several answers each it holds.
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
        .fetch_optional(self.way_out())
        .await?;
        match row {
            Some(row) => Ok(Some(user_of(&row))),
            None if self.is_shared() => Err(self.refusal().await?),
            None => Ok(None),
        }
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
        .fetch_optional(self.pool())
        .await?;
        let Some(user) = row.as_ref().map(user_of) else {
            return Ok(None);
        };
        self.refuse_second().await?;
        self.serves(&user.identity_key).await?;
        Ok(Some(user))
    }

    /// Insert the store's user. Another identity than the one the store holds
    /// is refused (`Error::SharedStore`), nothing written.
    pub async fn insert_user(&self, identity_key: &str, active_storage: &str) -> Result<TableUser> {
        let now = Utc::now();
        let mut tx = self.write_tx().await?;
        refuse_another_on(&mut tx, identity_key).await?;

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
        super::commit(tx).await?;

        let user_id = result.last_insert_rowid();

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
    // to say: another program may add a user to the file while it is open.
    // Every call that names its caller is resolved here ([`Self::serves`]).

    /// Reads, as the store is opened, the user it serves.
    pub(super) async fn serve_the_one_it_holds(&self) -> Result<()> {
        // A file with no `users` table has not been migrated yet.
        let made: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'users')",
        )
        .fetch_one(self.way_out())
        .await?;
        if made && !self.is_shared() {
            self.served().await?;
        }
        Ok(())
    }

    /// The user this store serves: the one it held when it was opened, or the
    /// first it took since. `None` while it holds none. A store found to hold
    /// two before it served either is one of several, refused.
    async fn served(&self) -> Result<Option<(i64, String)>> {
        if let Some(served) = lock_read(&self.served)?.clone() {
            return Ok(Some(served));
        }
        let mut users: Vec<(i64, String)> =
            sqlx::query_as("SELECT user_id, identity_key FROM users LIMIT 2")
                .fetch_all(self.pool())
                .await?;
        if users.len() > 1 {
            self.refuse_second().await?;
        }
        let Some(user) = users.pop() else {
            return Ok(None);
        };
        // The first of two readers decides for both.
        Ok(Some(lock_write(&self.served)?.get_or_insert(user).clone()))
    }

    /// Whether `identity_key` is the one this store serves: `false` where it
    /// serves none yet, `Error::SharedStore` where it serves another. A store
    /// of several serves nobody, and answers here for the way out alone.
    async fn serves(&self, identity_key: &str) -> Result<bool> {
        if self.holds_several().await? {
            return Ok(true);
        }
        match self.served().await? {
            None => Ok(false),
            Some((_, served)) if served == identity_key => Ok(true),
            Some(_) => Err(self.refusal().await?),
        }
    }

    /// `Error::SharedStore`, naming this store.
    async fn refusal(&self) -> Result<Error> {
        Ok(refusal_on(&mut *self.way_out().acquire().await?).await?)
    }

    /// The user number `auth` carries, answered only when `auth` is the user
    /// this store serves. Every door that takes an `AuthId` reads its user
    /// here. Another identity is `SharedStore`; no number, and one that is not
    /// that user's, are one refusal, `AuthenticationRequired`.
    pub(super) async fn user_id_of(&self, auth: &AuthId) -> Result<i64> {
        self.refuse_second().await?;
        match (auth.user_id, self.served().await?) {
            (_, Some((_, served))) if served != auth.identity_key => Err(self.refusal().await?),
            (Some(user_id), Some((served, _))) if user_id == served => Ok(user_id),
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
        refuse_another_on(&mut tx, identity_key).await?;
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
        super::commit(tx).await?;

        Ok((user, inserted))
    }
}
