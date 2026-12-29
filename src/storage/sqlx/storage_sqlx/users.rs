use super::WriteOne;
use super::{
    lock_read, lock_write, AuthId, Error, Result, StorageSqlx, TableUser, Utc, WalletStorageReader,
};
use crate::storage::sqlx::one_wallet::{has_users_on, refusal_on, the_one_on, Served};
use crate::storage::sqlx::stored_rows::get;

/// The `users` row as the entity.
fn user_of(row: &sqlx::sqlite::SqliteRow) -> Result<TableUser> {
    Ok(TableUser {
        user_id: get(row, "user_id")?,
        identity_key: get(row, "identity_key")?,
        active_storage: get(row, "active_storage")?,
        created_at: get(row, "created_at")?,
        updated_at: get(row, "updated_at")?,
    })
}

impl StorageSqlx {
    // =========================================================================
    // User Repository
    // =========================================================================

    /// Find a user of the store by identity key: `None` where it has no such
    /// row. It answers through the judgment every other call does, so a host
    /// may ask it straight after the opening: where another user holds a
    /// wallet it is refused (`Error::SharedStore`); while no user holds
    /// anything nobody is, whatever rows `users` has, and asking gives the store
    /// to nobody.
    pub async fn find_user(&self, identity_key: &str) -> Result<Option<TableUser>> {
        if !self.serves(identity_key).await?
            && !has_users_on(&mut *self.pool().acquire().await?).await?
        {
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

        row.as_ref().map(user_of).transpose()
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

        let Some(user) = row.as_ref().map(user_of).transpose()? else {
            return Ok(None);
        };
        match self.served().await? {
            Some(served) if served.identity_key != user.identity_key => Err(self.refusal().await?),
            _ => Ok(Some(user)),
        }
    }

    /// Insert a user. Refused (`Error::SharedStore`), nothing written, where
    /// another holds a wallet in the store.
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
        super::commit(tx).await?;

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
        .write_on(&self.of_user(user_id))
        .await?;

        Ok(())
    }
}

impl StorageSqlx {
    // WHO THE CALLER IS. A store serves one identity from the moment one holds
    // a wallet in it, and any that asks before that. Every call that names its
    // caller is resolved here.

    /// The store is open: `read` is the user that held it as it was read ahead
    /// of that. Where none was read, it is asked now that it is open.
    pub(super) async fn serve(&self, read: Option<Served>) -> Result<()> {
        *lock_write(&self.one_wallet.served)? = read;
        self.served().await.map(drop)
    }

    /// The user this store serves: the one that holds its wallet. `None` while
    /// none holds anything, asked of the store each time and kept nowhere. A
    /// store that came to hold two wallets before it served either is refused.
    async fn served(&self) -> Result<Option<Served>> {
        if let Some(served) = lock_read(&self.one_wallet.served)?.clone() {
            return Ok(Some(served));
        }
        let mut conn = self.pool().acquire().await?;
        let holder = the_one_on(&mut conn).await?;
        Ok(holder.map(|user| self.one_wallet.serve(user)))
    }

    /// Whether `identity_key` is the one this store serves: `false` where it
    /// serves none yet, `Error::SharedStore` where it serves another.
    async fn serves(&self, identity_key: &str) -> Result<bool> {
        match self.served().await? {
            None => Ok(false),
            Some(served) if served.identity_key == identity_key => Ok(true),
            Some(_) => Err(self.refusal().await?),
        }
    }

    /// Refuses `identity_key` in `tx`, the write that would add its user,
    /// where another holds the store's wallet: `tx` read that as it began.
    async fn refuse_another_on(
        &self,
        tx: &mut sqlx::SqliteConnection,
        identity_key: &str,
    ) -> Result<()> {
        let served = lock_read(&self.one_wallet.served)?.clone();
        match served {
            Some(served) if served.identity_key != identity_key => Err(refusal_on(tx, None).await?),
            _ => Ok(()),
        }
    }

    /// Refuses `identity_key` in `tx`, the write that would remove the store,
    /// where another holds its wallet. Read of the file itself, not of what
    /// is kept in memory: nothing undoes this write, and another program may
    /// have made the store anew.
    pub(super) async fn refuse_unless_its_on(
        &self,
        tx: &mut sqlx::SqliteConnection,
        identity_key: &str,
    ) -> Result<()> {
        match the_one_on(tx).await? {
            Some(holder) if holder.identity_key != identity_key => Err(refusal_on(tx, None).await?),
            _ => Ok(()),
        }
    }

    /// This store as its user number `user_id` writes to it: every write
    /// through the handle asks, as it begins, whether another user holds a
    /// wallet, and is refused where one does.
    pub(in crate::storage::sqlx) fn of_user(&self, user_id: i64) -> Self {
        let mut store = self.clone();
        store.writes_for = Some(user_id);
        store
    }

    /// The caller of a door that writes: its number ([`Self::user_id_of`]) and
    /// the store as it writes to it ([`Self::of_user`]).
    pub(super) async fn caller(&self, auth: &AuthId) -> Result<(Self, i64)> {
        let user_id = self.user_id_of(auth).await?;
        Ok((self.of_user(user_id), user_id))
    }

    /// `Error::SharedStore`, naming this store.
    async fn refusal(&self) -> Result<Error> {
        Ok(refusal_on(&mut *self.pool().acquire().await?, None).await?)
    }

    /// The user number `auth` carries, answered only when it is that of
    /// `auth`'s identity in this store. Every door that takes an `AuthId` reads
    /// its user here. Where the store serves another identity it is
    /// `SharedStore`; no number, and one that is not that user's, are one
    /// refusal, `AuthenticationRequired`.
    pub(super) async fn user_id_of(&self, auth: &AuthId) -> Result<i64> {
        let held = match self.served().await? {
            Some(served) if served.identity_key == auth.identity_key => Some(served.user_id),
            _ => self.find_user(&auth.identity_key).await?.map(|u| u.user_id),
        };
        match (auth.user_id, held) {
            (Some(user_id), Some(held)) if user_id == held => Ok(user_id),
            _ => Err(Error::AuthenticationRequired),
        }
    }

    pub(super) async fn find_or_insert_user_impl(
        &self,
        identity_key: &str,
    ) -> Result<(TableUser, bool)> {
        // A user the store has is answered from a reader, one that asks while
        // another holds a wallet refused there.
        if let Some(user) = self.find_user(identity_key).await? {
            return Ok((user, false));
        }

        // Otherwise one write: the row is inserted only if absent and then
        // read, so callers at once for one identity are answered the same
        // row and exactly one is told it is new; that one also writes the
        // user's default basket, in the same transaction. An identity that
        // finds another holding a wallet is refused in it.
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
        let user = user_of(&row)?;
        if inserted {
            super::baskets::insert_default_basket_on(&mut tx, user.user_id, now).await?;
        }
        super::commit(tx).await?;

        Ok((user, inserted))
    }
}
