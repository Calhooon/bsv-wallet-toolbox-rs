use super::{
    lock_read, lock_write, AuthId, Error, Result, Row, StorageSqlx, TableUser, Utc,
    WalletStorageReader,
};

/// The most users whose identity key is held in memory; past it the held ones
/// are let go and read again as they are asked for.
const KNOWN_USERS_LIMIT: usize = 10_000;

/// The one statement that makes a user, `?1` its identity key: no row where
/// this store holds one user, another, who has synced with it, since it takes
/// no chunk once it holds two. A store of several takes none already, so one
/// more user there ends nobody's syncs. A user has synced with this store when
/// it holds any sync state of that user, whatever its name and whether or not
/// a chunk followed: a wallet that has opened a sync with a store has made it
/// its own. A store that was only read from has none.
const INSERT_USER: &str =
    "INSERT INTO users (identity_key, active_storage, created_at, updated_at) \
     SELECT ?1, ?2, ?3, ?3 WHERE NOT EXISTS \
       (SELECT 1 FROM sync_states s JOIN users u ON u.user_id = s.user_id \
        WHERE u.identity_key <> ?1 \
          AND NOT EXISTS (SELECT 1 FROM users o WHERE o.user_id <> u.user_id))";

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

/// Does the store hold a user beside `user_id`? With none, no request is
/// shared: none keeps a word, bytes or an id for the sake of another user.
pub(in crate::storage::sqlx) async fn holds_another_user_on(
    conn: &mut sqlx::SqliteConnection,
    user_id: i64,
) -> Result<bool> {
    let sql = "SELECT EXISTS (SELECT 1 FROM users WHERE user_id <> ?)";
    let query = sqlx::query_scalar(sql).bind(user_id);
    Ok(query.fetch_one(conn).await?)
}

/// Does the store hold more than one user? For the store's own passes, which
/// act for no user: with one, or none, no request is shared.
pub(in crate::storage::sqlx) async fn holds_several_users_on(
    conn: &mut sqlx::SqliteConnection,
) -> Result<bool> {
    let query = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM users LIMIT 1 OFFSET 1)");
    Ok(query.fetch_one(conn).await?)
}

impl StorageSqlx {
    // =========================================================================
    // User Repository
    // =========================================================================

    /// Find a user by identity key.
    pub async fn find_user(&self, identity_key: &str) -> Result<Option<TableUser>> {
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

    /// Find a user by ID.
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

        Ok(row.as_ref().map(user_of))
    }

    /// Insert a new user; `Error::SharedStore` in a store whose one user has
    /// synced with it.
    pub async fn insert_user(&self, identity_key: &str, active_storage: &str) -> Result<TableUser> {
        let now = Utc::now();

        let result = sqlx::query(INSERT_USER)
            .bind(identity_key)
            .bind(active_storage)
            .bind(now)
            .execute(&mut *self.writer_conn().await?)
            .await?;
        if result.rows_affected() == 0 {
            return Err(Error::shared_store(&self.get_settings()));
        }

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
        .execute(&mut *self.writer_conn().await?)
        .await?;

        Ok(())
    }
}

impl StorageSqlx {
    /// The user number `auth` carries, answered only when this store's `users`
    /// row of that number carries `auth`'s identity key. Every door that takes
    /// an `AuthId` reads its user here. No number, a number no row has and a
    /// number of another identity are one refusal, `AuthenticationRequired`.
    ///
    /// A number's identity never changes while the store stands, so a row once
    /// read is held in memory (`destroy` lets go of them). A number no row has
    /// is not held: a user inserted later is read then.
    pub(super) async fn user_id_of(&self, auth: &AuthId) -> Result<i64> {
        let user_id = auth.user_id.ok_or(Error::AuthenticationRequired)?;
        let known = lock_read(&self.known_users)?
            .get(&user_id)
            .map(|identity_key| *identity_key == auth.identity_key);
        let is_theirs = match known {
            Some(is_theirs) => is_theirs,
            None => {
                let user = self
                    .find_user_by_id(user_id)
                    .await?
                    .ok_or(Error::AuthenticationRequired)?;
                let is_theirs = user.identity_key == auth.identity_key;
                let mut held = lock_write(&self.known_users)?;
                if held.len() >= KNOWN_USERS_LIMIT {
                    held.clear();
                }
                held.insert(user_id, user.identity_key);
                is_theirs
            }
        };
        if is_theirs {
            Ok(user_id)
        } else {
            Err(Error::AuthenticationRequired)
        }
    }

    /// The user's row, made if absent; `Error::SharedStore`, nothing written,
    /// where that would be the second user of a store its one user has synced
    /// with.
    pub(super) async fn find_or_insert_user_impl(
        &self,
        identity_key: &str,
    ) -> Result<(TableUser, bool)> {
        // A user the store holds is answered from a reader.
        if let Some(user) = self.find_user(identity_key).await? {
            return Ok((user, false));
        }

        // Otherwise one write: the row is inserted only if absent and then
        // read, so callers at once for one identity are answered the same
        // row and exactly one is told it is new; that one also writes the
        // user's default basket, in the same transaction.
        let active_storage = self.get_settings().storage_identity_key;
        let now = Utc::now();
        let mut tx = self.write_tx().await?;
        let on_conflict = " ON CONFLICT(identity_key) DO NOTHING";
        let insert = sqlx::AssertSqlSafe(format!("{INSERT_USER}{on_conflict}"));
        let inserted = sqlx::query(insert)
            .bind(identity_key)
            .bind(&active_storage)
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
        .fetch_optional(&mut *tx)
        .await?;
        // Neither held nor made: this store's one user has synced with it.
        let Some(user) = row.as_ref().map(user_of) else {
            return Err(Error::shared_store(&self.get_settings()));
        };
        if inserted {
            super::baskets::insert_default_basket_on(&mut tx, user.user_id, now).await?;
        }
        super::commit(tx).await?;

        Ok((user, inserted))
    }
}
