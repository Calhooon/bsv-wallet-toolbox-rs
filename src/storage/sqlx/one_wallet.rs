//! A STORE HOLDS ONE WALLET (#981).
//!
//! A SECOND ONE IS REFUSED ([`refuse_another_on`]) in the write that would
//! add its `users` row: `find_or_insert_user` and `insert_user`, the two that
//! add one.
//!
//! ITS ONE IDENTITY is the one it held when it was opened, or the first it
//! took since (`storage_sqlx/users.rs`, the one place a caller is resolved):
//! another is refused at every door.
//!
//! A FILE THAT HOLDS SEVERAL, as an earlier version made it, is not served:
//! its opening is refused.
//!
//! WHERE ANOTHER PROGRAM ADDS ONE to the file of an open store, which this
//! crate's rule forbids, the store's next write ends it. Every write reads the
//! count of users inside its own transaction ([`several_on`], in
//! `begin_immediate`); one that finds a second writes nothing, and every read
//! after it, by any handle, is the refusal too ([`Readers`]). No read asks:
//! until that write, one over a table that names no user may answer a row the
//! other program wrote.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{SqliteConnection, SqlitePool};

use super::storage_sqlx::writer_acquire_error;
use crate::error::{Error, Result};

/// The user a store serves: its number and its identity key.
pub(super) type Served = (i64, String);

/// Whether there is a second user.
const SEVERAL: &str = "SELECT EXISTS (SELECT 1 FROM users LIMIT 1 OFFSET 1)";

/// Whether the store of `conn`, a write, holds a second user: one step of the
/// table. A store with no such table, before its first migration or once it is
/// destroyed, holds none.
pub(super) async fn several_on(
    conn: &mut SqliteConnection,
) -> std::result::Result<bool, sqlx::Error> {
    let asked = sqlx::query_scalar(SEVERAL).fetch_one(&mut *conn).await;
    match asked {
        Err(_) if !has_users_on(conn).await? => Ok(false),
        asked => asked,
    }
}

async fn has_users_on(conn: &mut SqliteConnection) -> std::result::Result<bool, sqlx::Error> {
    const MADE: &str =
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'users')";
    sqlx::query_scalar(MADE).fetch_one(conn).await
}

/// The one user of the store of `conn`, `None` while it has none; one that
/// holds several is refused.
pub(super) async fn the_one_on(conn: &mut SqliteConnection) -> Result<Option<Served>> {
    if !has_users_on(conn).await? {
        return Ok(None);
    }
    let mut users: Vec<Served> = sqlx::query_as("SELECT user_id, identity_key FROM users LIMIT 2")
        .fetch_all(&mut *conn)
        .await?;
    match users.len() {
        0 | 1 => Ok(users.pop()),
        _ => Err(refusal_on(conn).await?),
    }
}

/// Refuses `identity_key` where the store of `conn`, a write, holds another.
pub(super) async fn refuse_another_on(
    conn: &mut SqliteConnection,
    identity_key: &str,
) -> Result<()> {
    let another: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM users WHERE identity_key <> ?)")
            .bind(identity_key)
            .fetch_one(&mut *conn)
            .await?;
    match another {
        true => Err(refusal_on(conn).await?),
        false => Ok(()),
    }
}

/// `Error::SharedStore`, naming the store of `conn`.
pub(super) async fn refusal_on(
    conn: &mut SqliteConnection,
) -> std::result::Result<Error, sqlx::Error> {
    let settings: Option<(String, String)> =
        sqlx::query_as("SELECT storage_name, storage_identity_key FROM settings LIMIT 1")
            .fetch_optional(conn)
            .await?;
    let (name, key) = settings.unwrap_or_default();
    Ok(Error::SharedStore {
        store: format!("{name:?} ({key})"),
    })
}

/// The readers of an open store, as its writer holds them: every read of every
/// handle is one of theirs, so to end them is to end every call that reads.
#[derive(Clone, Default)]
pub(super) struct Readers {
    pool: Arc<OnceLock<SqlitePool>>,
    /// Asked for each connection the pool hands out.
    pub(super) ended: Arc<AtomicBool>,
}

impl Readers {
    /// The store is open: `pool` is its readers.
    pub(super) fn are(&self, pool: SqlitePool) {
        self.pool.get_or_init(|| pool);
    }

    /// Ends the readers where the file of `conn`, a writer connection just
    /// opened, holds several users. The first connection opens ahead of the
    /// readers and asks nothing: the opening does.
    pub(super) async fn end_if_several_on(
        &self,
        conn: &mut SqliteConnection,
    ) -> std::result::Result<(), sqlx::Error> {
        let Some(pool) = self.pool.get() else {
            return Ok(());
        };
        if several_on(conn).await? {
            // SQLite is asked for a file system named by the refusal's text.
            // There is none, so no connection opens, and its error, `no such
            // vfs: <the text>`, is read back as the refusal where any sqlx
            // error is converted. The name travels in the file's URI, where a
            // space would be read back as a plus: a no-break one goes instead.
            let refusal = refusal_on(conn).await?.to_string();
            let options = SqliteConnectOptions::clone(&pool.connect_options());
            pool.set_connect_options(options.vfs(refusal.replace(' ', "\u{a0}")));
            self.ended.store(true, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// Ends the open store of `writer`, whose file another program has added a
/// second user to, and answers the refusal. The writer's one connection is
/// opened again, and as it opens it ends the readers of every handle
/// ([`Readers::end_if_several_on`]).
pub(super) async fn end(writer: &SqlitePool) -> Result<Error> {
    let conn = writer.acquire().await.map_err(writer_acquire_error)?;
    conn.close().await?;
    let mut conn = writer.acquire().await.map_err(writer_acquire_error)?;
    Ok(refusal_on(&mut conn).await?)
}
