//! A STORE HOLDS ONE WALLET (#981).
//!
//! WHO IS COUNTED (#1016): a store holds one wallet where at most one of its
//! users holds anything a wallet owns, a row of one of the tables
//! [`HOLDERS`] reads. A user that holds nothing is not counted, whatever its
//! number: versions before 0.14 wrote a `users` row and its default basket at
//! one read with another key. Its rows stay as they are. A store of one user
//! is that user's, whatever it holds.
//!
//! A SECOND ONE IS REFUSED ([`refuse_another_on`]) in the write that would
//! add its `users` row: `find_or_insert_user` and `insert_user`, the two that
//! add one.
//!
//! ITS ONE IDENTITY is the one that held it when it was opened, or the first
//! that asked since (`storage_sqlx/users.rs`, the one place a caller is
//! resolved): another is refused at every door.
//!
//! A FILE THAT HOLDS SEVERAL, as an earlier version made it, is not opened
//! ([`read_ahead`]): its wallets are counted before any statement that could
//! change it.
//!
//! WHERE ANOTHER PROGRAM WRITES ONE into the file of an open store, which this
//! crate's rule forbids, the store's next write ends it. Every write reads,
//! inside its own transaction, whether another user than the one served has
//! come to hold a transaction or an output ([`OneWallet::another_on`], in
//! `begin_immediate`); one that finds such a row writes nothing, and every
//! read after it, by any handle, is the refusal too. No read asks: until that
//! write, one over a table that names no user may answer a row the other
//! program wrote.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock};

use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, SqliteConnection, SqlitePool};

use super::storage_sqlx::writer_acquire_error;
use crate::error::{Error, Result};

type Asked<T> = std::result::Result<T, sqlx::Error>;

/// The user a store serves.
#[derive(Clone, Debug)]
pub(super) struct Served {
    pub(super) user_id: i64,
    pub(super) identity_key: String,
    /// The last transaction and the last output known to be no other user's:
    /// a write reads those past them.
    read_to: (i64, i64),
}

impl Served {
    pub(super) fn new(user_id: i64, identity_key: String) -> Self {
        Self {
            user_id,
            identity_key,
            read_to: (0, 0),
        }
    }
}

/// How sqlx names a store of `sqlite::memory:`, which has no file.
const IN_MEMORY: &str = "file:sqlx-in-memory-";

/// Whether there is a second user.
const SEVERAL: &str = "SELECT EXISTS (SELECT 1 FROM users LIMIT 1 OFFSET 1)";

/// The users that hold a wallet. A basket, a label or a tag makes none: a new
/// user is given its default basket, and one a caller named is a name alone
/// until a transaction or an output, counted here, bears it. No index of the
/// two large tables leads with the user, so each is read through, once.
const HOLDERS: &str = "SELECT user_id, identity_key FROM users WHERE user_id IN ( \
     SELECT user_id FROM transactions UNION SELECT user_id FROM outputs \
     UNION SELECT user_id FROM certificates UNION SELECT user_id FROM certificate_fields \
     UNION SELECT user_id FROM commissions UNION SELECT user_id FROM sync_states)";

/// The last transaction and the last output.
const LAST: &str = "SELECT (SELECT ifnull(max(transaction_id), 0) FROM transactions), \
     (SELECT ifnull(max(output_id), 0) FROM outputs)";

/// Whether a transaction or an output past the last ones read is another's.
const ANOTHERS: &str = "SELECT \
     EXISTS (SELECT 1 FROM transactions WHERE transaction_id > ?1 AND user_id <> ?3) \
     OR EXISTS (SELECT 1 FROM outputs WHERE output_id > ?2 AND user_id <> ?3)";

/// Whether the store of `conn` has a second user, whatever it holds: one step
/// of the table. A store with no such table, before its first migration or
/// once it is destroyed, has none.
async fn several_on(conn: &mut SqliteConnection) -> Asked<bool> {
    let asked = sqlx::query_scalar(SEVERAL).fetch_one(&mut *conn).await;
    match asked {
        Err(_) if !has_users_on(conn).await? => Ok(false),
        asked => asked,
    }
}

async fn has_users_on(conn: &mut SqliteConnection) -> Asked<bool> {
    const MADE: &str =
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'users')";
    sqlx::query_scalar(MADE).fetch_one(conn).await
}

/// The one user of the store of `conn`: its only one, or of several the one
/// that holds a wallet. `None` while it has no user, or several and none of
/// them holds anything; where several do, the refusal.
pub(super) async fn the_one_on(conn: &mut SqliteConnection) -> Result<Option<Served>> {
    if !has_users_on(conn).await? {
        return Ok(None);
    }
    let mut users: Vec<(i64, String)> =
        sqlx::query_as("SELECT user_id, identity_key FROM users LIMIT 2")
            .fetch_all(&mut *conn)
            .await?;
    let mut read_to = (0, 0);
    if users.len() > 1 {
        // Ahead of the holders, so that none of what it names is unread.
        read_to = sqlx::query_as(LAST).fetch_one(&mut *conn).await?;
        users = sqlx::query_as(HOLDERS).fetch_all(&mut *conn).await?;
    }
    if users.len() > 1 {
        return Err(refusal_on(conn, Some(users.len())).await?);
    }
    Ok(users.pop().map(|(user_id, identity_key)| Served {
        read_to,
        ..Served::new(user_id, identity_key)
    }))
}

/// The user of `identity_key` in the store of `conn`, where it has one.
pub(super) async fn user_on(
    conn: &mut SqliteConnection,
    identity_key: &str,
) -> Asked<Option<Served>> {
    if !has_users_on(conn).await? {
        return Ok(None);
    }
    let number: Option<i64> =
        sqlx::query_scalar("SELECT user_id FROM users WHERE identity_key = ?")
            .bind(identity_key)
            .fetch_optional(conn)
            .await?;
    Ok(number.map(|number| Served::new(number, identity_key.to_string())))
}

/// Refuses `identity_key` where the store of `conn`, a write, is another's.
pub(super) async fn refuse_another_on(
    conn: &mut SqliteConnection,
    identity_key: &str,
) -> Result<()> {
    match the_one_on(conn).await? {
        Some(one) if one.identity_key != identity_key => Err(refusal_on(conn, None).await?),
        _ => Ok(()),
    }
}

/// `Error::SharedStore`, naming the store of `conn` and, where they were
/// counted, how many of its users hold a wallet.
pub(super) async fn refusal_on(
    conn: &mut SqliteConnection,
    holders: Option<usize>,
) -> Asked<Error> {
    let settings: Option<(String, String)> =
        sqlx::query_as("SELECT storage_name, storage_identity_key FROM settings LIMIT 1")
            .fetch_optional(&mut *conn)
            .await?;
    let (name, key) = settings.unwrap_or_default();
    let counted = match holders {
        Some(holders) => {
            let users: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users")
                .fetch_one(conn)
                .await?;
            format!("; {holders} of its {users} users hold a wallet")
        }
        None => String::new(),
    };
    Ok(Error::SharedStore {
        store: format!("{name:?} ({key}{counted})"),
    })
}

/// The one user of the file that `options` name, read AHEAD OF ITS OPENING,
/// which writes to it (the journal's mode, the tables a later version added).
/// On every path the count comes before any statement of this crate that could
/// change the file: a file that holds several is refused here, and one whose
/// users cannot be read is answered with that error, not opened. `None` where
/// there is no such file or it has no user yet.
///
/// It is read through a connection that cannot write, told that nothing moves
/// (`immutable`), or SQLite would leave a journal and its index beside the
/// file; but not where a journal with writes in it stands there, which it must
/// read, nor where SQLite reads the name as a URI, whose file it alone knows.
///
/// A rollback journal that a crash left is one such a connection cannot read
/// past. Then a connection of the caller's own mode asks, and the count is its
/// first statement: SQLite itself undoes the cut transaction, as for any
/// reader, and nothing else is written. Where that mode is read-only too the
/// file is read as it stands, without the journal, only to say which refusal
/// it is: it does not open either way.
pub(super) async fn read_ahead(options: &SqliteConnectOptions) -> Result<Option<Served>> {
    let name = options.get_filename();
    let named = |start| name.to_str().is_some_and(|name| name.starts_with(start));
    let uri = named("file:");
    if named(IN_MEMORY) || !(uri || name.is_file()) {
        return Ok(None);
    }
    // SQLite keeps a journal beside the file itself, not beside a link to it.
    let file = std::fs::canonicalize(name).unwrap_or_else(|_| name.to_owned());
    let journal = ["-wal", "-journal"]
        .iter()
        .any(|end| std::fs::metadata(beside(&file, end)).is_ok_and(|journal| journal.len() > 0));
    let own = options.clone().create_if_missing(false);
    let look = own.clone().read_only(true);
    // A busy file is an answer: it has been waited for as an opening waits.
    let answers = |read: &Result<Option<Served>>| {
        use Error::{SharedStore, StoreBusy};
        matches!(read, Ok(_) | Err(SharedStore { .. } | StoreBusy { .. }))
    };
    let read = the_one_of(&look.clone().immutable(!uri && !journal)).await;
    if answers(&read) {
        return read;
    }
    let read = the_one_of(&own).await;
    if answers(&read) {
        return read;
    }
    match the_one_of(&look.immutable(true)).await {
        Err(refusal @ Error::SharedStore { .. }) => Err(refusal),
        _ => read,
    }
}

/// [`the_one_on`] as the first statement of a connection of its own; `None`
/// where none opens, as where there is no file.
async fn the_one_of(options: &SqliteConnectOptions) -> Result<Option<Served>> {
    let Ok(mut conn) = options.connect().await else {
        return Ok(None);
    };
    let one = the_one_on(&mut conn).await;
    // It wrote nothing that could fail.
    let _ = conn.close().await;
    one
}

/// The file SQLite keeps beside `file` under its name and `suffix`.
fn beside(file: &Path, suffix: &str) -> PathBuf {
    let mut name = file.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

/// An open store, as its every handle and its writer share it: whom it serves,
/// and its readers. Every read of every handle is one of theirs, so to end
/// them is to end every call that reads.
///
/// One made by default knows of nobody served: its writes ask the whole rule
/// ([`HOLDERS`]) wherever there is a second user.
#[derive(Clone, Default)]
pub(crate) struct OneWallet {
    pub(super) served: Arc<RwLock<Option<Served>>>,
    readers: Arc<OnceLock<SqlitePool>>,
    /// Asked for each connection the readers hand out.
    pub(super) ended: Arc<AtomicBool>,
}

impl OneWallet {
    /// The store is open: `pool` is its readers.
    pub(super) fn is_read_by(&self, pool: SqlitePool) {
        self.readers.get_or_init(|| pool);
    }

    /// Whether another user than the one served holds a wallet in the store of
    /// `conn`, a write. One step of the table where there is no second user.
    /// Where there is one, the transactions and the outputs the last write had
    /// not read yet: their numbers only grow, and where the last one is lower
    /// than it was (the tables made anew, or rows purged) all are read again.
    pub(super) async fn another_on(&self, conn: &mut SqliteConnection) -> Asked<bool> {
        if !several_on(conn).await? {
            return Ok(false);
        }
        let served = self
            .served
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let Some(Served {
            user_id, read_to, ..
        }) = served
        else {
            let holders: Vec<(i64, String)> = sqlx::query_as(HOLDERS).fetch_all(conn).await?;
            return Ok(holders.len() > 1);
        };
        let last: (i64, i64) = sqlx::query_as(LAST).fetch_one(&mut *conn).await?;
        if last == read_to {
            return Ok(false);
        }
        let from = match last.0 < read_to.0 || last.1 < read_to.1 {
            true => (0, 0),
            false => read_to,
        };
        let another: bool = sqlx::query_scalar(ANOTHERS)
            .bind(from.0)
            .bind(from.1)
            .bind(user_id)
            .fetch_one(conn)
            .await?;
        if !another {
            let mut served = self.served.write().unwrap_or_else(PoisonError::into_inner);
            if let Some(served) = served.as_mut().filter(|now| now.user_id == user_id) {
                served.read_to = last;
            }
        }
        Ok(another)
    }

    /// Ends the readers where the file of `conn`, a writer connection just
    /// opened, holds another's wallet. The first connection opens ahead of the
    /// readers and asks nothing: the opening does.
    pub(super) async fn end_if_another_on(&self, conn: &mut SqliteConnection) -> Asked<()> {
        let Some(pool) = self.readers.get() else {
            return Ok(());
        };
        if self.another_on(conn).await? {
            // SQLite is asked for a file system named by the refusal's text.
            // There is none, so no connection opens, and its error, `no such
            // vfs: <the text>`, is read back as the refusal where any sqlx
            // error is converted. The name travels in the file's URI, where a
            // space would be read back as a plus: a no-break one goes instead.
            let refusal = refusal_on(conn, None).await?.to_string();
            let options = SqliteConnectOptions::clone(&pool.connect_options());
            pool.set_connect_options(options.vfs(refusal.replace(' ', "\u{a0}")));
            self.ended.store(true, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// Ends the open store of `writer`, into whose file another program has
/// written a second wallet, and answers the refusal. The writer's one
/// connection is opened again, and as it opens it ends the readers of every
/// handle ([`OneWallet::end_if_another_on`]).
pub(super) async fn end(writer: &SqlitePool) -> Result<Error> {
    let conn = writer.acquire().await.map_err(writer_acquire_error)?;
    conn.close().await?;
    let mut conn = writer.acquire().await.map_err(writer_acquire_error)?;
    Ok(refusal_on(&mut conn, None).await?)
}
