//! A STORE HOLDS ONE WALLET (#981).
//!
//! THE RULE (#1016): a user that holds nothing is never counted. A user holds
//! a wallet where a row of a table of [`HOLDINGS`] is its own; versions
//! before 0.14 wrote a `users` row and its default basket at one read with
//! another key, and such a row stays as it is, whatever its number.
//!
//! WHILE NO USER HOLDS ANYTHING there is no served identity: the store serves
//! each one that asks, writes its `users` row, and keeps nobody in memory.
//!
//! THE STORE BECOMES X'S in the write that first makes X hold something. A
//! write of a caller's knows whose it is (`StorageSqlx::of_user`), and asks as
//! it begins, inside its own transaction on the one writer, whether another
//! user holds ([`OneWallet::ask`]): of two that both try, the second reads what
//! the first committed, is refused and writes nothing. Whoever is found to
//! hold is kept in memory ([`Served`]) by the first call that finds it, for
//! every handle of the store; every other identity is refused at every door
//! (`storage_sqlx/users.rs`, the one place a caller is resolved), and the
//! store goes on serving X.
//!
//! A WRITE THAT NAMES NO USER (a migration, a proof's root check, the
//! monitor's) is refused only where the store holds several wallets.
//!
//! A FILE THAT HOLDS SEVERAL, as an earlier version made it, is not opened
//! ([`read_ahead`]): its wallets are counted before any statement that could
//! change it.
//!
//! WHERE ANOTHER PROGRAM WRITES ONE into the file of an open store that serves
//! X, which this crate's rule forbids, the store's next write ends it
//! ([`end`]): it writes nothing, and every read after it, by any handle, is
//! the refusal too. WHAT THAT WRITE READS: a row ADDED to any table that makes
//! a user a wallet since this handle's last look, found by its id. It does not
//! see a row whose `user_id` an update changes, nor a row written under an id
//! at or below one already seen; nothing in this crate writes either. The full
//! rule is asked at every opening. No read asks: until that write, one over a
//! table that names no user may answer a row the other program wrote.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock};

use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, Connection, Row, SqliteConnection, SqlitePool};

use super::storage_sqlx::writer_acquire_error;
use crate::error::{Error, Result};

type Asked<T> = std::result::Result<T, sqlx::Error>;

/// The user a store serves: the one that holds its wallet.
#[derive(Clone, Debug)]
pub(super) struct Served {
    pub(super) user_id: i64,
    pub(super) identity_key: String,
    /// The last row of each table of [`HOLDINGS`] known to be no other
    /// user's: a write reads those past it.
    read_to: Ids,
}

/// How sqlx names a store of `sqlite::memory:`, which has no file.
const IN_MEMORY: &str = "file:sqlx-in-memory-";

/// Whether there is a second user.
const SEVERAL: &str = "SELECT EXISTS (SELECT 1 FROM users LIMIT 1 OFFSET 1)";

/// The tables whose row makes its user a wallet. A basket, a label or a tag
/// makes none: a new user is given its default basket, and one a caller named
/// is a name alone until a transaction or an output, counted here, bears it.
const HOLDINGS: [&str; 6] = [
    "transactions",
    "outputs",
    "certificates",
    "certificate_fields",
    "commissions",
    "sync_states",
];

/// An id of each table of [`HOLDINGS`], in its order. Each table's key is an
/// `INTEGER PRIMARY KEY`, which SQLite also calls `rowid`.
type Ids = [i64; HOLDINGS.len()];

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

pub(super) async fn has_users_on(conn: &mut SqliteConnection) -> Asked<bool> {
    const MADE: &str =
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'users')";
    sqlx::query_scalar(MADE).fetch_one(conn).await
}

/// The tables the store of `conn` has: a removal cut short, by a version
/// before 0.14, left some.
async fn made_on(conn: &mut SqliteConnection) -> Asked<Vec<String>> {
    sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table'")
        .fetch_all(conn)
        .await
}

/// The last row of each table of [`HOLDINGS`]; 0 of one that is empty or not
/// there.
async fn last_on(conn: &mut SqliteConnection) -> Asked<Ids> {
    let made = made_on(conn).await?;
    let last = HOLDINGS.map(|table| match made.iter().any(|name| name == table) {
        true => format!("(SELECT ifnull(max(rowid), 0) FROM {table})"),
        false => "0".to_string(),
    });
    let last = format!("SELECT {}", last.join(", "));
    let row = sqlx::query(AssertSqlSafe(last)).fetch_one(conn).await?;
    let mut ids = Ids::default();
    for (at, id) in ids.iter_mut().enumerate() {
        *id = row.try_get(at)?;
    }
    Ok(ids)
}

/// The users of the store of `conn` that hold a wallet, read of the tables it
/// has.
async fn holders_on(conn: &mut SqliteConnection) -> Asked<Vec<(i64, String)>> {
    let made = made_on(conn).await?;
    let made = |table: &str| made.iter().any(|name| name == table);
    let holdings = HOLDINGS.into_iter().filter(|table| made(table));
    let holdings: Vec<String> = holdings
        .map(|table| format!("SELECT user_id FROM {table}"))
        .collect();
    if holdings.is_empty() || !made("users") {
        return Ok(Vec::new());
    }
    let holdings = holdings.join(" UNION ALL ");
    let mut users: Vec<(i64, String)> =
        sqlx::query_as("SELECT user_id, identity_key FROM users LIMIT 2")
            .fetch_all(&mut *conn)
            .await?;
    if users.len() > 1 {
        // No index of the two large tables leads with the user, so each is
        // read through, once.
        let holders =
            format!("SELECT user_id, identity_key FROM users WHERE user_id IN ({holdings})");
        return sqlx::query_as(AssertSqlSafe(holders)).fetch_all(conn).await;
    }
    if let Some((user_id, _)) = users.first() {
        // Of one user, as far as its first row.
        let holds = format!("SELECT EXISTS (SELECT 1 FROM ({holdings}) WHERE user_id = ?)");
        let holds: bool = sqlx::query_scalar(AssertSqlSafe(holds))
            .bind(user_id)
            .fetch_one(conn)
            .await?;
        if !holds {
            users.clear();
        }
    }
    Ok(users)
}

/// The user that holds the wallet of the store of `conn`; `None` while none
/// does, whatever users it has; where several do, the refusal.
pub(super) async fn the_one_on(conn: &mut SqliteConnection) -> Result<Option<Served>> {
    // Ahead of the holders, so that none of what it names is unread. Of one
    // user's store the other rows are unread: they may be of a user whose
    // `users` row is added later.
    let read_to = match several_on(conn).await? {
        true => last_on(conn).await?,
        false => Ids::default(),
    };
    let mut holders = holders_on(conn).await?;
    if holders.len() > 1 {
        return Err(refusal_on(conn, Some(holders.len())).await?);
    }
    Ok(holders.pop().map(|(user_id, identity_key)| Served {
        user_id,
        identity_key,
        read_to,
    }))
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
/// there is no such file or nobody holds anything in it.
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

/// What a write reads as it begins.
pub(super) enum Asks {
    /// Nobody else holds a wallet: it is written.
    Open,
    /// The store is another user's than the caller, who is refused.
    Anothers,
    /// It holds two wallets, or one beside the one it serves: it is ended.
    Several,
}

/// An open store, as its every handle and its writer share it: whom it serves,
/// and its readers. Every read of every handle is one of theirs, so to end
/// them is to end every call that reads.
///
/// One made by default serves nobody: its writes ask the whole rule
/// ([`holders_on`]).
#[derive(Clone, Default)]
pub(crate) struct OneWallet {
    /// The user found to hold the store's wallet; `None` until one is.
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

    fn now_served(&self) -> Option<Served> {
        let served = self.served.read().unwrap_or_else(PoisonError::into_inner);
        served.clone()
    }

    /// Serves `user` from now on, or whoever was first.
    pub(super) fn serve(&self, user: Served) -> Served {
        let mut served = self.served.write().unwrap_or_else(PoisonError::into_inner);
        served.get_or_insert(user).clone()
    }

    /// What `conn`, a write that has just begun, reads of whose the store is.
    /// `caller` is the user it writes for, `None` where it names none: that
    /// one is refused only where the store holds several wallets.
    pub(super) async fn ask(
        &self,
        conn: &mut SqliteConnection,
        caller: Option<i64>,
    ) -> Result<Asks> {
        let served = match self.now_served() {
            Some(served) => {
                if self.another_on(conn, &served).await? {
                    return Ok(Asks::Several);
                }
                served
            }
            None => match the_one_on(conn).await {
                Ok(None) => return Ok(Asks::Open),
                // Committed before this write began: it stays the holder.
                Ok(Some(holder)) => self.serve(holder),
                Err(Error::SharedStore { .. }) => return Ok(Asks::Several),
                Err(e) => return Err(e),
            },
        };
        match caller {
            Some(user_id) if user_id != served.user_id => Ok(Asks::Anothers),
            _ => Ok(Asks::Open),
        }
    }

    /// Whether a row that makes another user than `served` a wallet was added
    /// to the store of `conn`, a write. One step of `users` where there is no
    /// second one. Where there is, the rows of each table past the last one
    /// read: their numbers only grow, and where a last one is lower than it
    /// was (the tables made anew, or rows purged) all are read again.
    async fn another_on(&self, conn: &mut SqliteConnection, served: &Served) -> Asked<bool> {
        if !several_on(conn).await? {
            return Ok(false);
        }
        let read_to = served.read_to;
        let last = last_on(conn).await?;
        if last == read_to {
            return Ok(false);
        }
        let from = match last.iter().zip(&read_to).any(|(last, read)| last < read) {
            true => Ids::default(),
            false => read_to,
        };
        for ((table, from), last) in HOLDINGS.into_iter().zip(from).zip(last) {
            if from == last {
                continue;
            }
            let anothers =
                format!("SELECT EXISTS (SELECT 1 FROM {table} WHERE rowid > ? AND user_id <> ?)");
            let another: bool = sqlx::query_scalar(AssertSqlSafe(anothers))
                .bind(from)
                .bind(served.user_id)
                .fetch_one(&mut *conn)
                .await?;
            if another {
                return Ok(true);
            }
        }
        let mut now = self.served.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(now) = now.as_mut().filter(|now| now.user_id == served.user_id) {
            now.read_to = last;
        }
        Ok(false)
    }

    /// Whether the store of `conn` holds a wallet it may not: a second, or one
    /// that is not the served user's. The whole rule, whatever that user holds.
    async fn several_held_on(&self, conn: &mut SqliteConnection) -> Asked<bool> {
        let served = self.now_served();
        if let Some(served) = &served {
            if self.another_on(conn, served).await? {
                return Ok(true);
            }
        }
        let holders = holders_on(conn).await?;
        Ok(match served {
            Some(served) => holders.iter().any(|(user, _)| *user != served.user_id),
            None => holders.len() > 1,
        })
    }

    /// Ends the readers where the file of `conn`, a writer connection just
    /// opened, holds a wallet of any kind it may not. The first connection
    /// opens ahead of the readers and asks nothing: the opening does.
    pub(super) async fn end_if_several_on(&self, conn: &mut SqliteConnection) -> Asked<()> {
        let Some(pool) = self.readers.get() else {
            return Ok(());
        };
        if self.several_held_on(conn).await? {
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
/// handle ([`OneWallet::end_if_several_on`]).
pub(super) async fn end(writer: &SqlitePool) -> Result<Error> {
    let conn = writer.acquire().await.map_err(writer_acquire_error)?;
    conn.close().await?;
    let mut conn = writer.acquire().await.map_err(writer_acquire_error)?;
    Ok(refusal_on(&mut conn, None).await?)
}
