//! The writer floor: a store whose floor is above this build is read and not
//! written.
//!
//! THE FLOOR is the one row of the `writer_floor` table (migration 010): the
//! lowest generation of this crate that may write to the store. A build writes
//! its own there when it migrates, and never lowers it. It is a stamp and no
//! more: a build from before 010 does not know it and is not stopped, so no
//! record of 010 may be read as if none had written since
//! (`recovery_reads.rs`).
//!
//! WHO READS IT: the writer connection, each time the pool opens one, and
//! `make_available` and `migrate`. Where the floor is above this build that
//! connection is set `query_only`, and every write is refused where it takes
//! the writer (`begin_immediate`, `acquire_writer`) with the word to upgrade.

use sqlx::{Pool, Sqlite, SqliteConnection};

use crate::error::{Error, Result};

/// The generation of this build as a writer: the number of the newest
/// migration a build must know to write to the store.
pub(crate) const WRITER_GENERATION: i64 = 10;

/// What a refused write is told.
pub(crate) const UPGRADE_TO_WRITE: &str =
    "this wallet store was upgraded by a newer bsv-wallet-toolbox-rs: \
     upgrade this program to write to it (it can still read it)";

/// The refusal of a write to the store of `conn`, a connection set to refuse
/// them.
pub(crate) async fn refusal_on(
    conn: &mut SqliteConnection,
) -> std::result::Result<Error, sqlx::Error> {
    let shared = super::one_wallet::shared_on(conn).await?;
    Ok(shared.unwrap_or_else(|| Error::InvalidOperation(UPGRADE_TO_WRITE.to_string())))
}

/// The store's floor: `None` where it has none.
pub(crate) async fn floor_on(
    conn: &mut SqliteConnection,
) -> std::result::Result<Option<i64>, sqlx::Error> {
    let has_floor: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'writer_floor')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !has_floor {
        return Ok(None);
    }
    sqlx::query_scalar("SELECT generation FROM writer_floor WHERE id = 1")
        .fetch_optional(&mut *conn)
        .await
}

/// Read the floor on `conn`, a writer connection, and set it `query_only`
/// where the store is above this build or holds several users
/// (`one_wallet`). Answers whether it does.
pub(crate) async fn heed_on(conn: &mut SqliteConnection) -> std::result::Result<bool, sqlx::Error> {
    let refuses = floor_on(&mut *conn)
        .await?
        .is_some_and(|floor| floor > WRITER_GENERATION)
        || super::one_wallet::shared_on(&mut *conn).await?.is_some();
    if refuses {
        sqlx::query("PRAGMA query_only = ON")
            .execute(&mut *conn)
            .await?;
    }
    Ok(refuses)
}

/// [`heed_on`] on the one connection of `writer`: the refusal of every write,
/// `None` where the store takes them.
pub(crate) async fn heed(writer: &Pool<Sqlite>) -> Result<Option<Error>> {
    let mut conn = writer
        .acquire()
        .await
        .map_err(super::storage_sqlx::writer_acquire_error)?;
    match heed_on(&mut conn).await? {
        true => Ok(Some(refusal_on(&mut conn).await?)),
        false => Ok(None),
    }
}

/// Whether `conn`, a writer connection, has been set to refuse writes.
pub(crate) async fn refuses(conn: &mut SqliteConnection) -> std::result::Result<bool, sqlx::Error> {
    sqlx::query_scalar("PRAGMA query_only")
        .fetch_one(conn)
        .await
}

/// Whether the store is above this build, asked of a reader.
pub(crate) async fn is_above_this_build(reader: &Pool<Sqlite>) -> Result<bool> {
    let mut conn = reader.acquire().await?;
    Ok(floor_on(&mut conn)
        .await?
        .is_some_and(|floor| floor > WRITER_GENERATION))
}

/// Raise the store's floor to this build's generation, in the migration's
/// write; a higher one is kept.
pub(crate) async fn stamp_on(conn: &mut SqliteConnection) -> Result<()> {
    sqlx::query(
        "INSERT INTO writer_floor (id, generation) VALUES (1, ?) \
         ON CONFLICT(id) DO UPDATE SET generation = max(generation, excluded.generation)",
    )
    .bind(WRITER_GENERATION)
    .execute(conn)
    .await?;
    Ok(())
}
