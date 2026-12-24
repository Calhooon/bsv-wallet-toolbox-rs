//! Who comes into a store that others use, and what is refused there.

use sqlx::SqliteConnection;

use super::holds_several_users_on;
use crate::error::{Error, Result};
use crate::storage::sqlx::StorageSqlx;
use crate::storage::traits::WalletStorageReader;

/// NAMED: a refusal is typed. A store of one user hears it here and in
/// [`refuse_a_chunk_on`], `Error::SharedStore`, of another user's coming.
///
/// Refuses the user `identity_key` where the store holds one user, another,
/// who has synced with it, since it takes no chunk once it holds two. A store
/// of several takes none already, so one more user there ends nobody's syncs.
/// A user has synced with this store when it holds any sync state of that
/// user, whatever its name and whether or not a chunk followed: a wallet that
/// has opened a sync with a store has made it its own. A store that was only
/// read from has none.
pub(in crate::storage::sqlx) async fn refuse_a_second_user_on(
    conn: &mut SqliteConnection,
    storage: &StorageSqlx,
    identity_key: &str,
) -> Result<()> {
    let refused: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sync_states s JOIN users u ON u.user_id = s.user_id \
          WHERE u.identity_key <> ?1 \
            AND NOT EXISTS (SELECT 1 FROM users o WHERE o.user_id <> u.user_id))",
    )
    .bind(identity_key)
    .fetch_one(conn)
    .await?;
    if refused {
        return Err(Error::shared_store(&storage.get_settings()));
    }
    Ok(())
}

/// Refuses a sync chunk for `identity_key` in a store that holds another
/// user. Asked on the chunk's own write, ahead of its first row, so no user
/// comes between the answer and the rows.
pub(in crate::storage::sqlx) async fn refuse_a_chunk_on(
    conn: &mut SqliteConnection,
    storage: &StorageSqlx,
    identity_key: &str,
) -> Result<()> {
    let refused: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM users WHERE identity_key <> ?)")
            .bind(identity_key)
            .fetch_one(conn)
            .await?;
    if refused {
        return Err(Error::shared_store(&storage.get_settings()));
    }
    Ok(())
}

/// Refuses a field for a certificate that is not `user_id`'s.
pub(in crate::storage::sqlx) async fn refuse_anothers_certificate_on(
    conn: &mut SqliteConnection,
    user_id: i64,
    certificate_id: i64,
) -> Result<()> {
    if !holds_several_users_on(&mut *conn).await? {
        return Ok(());
    }
    let own: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM certificates WHERE certificate_id = ? AND user_id = ?)",
    )
    .bind(certificate_id)
    .bind(user_id)
    .fetch_one(conn)
    .await?;
    if !own {
        return Err(Error::AccessDenied(format!(
            "Certificate {certificate_id} is not this user's"
        )));
    }
    Ok(())
}
