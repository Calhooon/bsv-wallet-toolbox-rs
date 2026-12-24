//! A STORE OF SEVERAL USERS: what a call or a pass does there, and nowhere
//! else but at the places marked `NAMED`, which a store of one user runs too.
//!
//! Users of one txid share its proof request, so a write asks what the other
//! users need of it, and a read answers the caller's rows alone.

mod abort;
mod beef;
mod coins;
mod demotion;
mod maintenance;
mod own_post;
mod reads;
mod receipt;
mod request;
mod sends;
mod signing;
mod take;
mod unmined_cause;
mod users;

pub(super) use abort::*;
pub(super) use beef::*;
pub(super) use coins::*;
pub(super) use demotion::*;
pub(super) use maintenance::*;
pub(super) use own_post::*;
pub(super) use reads::*;
pub(super) use receipt::*;
pub(super) use request::*;
pub(super) use sends::*;
pub(super) use signing::*;
pub(super) use take::*;
pub(super) use unmined_cause::*;
pub(super) use users::*;

use crate::storage::sqlx::StorageSqlx;
use crate::Result;

/// THE ONE DECISION. Does the store hold more than one user? Asked inside the
/// write that acts on it (a read asks on its own connection): with one user
/// the caller runs its own body, the code of a store nobody shares, and with
/// several the function here that its dispatch line names.
pub(in crate::storage::sqlx) async fn holds_several_users_on(
    conn: &mut sqlx::SqliteConnection,
) -> Result<bool> {
    let query = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM users LIMIT 1 OFFSET 1)");
    Ok(query.fetch_one(conn).await?)
}

/// [`holds_several_users_on`], for a caller with no connection of its own.
async fn several_users(storage: &StorageSqlx) -> Result<bool> {
    let mut conn = storage.pool().acquire().await?;
    holds_several_users_on(&mut conn).await
}
