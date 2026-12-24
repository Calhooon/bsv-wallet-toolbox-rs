//! A STORE OF SEVERAL USERS: what a call or a pass does there, and nowhere
//! else.
//!
//! Users of one txid share its proof request, so a write asks what the other
//! users need of it, and a read answers the caller's rows alone.

mod coins;
mod reads;
mod receipt;
mod request;
mod signing;
mod unmined_cause;

pub(super) use coins::*;
pub(super) use reads::*;
pub(super) use receipt::*;
pub(super) use request::*;
pub(super) use signing::*;
pub(super) use unmined_cause::*;

use crate::Result;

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
