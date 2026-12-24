//! A signed transaction whose request another user's post already moved past
//! the post reads `unproven` before its own wallet has posted it.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use sqlx::SqliteConnection;

use super::has_checked_proof_on;
use crate::storage::sqlx::StorageSqlx;
use crate::Result;

/// How long the word of the wallet's own post is waited for. A wallet that
/// cannot build the post gives the action up at once; one that never tells
/// (its process ended, its server posts for it) leaves no action to give up.
const WAITS: Duration = Duration::from_secs(60);

/// The transactions (user, txid) queued for their own wallet's post and not
/// heard of since. In memory, one for all handles of a store.
#[derive(Default)]
pub(in crate::storage::sqlx) struct OwnPosts(Mutex<HashMap<(i64, String), Instant>>);

impl OwnPosts {
    fn with<T>(&self, act: impl FnOnce(&mut HashMap<(i64, String), Instant>) -> T) -> T {
        let mut waiting = self.0.lock().unwrap_or_else(|e| e.into_inner());
        waiting.retain(|_, since| since.elapsed() < WAITS);
        act(&mut waiting)
    }

    /// `txid` follows its request and is handed to its wallet to post.
    pub(super) fn await_for(&self, user_id: i64, txid: &str) {
        self.with(|waiting| waiting.insert((user_id, txid.to_string()), Instant::now()));
    }

    /// The wallet told what its post met.
    pub(in crate::storage::sqlx) fn heard(&self, user_id: i64, txid: &str) {
        self.with(|waiting| waiting.remove(&(user_id, txid.to_string())));
    }
}

/// May the user give up its `unproven` transaction `txid`? Its word is
/// another user's post's, and its own wallet has not told of a post: that
/// wallet could not build one, and gives the action up. Not once the store
/// holds the transaction as mined.
pub(in crate::storage::sqlx) async fn is_not_yet_posted_on(
    storage: &StorageSqlx,
    conn: &mut SqliteConnection,
    user_id: i64,
    (txid, word): (Option<&str>, &str),
) -> Result<bool> {
    let Some(txid) = txid.filter(|_| word == "unproven") else {
        return Ok(false);
    };
    let key = (user_id, txid.to_string());
    if !storage.own_posts.with(|waiting| waiting.contains_key(&key)) {
        return Ok(false);
    }
    let completed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM proven_tx_reqs WHERE txid = ? AND status = 'completed')",
    )
    .bind(txid)
    .fetch_one(&mut *conn)
    .await?;
    Ok(!completed && !has_checked_proof_on(conn, txid).await?)
}
