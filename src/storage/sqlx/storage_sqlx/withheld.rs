//! The change withheld from a user's picks and listings (`contested_change`),
//! kept between two reads. To read it costs time with the records and with
//! what is built on the transactions they name, and it changes only when the
//! store does. One connection of its own tells when: SQLite's `data_version`
//! moves on it at every commit of any other connection, of this process or
//! another. A write reads the withheld change on its own connection and not
//! here.

use std::collections::HashMap;
use std::sync::Arc;

use sqlx::{Connection, SqliteConnection};

use super::list_outputs::COUNTED;
use super::StorageSqlx;
use crate::error::Result;
use crate::storage::sqlx::contested_change::{withheld_change_on, ANY_RECORD};

/// The change of one user withheld at one moment of the store.
#[derive(Default)]
pub(super) struct Withheld {
    /// Its outputs.
    pub ids: Vec<i64>,
    /// How many of them a listing would count, by basket.
    counted: HashMap<Option<i64>, u32>,
}

impl Withheld {
    async fn read_on(conn: &mut SqliteConnection, user_id: i64) -> Result<Self> {
        let ids = withheld_change_on(conn, user_id).await?;
        if ids.is_empty() {
            return Ok(Self::default());
        }
        let counted: Vec<(Option<i64>, u32)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT o.basket_id, COUNT(*) FROM json_each(?1) w \
             CROSS JOIN outputs o ON o.output_id = w.value \
             CROSS JOIN transactions t ON t.transaction_id = o.transaction_id \
             WHERE {COUNTED} GROUP BY o.basket_id"
        )))
        .bind(serde_json::to_string(&ids)?)
        .fetch_all(&mut *conn)
        .await?;
        Ok(Self {
            ids,
            counted: counted.into_iter().collect(),
        })
    }

    /// How many a listing of `basket_id`, or of every basket, would count.
    pub fn counted(&self, basket_id: Option<i64>) -> u32 {
        match basket_id {
            Some(_) => self.counted.get(&basket_id).copied().unwrap_or_default(),
            None => self.counted.values().sum(),
        }
    }
}

/// What was read, and the connection that tells whether it still holds.
pub(super) struct Kept {
    conn: SqliteConnection,
    version: i64,
    users: HashMap<i64, Arc<Withheld>>,
}

impl Kept {
    async fn of(&mut self, user_id: i64) -> Result<Arc<Withheld>> {
        // Before the read: a commit between the two is seen the next time.
        let version = sqlx::query_scalar("PRAGMA data_version")
            .fetch_one(&mut self.conn)
            .await?;
        if version != self.version {
            self.users.clear();
            self.version = version;
        }
        if let Some(known) = self.users.get(&user_id) {
            return Ok(Arc::clone(known));
        }
        let read = Arc::new(Withheld::read_on(&mut self.conn, user_id).await?);
        self.users.insert(user_id, Arc::clone(&read));
        Ok(read)
    }
}

impl StorageSqlx {
    /// The change of `user_id` withheld now.
    pub(super) async fn withheld_change_of(&self, user_id: i64) -> Result<Arc<Withheld>> {
        let mut slot = self.withheld.lock().await;
        // Taken out while it is used: an error, or a call given up half way,
        // drops the connection with all that was kept on its word.
        let mut kept = match slot.take() {
            Some(kept) => kept,
            None => {
                let any: bool =
                    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {ANY_RECORD}")))
                        .fetch_one(self.pool())
                        .await?;
                if !any {
                    return Ok(Arc::default());
                }
                Kept {
                    conn: SqliteConnection::connect_with(&self.pool().connect_options()).await?,
                    version: 0,
                    users: HashMap::new(),
                }
            }
        };
        let read = kept.of(user_id).await?;
        *slot = Some(kept);
        Ok(read)
    }
}

#[cfg(test)]
#[path = "withheld_tests.rs"]
mod tests;
