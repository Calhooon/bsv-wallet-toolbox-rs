//! A STORE HOLDS ONE WALLET (#981).
//!
//! A SECOND ONE IS REFUSED ([`refuse_another_on`]) in the write that would
//! add its `users` row: `find_or_insert_user` and `insert_user`, the two that
//! add one, and a sync chunk of a user the store does not hold.
//!
//! A STORE THAT ALREADY HOLDS SEVERAL, as an earlier version made it, is
//! opened for the way out: its settings, `find_user` and
//! `find_or_insert_user` of a user it holds, and `get_sync_chunk`, which reads
//! that user's rows alone. Every other call that reaches the store answers
//! `Error::SharedStore`, and no row of it changes. Decided where it is opened,
//! at two places that every call passes:
//! - the writer connection is `query_only` ([`writer_floor::heed_on`]), and
//!   `begin_immediate` and `acquire_writer` answer the refusal;
//! - the reader pool is one that opens no connection ([`refused_reader`]), so
//!   every read, a pass of the monitor's first one too, is the refusal. A
//!   read of the way out names `way_out()`, and a call that would answer
//!   from memory asks `refuse_shared()` first.
//!
//! A request several users share is one user's own in that user's chunk
//! ([`own_part`]).
//!
//! [`writer_floor::heed_on`]: super::writer_floor::heed_on

use std::sync::OnceLock;

use bsv_rs::transaction::Beef;
use serde_json::{Map, Value};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Pool, Sqlite, SqliteConnection};

use super::abort_recovery::ABORT_KEY;
use super::create_action::{parse_input_txids, prune_beef_to_roots};
use super::storage_sqlx::history_object;
use crate::error::{Error, Result};
use crate::storage::entities::TableProvenTxReq;

/// Whether there is a second user.
const SEVERAL: &str = "SELECT EXISTS (SELECT 1 FROM users LIMIT 1 OFFSET 1)";

/// What a store seen to hold several users answers its reads with: shared by
/// every handle of it, set once, by its writer as it connects
/// (`writer_floor::connected_on`).
pub(super) struct Several {
    options: SqliteConnectOptions,
    /// The store as the refusal names it, and the reader that answers it.
    refused: OnceLock<(String, Pool<Sqlite>)>,
}

impl Several {
    pub(super) fn new(options: SqliteConnectOptions) -> Self {
        Self {
            options,
            refused: OnceLock::new(),
        }
    }

    /// The store holds several: from now every read but the way out's is
    /// the refusal of `store`.
    pub(super) fn seen(&self, store: String) {
        self.refused.get_or_init(|| {
            let refusal = Error::SharedStore {
                store: store.clone(),
            };
            let reader = refused_reader(self.options.clone(), &refusal);
            (store, reader)
        });
    }

    /// The refusal, for a call that asks the store nothing.
    pub(super) fn refusal(&self) -> Option<Error> {
        let store = self.refused.get()?.0.clone();
        Some(Error::SharedStore { store })
    }

    /// The reader whose every use is the refusal, once the store is seen to
    /// hold several.
    pub(super) fn refused(&self) -> Option<&Pool<Sqlite>> {
        self.refused.get().map(|(_, reader)| reader)
    }
}

/// The refusal of the store of `conn` where it holds several users.
pub(super) async fn shared_on(
    conn: &mut SqliteConnection,
) -> std::result::Result<Option<Error>, sqlx::Error> {
    let made: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'users')",
    )
    .fetch_one(&mut *conn)
    .await?;
    if !made {
        return Ok(None);
    }
    let several: bool = sqlx::query_scalar(SEVERAL).fetch_one(&mut *conn).await?;
    match several {
        true => refusal_on(conn).await.map(Some),
        false => Ok(None),
    }
}

/// Whether the store of `conn` holds a second user, asked by every write as it
/// begins (`begin_immediate`): one step of the table. A store with no such
/// table yet, or none any more, holds none.
pub(super) async fn several_on(
    conn: &mut SqliteConnection,
) -> std::result::Result<bool, sqlx::Error> {
    let several = sqlx::query_scalar(SEVERAL).fetch_one(&mut *conn).await;
    match several {
        Ok(several) => Ok(several),
        Err(_) => Ok(shared_on(conn).await?.is_some()),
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

/// A reader pool whose every use is `refusal`. SQLite is asked for a file
/// system named by the refusal's text; there is none, so no connection opens
/// and its error, `no such vfs: <the text>`, is read back as the refusal
/// where any sqlx error is converted. The name travels in the file's URI,
/// where a space would be read back as a plus: a no-break one goes instead.
fn refused_reader(options: SqliteConnectOptions, refusal: &Error) -> Pool<Sqlite> {
    let name = refusal.to_string().replace(' ', "\u{a0}");
    SqlitePoolOptions::new().connect_lazy_with(options.vfs(name))
}

/// What a note tells of the store's own rows and actions, whoever's they are.
const OF_THE_STORE: [&str; 5] = [
    "outputs",
    "givenUpSpends",
    "competitorOf",
    "losers",
    "unreadable",
];

/// `req` as its user takes it out of a store of several: whose rows it names
/// are that user's alone, in what it notifies, in its history's notes and in
/// the abort's mark. What the notes say of the transaction itself stays: a
/// copy that no longer read of a post could take the transaction for one that
/// was never sent. Where another user holds the txid too, no note names an
/// output or another action, and the input BEEF carries what the transaction
/// is built on and no more.
pub(super) async fn own_part(
    conn: &mut SqliteConnection,
    user_id: i64,
    req: &mut TableProvenTxReq,
) -> Result<()> {
    let holders: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT user_id, transaction_id FROM transactions WHERE txid IN (?1, upper(?1))",
    )
    .bind(&req.txid)
    .fetch_all(conn)
    .await?;
    let shared = holders.iter().any(|(user, _)| *user != user_id);
    let is_own = |id: &Value| {
        id.as_i64()
            .is_some_and(|id| holders.contains(&(user_id, id)))
    };
    let own_ids = |of: &mut Map<String, Value>| {
        if let Some(Value::Array(ids)) = of.get_mut("transactionIds") {
            ids.retain(is_own);
        }
    };

    let mut notify = serde_json::from_str(&req.notify).unwrap_or_default();
    own_ids(&mut notify);
    req.notify = Value::Object(notify).to_string();

    let mut history = history_object(&req.history);
    let notes = history.get_mut("notes").and_then(Value::as_array_mut);
    for note in notes.into_iter().flatten().filter_map(Value::as_object_mut) {
        own_ids(note);
        note.retain(|key, value| match key.as_str() {
            "user" => *value == user_id,
            "transactionId" => is_own(value),
            key => !(shared && OF_THE_STORE.contains(&key)),
        });
    }
    history.retain(|key, value| key != ABORT_KEY || is_own(&value["transactionId"]));
    req.history = Value::Object(history).to_string();

    if let (true, Some(raw_tx), Some(beef)) = (shared, &req.raw_tx, &req.input_beef) {
        let sources = parse_input_txids(raw_tx)?;
        let mut beef = Beef::from_binary(beef)?;
        prune_beef_to_roots(&mut beef, &sources)?;
        let carries = beef.txs().iter().any(|tx| sources.contains(&tx.id()));
        req.input_beef = carries.then(|| beef.to_binary()).transpose()?;
    }
    Ok(())
}
