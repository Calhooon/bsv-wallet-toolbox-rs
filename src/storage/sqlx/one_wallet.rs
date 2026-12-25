//! A STORE HOLDS ONE WALLET (#981).
//!
//! A SECOND ONE IS REFUSED ([`refuse_another_on`]) in the write that would
//! add its `users` row: `find_or_insert_user` and `insert_user`, the two that
//! add one, and a sync chunk of a user the store does not hold.
//!
//! ITS ONE IDENTITY is the one it held when it was opened, or the first it
//! took since (`storage_sqlx/users.rs`, the one place a caller is resolved):
//! another is refused at every door.
//!
//! A STORE THAT HOLDS SEVERAL, as an earlier version made it or came to make
//! it while it was open, answers the way out: its settings, `find_user` and
//! `find_or_insert_user` of a user it holds, and `get_sync_chunk`, which reads
//! that user's rows alone. Every other call that reaches the store answers
//! `Error::SharedStore`, and no row of it changes:
//! - every write asks for a second user as it begins, inside its transaction
//!   (`begin_immediate`, [`several_on`]). Where there is one the writer is
//!   opened again (`writer_floor::heed`), which is how a store already shared
//!   is opened too: `query_only`, every handle of the store told ([`Several`]);
//! - from then `pool()` is a reader that opens no connection
//!   ([`refused_reader`]), so every read, a pass of the monitor's first one
//!   too, is the refusal. A read of the way out names `way_out()`, and a call
//!   that would answer from memory asks `refuse_shared()` first.
//!
//! A request several users share is not copied but built for the one who takes
//! it out ([`taken_out`]).

use std::sync::OnceLock;

use bsv_rs::transaction::{Beef, MerklePath, MerklePathLeaf, Txid};
use serde_json::json;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Pool, Sqlite, SqliteConnection};

use super::create_action::{needed_by_roots, parse_input_txids};
use super::storage_sqlx::answered_a_post;
use crate::error::{Error, Result};
use crate::proof_leaf::hashes_to;
use crate::storage::entities::{ProvenTxReqStatus as Status, TableProvenTxReq};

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

/// The one note a request carries out of a store of several, and all its
/// history says: what the store's notes held is not said. THE RULES THAT READ
/// A NOTE take it for "this store cannot tell", never for "it did not happen":
/// - the abort and the retire refuse while the request waits to be sent and
///   this store has had no answer to a post of its own ([`post_not_known`]);
/// - a coin a `failed` transaction spent is not given back as never posted
///   (`abort_recovery`, `POST_NOTES`), nor opened at another's abort
///   (`stored_spenders`, `ENDED_BY_A_WORD_SQL`): it is asked of first;
/// - change that a recovery may have left closed is asked of
///   (`return_change_left_closed`).
///
/// It stays however many notes come after it (`keep_newest_notes`).
///
/// The others start as for a new payment: the schedule of offers and re-asks
/// counts from nothing, so a hold ends later and never sooner; a competitor
/// is queued again when a broadcaster names it; a take reads the coins an
/// abort closed from the rows, as where an earlier version wrote no mark.
pub(super) const COPIED_OUT_NOTE: &str = "copiedOutOfSeveral";

/// Whether `txid`'s request came out of a store of several, waits to be sent,
/// and no broadcaster has answered a post of this store's: whether one took
/// it before is not known here.
pub(super) async fn post_not_known(conn: &mut SqliteConnection, txid: &str) -> Result<bool> {
    let history: Option<String> = sqlx::query_scalar(
        "SELECT history FROM proven_tx_reqs WHERE txid = ? \
         AND status IN ('unsent', 'sending') AND instr(history, ?) > 0",
    )
    .bind(txid)
    .bind(COPIED_OUT_NOTE)
    .fetch_optional(conn)
    .await?;
    Ok(history.is_some_and(|history| !answered_a_post(&history)))
}

/// `held`, a request of a store of several, as `user_id` takes it out: BUILT
/// from what is the chain's (the txid, the bytes that hash to it, what those
/// are built on, how far the network took it) and what is the caller's (its
/// own rows of it), and from nothing else the store holds.
pub(super) async fn taken_out(
    conn: &mut SqliteConnection,
    user_id: i64,
    held: TableProvenTxReq,
) -> Result<TableProvenTxReq> {
    let own: Vec<(i64, String)> = sqlx::query_as(
        "SELECT transaction_id, status FROM transactions \
         WHERE user_id = ?1 AND txid IN (?2, upper(?2)) ORDER BY transaction_id",
    )
    .bind(user_id)
    .bind(&held.txid)
    .fetch_all(conn)
    .await?;
    // A payment its user gave up waits here for another's row of it alone.
    let given_up = own.iter().all(|(_, status)| status == "failed");
    let status = match held.status {
        Status::Unsent | Status::Sending | Status::NoSend | Status::Unprocessed if given_up => {
            Status::Invalid
        }
        status => status,
    };
    let ids: Vec<i64> = own.into_iter().map(|(id, _)| id).collect();
    let raw_tx = held.raw_tx.filter(|raw| hashes_to(raw, &held.txid));
    let input_beef = match (&raw_tx, &held.input_beef) {
        (Some(raw), Some(beef)) => ancestry_of(raw, beef),
        _ => None,
    };
    Ok(TableProvenTxReq {
        proven_tx_req_id: held.proven_tx_req_id,
        proven_tx_id: held.proven_tx_id,
        txid: held.txid,
        status,
        attempts: held.attempts,
        notified: held.notified,
        created_at: held.created_at,
        updated_at: held.updated_at,
        notify: json!({ "transactionIds": ids }).to_string(),
        history: json!({ "notes": [{ "what": COPIED_OUT_NOTE }] }).to_string(),
        raw_tx,
        input_beef,
        batch: None,
    })
}

/// Of `held`, a stored BEEF, what the inputs of `raw_tx` are built on; none
/// where either does not read or it holds none of them.
fn ancestry_of(raw_tx: &[u8], held: &[u8]) -> Option<Vec<u8>> {
    let sources = parse_input_txids(raw_tx).ok()?;
    let held = Beef::from_binary(held).ok()?;
    let txids: Vec<String> = held.txs().iter().map(|tx| tx.id()).collect();
    let mut needed = Vec::from_iter(needed_by_roots(&held, &txids, &sources));
    needed.sort_unstable();
    if needed.is_empty() {
        return None;
    }
    let mut own = Beef::with_version(held.version);
    let entries = || needed.iter().filter_map(|&at| held.txs().get(at));
    for tx in entries() {
        let path = tx.bump_index().and_then(|at| held.bumps().get(at));
        if let Some(path) = path.and_then(|path| path_of(path, tx.txid())) {
            own.merge_bump(path);
        }
    }
    for tx in entries() {
        match tx.raw_tx() {
            Some(raw) => own.merge_raw_tx(raw.to_vec(), None).map(drop).ok()?,
            None => drop(own.merge_txid_only(tx.txid())),
        }
    }
    own.to_binary().ok()
}

/// Of `path`, which may prove other transactions of the block too, the hashes
/// that prove `txid` and no more.
fn path_of(path: &MerklePath, txid: Txid) -> Option<MerklePath> {
    let leaves = path.path.first()?;
    if leaves.iter().filter(|leaf| leaf.is_txid()).count() < 2 {
        return Some(path.clone());
    }
    let at = leaves.iter().find(|leaf| leaf.txid() == Some(txid))?.offset;
    let mut own = vec![vec![MerklePathLeaf::new_txid(at, txid)]];
    for (height, level) in path.path.iter().enumerate() {
        let beside = (at >> height) ^ 1;
        let leaf = match level.iter().find(|leaf| leaf.offset == beside) {
            Some(leaf) => match leaf.hash() {
                Some(hash) => MerklePathLeaf::new(beside, hash),
                None => leaf.clone(),
            },
            // Not written where the leaves below it are: their root.
            None => {
                let under = leaves
                    .iter()
                    .find(|leaf| leaf.is_txid() && leaf.offset >> height == beside)?;
                let below = MerklePath {
                    block_height: path.block_height,
                    path: path.path.get(..height)?.to_vec(),
                };
                MerklePathLeaf::new(beside, below.compute_root(under.txid()).ok()?)
            }
        };
        match own.get_mut(height) {
            Some(level) => level.push(leaf),
            None => own.push(vec![leaf]),
        }
    }
    own[0].sort_by_key(|leaf| leaf.offset);
    MerklePath::new(path.block_height, own).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bsv_rs::transaction::MerkleHash;

    fn txid(byte: u8) -> Txid {
        Txid::from_wire_bytes([byte; 32])
    }

    /// A history's bound takes the oldest notes, and never the one that says
    /// where the request came from.
    #[test]
    fn the_note_of_a_request_taken_out_is_not_aged_out() {
        use crate::storage::sqlx::storage_sqlx::keep_newest_notes;
        let numbers = |notes: &[serde_json::Value]| -> Vec<i64> {
            notes.iter().filter_map(|note| note["n"].as_i64()).collect()
        };
        let others = (0..40).map(|n| json!({ "what": "sendWaitingHint", "n": n }));
        let mut notes = Vec::from_iter(others);
        let mut copied = vec![json!({ "what": COPIED_OUT_NOTE })];
        copied.extend(notes.clone());
        keep_newest_notes(&mut notes);
        assert_eq!(numbers(&notes), Vec::from_iter(8..40));
        keep_newest_notes(&mut copied);
        assert_eq!(copied.len(), 32);
        assert_eq!(copied[0]["what"], COPIED_OUT_NOTE);
        assert_eq!(numbers(&copied), Vec::from_iter(9..40));
    }

    /// Of a path that proves three transactions of a block of eight, one's own
    /// proof: the same root, and of the others only the hashes beside its way
    /// up.
    #[test]
    fn a_path_of_several_is_cut_to_the_one_asked_for() {
        let hash = |byte: u8| MerkleHash::from_wire_bytes([byte; 32]);
        let whole = MerklePath::new(
            900,
            vec![
                vec![
                    MerklePathLeaf::new_txid(0, txid(10)),
                    MerklePathLeaf::new(1, hash(11)),
                    MerklePathLeaf::new_txid(2, txid(12)),
                    MerklePathLeaf::new(3, hash(13)),
                    MerklePathLeaf::new_txid(6, txid(16)),
                    MerklePathLeaf::new(7, hash(17)),
                ],
                vec![MerklePathLeaf::new(2, hash(24))],
                vec![],
            ],
        )
        .unwrap();
        for (own, others) in [(10, [12, 16]), (12, [10, 16]), (16, [10, 12])] {
            let cut = path_of(&whole, txid(own)).unwrap();
            assert_eq!(cut.block_height, 900);
            assert_eq!(cut.txids(), [txid(own)]);
            for other in others {
                assert!(!cut.contains(txid(other)), "{own} names {other}");
            }
            assert_eq!(
                cut.compute_root(Some(txid(own))).unwrap(),
                whole.compute_root(Some(txid(own))).unwrap()
            );
        }
        assert!(path_of(&whole, txid(99)).is_none());
    }
}
