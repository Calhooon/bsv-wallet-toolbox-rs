//! The roots the header service confirmed during ONE call of the proof pass.
//!
//! The pass makes a [`PassRoots`], hands it down to its proof doors and to
//! the services it fetches paths from, and drops it when it returns: within
//! the call a confirmed root is not asked again, and nothing is remembered
//! after it. A root not held is always asked, another root at a held height
//! too; a "no" and an error are never held.
//!
//! So a proof can be written on a root the header service has since dropped,
//! after the reorganisation's task looked at the store. A proof written on a
//! root asked for more than one is therefore owed one more question, noted
//! in the write that stores it (`monitor_state::owe_proof_check_on`), and
//! the pass ends by putting it, once a root: confirmed, the note goes;
//! refuted, the proof is demoted (`demote_stale_proof_on`), its transaction
//! asked after again. With no answer, or a pass cut short, the note stays
//! and the next pass starts with it.
//!
//! `create_action`'s `RecordingTracker` is not this: it keeps every answer,
//! a "no" and a fault too, for the step that runs under the write lock, and
//! does not say which root it answered twice.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};

use bsv_rs::transaction::{ChainTracker, ChainTrackerError, MerklePath};

use super::{commit, monitor_state, Result, StorageSqlx};

/// A root at a height, in lower case.
type Pair = (u32, String);

fn pair(root: &str, height: u32) -> Pair {
    (height, root.to_ascii_lowercase())
}

/// What the pass knows of a root the header service confirmed.
#[derive(Default)]
struct Confirmed {
    /// Answered from here, not by the header service, at least once.
    reused: bool,
    /// The transactions proven on it before it was reused: owed nothing yet.
    written: Vec<String>,
}

pub(super) struct PassRoots {
    tracker: Arc<dyn ChainTracker>,
    confirmed: Mutex<HashMap<Pair, Confirmed>>,
}

impl PassRoots {
    pub(super) fn new(tracker: Arc<dyn ChainTracker>) -> Self {
        Self {
            tracker,
            confirmed: Mutex::default(),
        }
    }

    /// The header service itself, past what is held.
    pub(super) fn header_service(&self) -> &dyn ChainTracker {
        self.tracker.as_ref()
    }

    /// The transactions owed one more question once `txid` is proven on
    /// this root too: none while the root answered for it alone.
    pub(super) fn owed_with(&self, txid: &str, root: &str, height: u32) -> Vec<String> {
        match self.lock().get(&pair(root, height)) {
            Some(held) if held.reused => {
                let mut owed = held.written.clone();
                owed.push(txid.to_string());
                owed
            }
            _ => Vec::new(),
        }
    }

    /// The proof of `txid` on this root is stored, with what it owes.
    pub(super) fn wrote(&self, txid: &str, root: &str, height: u32) {
        if let Some(held) = self.lock().get_mut(&pair(root, height)) {
            if held.reused {
                held.written.clear();
            } else {
                held.written.push(txid.to_string());
            }
        }
    }

    /// A holder that panicked leaves whole answers behind: they are taken.
    fn lock(&self) -> MutexGuard<'_, HashMap<Pair, Confirmed>> {
        self.confirmed.lock().unwrap_or_else(|p| p.into_inner())
    }
}

#[async_trait::async_trait]
impl ChainTracker for PassRoots {
    async fn is_valid_root_for_height(
        &self,
        root: &str,
        height: u32,
    ) -> std::result::Result<bool, ChainTrackerError> {
        let asked = pair(root, height);
        if let Some(held) = self.lock().get_mut(&asked) {
            held.reused = true;
            return Ok(true);
        }
        let answer = self.tracker.is_valid_root_for_height(root, height).await?;
        if answer {
            self.lock().entry(asked).or_default();
        }
        Ok(answer)
    }

    async fn current_height(&self) -> std::result::Result<u32, ChainTrackerError> {
        self.tracker.current_height().await
    }
}

impl StorageSqlx {
    /// Put the questions owed, one a root and height, to `tracker`, with no
    /// lock held. Answers the transactions whose proof was demoted.
    pub(super) async fn put_owed_proof_checks(
        &self,
        tracker: &dyn ChainTracker,
    ) -> Result<HashSet<String>> {
        let mut by_root: BTreeMap<Pair, Vec<(String, i64)>> = BTreeMap::new();
        let mut gone = Vec::new();
        {
            let mut conn = self.pool().acquire().await?;
            for (txid, proven_tx_id) in monitor_state::owed_proof_checks_on(&mut conn).await? {
                match stored_root_on(&mut conn, &txid, proven_tx_id).await? {
                    Some(root) => by_root.entry(root).or_default().push((txid, proven_tx_id)),
                    None => gone.push((txid, proven_tx_id)),
                }
            }
        }
        let mut demoted = HashSet::new();
        for (asked, proofs) in by_root {
            match tracker.is_valid_root_for_height(&asked.1, asked.0).await {
                Ok(true) => gone.extend(proofs),
                Ok(false) => {
                    let mut tx = self.write_tx().await?;
                    for (txid, proven_tx_id) in proofs {
                        // Replaced since: another door's proof, and its answer.
                        if stored_root_on(&mut tx, &txid, proven_tx_id).await?
                            != Some(asked.clone())
                        {
                            continue;
                        }
                        super::demote_stale_proof_on(&mut tx, &txid).await?;
                        monitor_state::settle_proof_check_on(&mut tx, &txid, proven_tx_id).await?;
                        demoted.insert(txid);
                    }
                    commit(tx).await?;
                }
                Err(e) => tracing::warn!(
                    height = asked.0,
                    proofs = proofs.len(),
                    error = %e,
                    marker = "proof_check_owed",
                    "proof pass: the header service did not confirm a root a second time; the next pass asks before anything else"
                ),
            }
        }
        if !gone.is_empty() {
            let mut tx = self.write_tx().await?;
            for (txid, proven_tx_id) in gone {
                monitor_state::settle_proof_check_on(&mut tx, &txid, proven_tx_id).await?;
            }
            commit(tx).await?;
        }
        Ok(demoted)
    }
}

/// The root the proof row `proven_tx_id` of `txid` computes, at its height.
/// `None`: no such row.
async fn stored_root_on(
    conn: &mut sqlx::SqliteConnection,
    txid: &str,
    proven_tx_id: i64,
) -> Result<Option<Pair>> {
    let path: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT merkle_path FROM proven_txs WHERE proven_tx_id = ? AND lower(txid) = lower(?)",
    )
    .bind(proven_tx_id)
    .bind(txid)
    .fetch_optional(&mut *conn)
    .await?;
    // A path the funnel stored computes a root: it was asked about.
    Ok(path
        .and_then(|path| MerklePath::from_binary(&path).ok())
        .and_then(|path| {
            Some(pair(
                &crate::txid_text::root_text(&path, txid)?,
                path.block_height,
            ))
        }))
}
