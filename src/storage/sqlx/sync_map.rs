//! What a sync has mapped so far: each source row id beside the id of this
//! store's row of it, and how many rows of each entity have come. It is kept
//! in `sync_states.sync_map`, written with the chunk that moved it, so the
//! next chunk finds it whichever call or process brings it.
//!
//! The stored form is the reference's `SyncMap` (ts-stack `EntityBase.ts`):
//! one object per entity with its `entityName`, `idMap` and `count`. A peer
//! that drives the sync takes its next offsets from the counts.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};

use super::sync::entity_names as entity;
use super::sync_spends::{Closing, Waits};
use crate::error::{Error, Result};
use crate::storage::{RequestSyncChunkArgs, SyncChunk, SyncMap};

/// One entity of the stored map.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredEntity {
    entity_name: String,
    id_map: HashMap<i64, i64>,
    count: u64,
}

type Stored = BTreeMap<String, StoredEntity>;

/// The stored entry of the sender's user number. The reference keeps none
/// and passes over it.
const USER: &str = "user";
/// The stored entry of [`Waits::awaited`], which the reference passes over too.
pub(super) const AWAITED: &str = "awaitedSpender";
/// The stored entry of [`Ids::failed`], the same.
const FAILED: &str = "failedTransaction";

/// The two stored entries of [`Waits::closings`], the same: for an output, the
/// date of the row that closed it and the date of its own row, each in
/// microseconds.
const CLOSED_AT: &str = "closedAt";
const CLOSED_ROW: &str = "closedRow";

/// What a sync has mapped so far.
#[derive(Clone)]
pub(super) struct Ids {
    pub(super) rows: SyncMap,
    /// The sender's number for the synced user, from the user row a run
    /// starts with; a request that names it comes chunks later.
    pub(super) sender: Option<i64>,
    /// The coins that await their spender (`sync_spends`).
    pub(super) waits: Waits,
    /// The sender's transactions whose own rows read `failed`, each with
    /// this store's row.
    pub(super) failed: HashMap<i64, i64>,
}

/// The ids a chunk starts with. A run that starts over, no `since` and every
/// offset 0, starts with none of the stored ones: they are an earlier run's,
/// and its source may have been rebuilt since. The coins that await their
/// spender still do, its id forgotten: the run sends their rows again. What
/// an older row closed is kept too.
/// `held` is what the caller carried from its own earlier chunks.
pub(super) fn ids_before(stored: &str, args: &RequestSyncChunkArgs, held: &SyncMap) -> Result<Ids> {
    let starts_over = args.since.is_none() && args.offsets.iter().all(|o| o.offset == 0);
    let mut stored: Stored = match serde_json::from_str(stored) {
        Ok(stored) => stored,
        Err(_) if starts_over => Stored::new(),
        Err(e) => {
            let text = format!("the stored sync map does not read: {e}");
            return Err(Error::SyncError(text));
        }
    };
    let mut entry = |name: &str| stored.remove(name).map(|entity| entity.id_map);
    let mut ids = SyncMap::default();
    let mut awaited = entry(AWAITED).unwrap_or_default();
    let closings = closings_of(
        entry(CLOSED_AT).unwrap_or_default(),
        &entry(CLOSED_ROW).unwrap_or_default(),
    );
    let mut failed = HashMap::new();
    let mut sender = None;
    if starts_over {
        awaited.values_mut().for_each(|spender| *spender = 0);
    } else {
        for (name, map) in mapped(&mut ids) {
            *map = entry(name).unwrap_or_default();
        }
        failed = entry(FAILED).unwrap_or_default();
        sender = entry(USER).and_then(|user| user.into_keys().next());
    }
    let mut held = held.clone();
    for ((_, map), (_, held)) in mapped(&mut ids).into_iter().zip(mapped(&mut held)) {
        map.extend(held.drain());
    }
    Ok(Ids {
        rows: ids,
        sender,
        waits: Waits {
            awaited,
            closings,
            ..Waits::default()
        },
        failed,
    })
}

/// The map to store with `chunk`. A chunk that ends the run leaves the counts
/// at 0, where the next one starts.
pub(super) fn stored_after(
    mut ids: Ids,
    user_id: i64,
    args: &RequestSyncChunkArgs,
    chunk: &SyncChunk,
    done: bool,
) -> Result<String> {
    let mut maps: HashMap<&str, HashMap<i64, i64>> = mapped(&mut ids.rows)
        .into_iter()
        .map(|(name, map)| (name, std::mem::take(map)))
        .collect();
    let mut stored: Stored = row_counts(chunk)
        .into_iter()
        .map(|(name, rows)| {
            let offset = args.offsets.iter().find(|o| o.name == name);
            let before = offset.map_or(0, |o| u64::from(o.offset));
            let entity = StoredEntity {
                entity_name: name.to_string(),
                id_map: maps.remove(name).unwrap_or_default(),
                count: if done { 0 } else { before + rows as u64 },
            };
            (name.to_string(), entity)
        })
        .collect();
    let sender = ids.sender.map(|sender| (sender, user_id));
    let (mut closed_at, mut closed_row) = (HashMap::new(), HashMap::new());
    for (output, closing) in ids.waits.closings {
        closed_at.insert(output, closing.at);
        closed_row.insert(output, closing.row);
    }
    for (name, id_map) in [
        (USER, sender.into_iter().collect()),
        (AWAITED, ids.waits.awaited),
        (FAILED, ids.failed),
        (CLOSED_AT, closed_at),
        (CLOSED_ROW, closed_row),
    ] {
        if !id_map.is_empty() {
            let entity = StoredEntity {
                entity_name: name.to_string(),
                id_map,
                count: 0,
            };
            stored.insert(name.to_string(), entity);
        }
    }
    Ok(serde_json::to_string(&stored)?)
}

/// The closings the two stored entries hold.
fn closings_of(at: HashMap<i64, i64>, row: &HashMap<i64, i64>) -> HashMap<i64, Closing> {
    at.into_iter()
        .filter_map(|(output, at)| {
            Some((
                output,
                Closing {
                    at,
                    row: *row.get(&output)?,
                },
            ))
        })
        .collect()
}

/// The maps of the user's other senders that say something of a coin: the
/// coins are this store's, whichever sender's sync closed or opens them.
pub(super) struct Elsewhere(Vec<(i64, Stored)>);

/// The other senders' maps, beside the sync state `state`. One that does
/// not read says nothing (`sync_spends::awaited_outputs`).
pub(super) async fn elsewhere(
    conn: &mut sqlx::SqliteConnection,
    user_id: i64,
    state: i64,
) -> Result<Elsewhere> {
    let maps: Vec<(i64, String)> = sqlx::query_as(
        "SELECT sync_state_id, sync_map FROM sync_states \
         WHERE user_id = ? AND sync_state_id <> ? \
           AND (instr(sync_map, ?) > 0 OR instr(sync_map, ?) > 0)",
    )
    .bind(user_id)
    .bind(state)
    .bind(format!("\"{AWAITED}\""))
    .bind(format!("\"{CLOSED_AT}\""))
    .fetch_all(&mut *conn)
    .await?;
    let read = |(id, map): (i64, String)| Some((id, serde_json::from_str(&map).ok()?));
    Ok(Elsewhere(maps.into_iter().filter_map(read).collect()))
}

impl Elsewhere {
    /// Adds what the other senders' older rows closed to `waits`; of two
    /// closings of one coin the later stands.
    pub(super) fn add_closings(&self, waits: &mut Waits) {
        for (_, map) in &self.0 {
            let entry = |name| map.get(name).map(|entity| entity.id_map.clone());
            let (at, row) = (entry(CLOSED_AT), entry(CLOSED_ROW));
            for (output, closing) in closings_of(at.unwrap_or_default(), &row.unwrap_or_default()) {
                let held = waits.closings.entry(output).or_insert(closing);
                if (closing.row, closing.at) > (held.row, held.at) {
                    *held = closing;
                }
            }
        }
    }

    /// Takes the coins this chunk resolved and those it opened off the maps.
    pub(super) async fn settle(
        self,
        conn: &mut sqlx::SqliteConnection,
        waits: &Waits,
    ) -> Result<()> {
        for (id, mut map) in self.0 {
            let mut moved = false;
            for (name, over) in [
                (AWAITED, &waits.resolved),
                (CLOSED_AT, &waits.reopened),
                (CLOSED_ROW, &waits.reopened),
            ] {
                if let Some(entity) = map.get_mut(name) {
                    let before = entity.id_map.len();
                    entity.id_map.retain(|output, _| !over.contains(output));
                    moved |= entity.id_map.len() != before;
                }
            }
            if moved {
                sqlx::query("UPDATE sync_states SET sync_map = ? WHERE sync_state_id = ?")
                    .bind(serde_json::to_string(&map)?)
                    .bind(id)
                    .execute(&mut *conn)
                    .await?;
            }
        }
        Ok(())
    }
}

/// The entities whose ids other rows name, each with its map.
fn mapped(ids: &mut SyncMap) -> [(&'static str, &mut HashMap<i64, i64>); 6] {
    [
        (entity::OUTPUT_BASKET, &mut ids.basket),
        (entity::TX_LABEL, &mut ids.label),
        (entity::OUTPUT_TAG, &mut ids.tag),
        (entity::TRANSACTION, &mut ids.transaction),
        (entity::OUTPUT, &mut ids.output),
        (entity::CERTIFICATE, &mut ids.certificate),
    ]
}

/// How many rows of each entity `chunk` carries.
pub(super) fn row_counts(chunk: &SyncChunk) -> [(&'static str, usize); 12] {
    fn n<T>(rows: &Option<Vec<T>>) -> usize {
        rows.as_ref().map_or(0, Vec::len)
    }
    [
        (entity::PROVEN_TX, n(&chunk.proven_txs)),
        (entity::OUTPUT_BASKET, n(&chunk.output_baskets)),
        (entity::OUTPUT_TAG, n(&chunk.output_tags)),
        (entity::TX_LABEL, n(&chunk.tx_labels)),
        (entity::TRANSACTION, n(&chunk.transactions)),
        (entity::OUTPUT, n(&chunk.outputs)),
        (entity::TX_LABEL_MAP, n(&chunk.tx_label_maps)),
        (entity::OUTPUT_TAG_MAP, n(&chunk.output_tag_maps)),
        (entity::CERTIFICATE, n(&chunk.certificates)),
        (entity::CERTIFICATE_FIELD, n(&chunk.certificate_fields)),
        (entity::COMMISSION, n(&chunk.commissions)),
        (entity::PROVEN_TX_REQ, n(&chunk.proven_tx_reqs)),
    ]
}
