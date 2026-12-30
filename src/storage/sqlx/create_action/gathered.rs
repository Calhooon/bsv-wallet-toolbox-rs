//! A bundle (BEEF) gathered first and merged once.
//!
//! The key library merges one path or one transaction at a time into a bundle
//! that stands: each path is looked for among those held, folded into its
//! block's compound path and trimmed again, and each transaction is looked for
//! in every path. [`Gathered`] keeps the paths by block and the entries in
//! order, with one map from a txid to the path that carries it, and builds
//! the bundle once, at the end: work that grows with what is gathered.
//!
//! THE ANSWER IS THAT OF THE MERGES ONE AT A TIME: the same bytes, the same
//! order, the same path for each entry, whatever is asked midway.
//!
//! - The paths of one block (one height and one computed root) are one path of
//!   the bundle, at the place of the block's first. A path whose root does not
//!   compute stands alone.
//! - An entry takes, when it is added, the last path that carries its txid;
//!   one that found none takes the first that comes to carry it. It keeps
//!   what it took.
//! - The leaf of an entry that has a path is flagged as a txid.
//!
//! - What is merged of another bundle is what the library's `merge_beef` takes
//!   of it, in its order ([`as_written`]).
//!
//! Where a block's paths do not fold in one pass to what they fold to one at a
//! time ([`Union::take`]), what is gathered is merged, and the rest is merged
//! into it one at a time by the library. So is a bundle of a few paths and
//! entries ([`FEW`]), from its first: keeping them apart costs more there.

use super::beef_graph::{link_txids_carried_by_bumps, merge_beef_linked};
use crate::error::Result;
use crate::proof_leaf::path_can_prove;
use bsv_rs::primitives::Writer;
use bsv_rs::transaction::{
    Beef, BeefTx, LastEntrySpend, LastEntryUndetermined, MerkleHash, MerkleNode, MerklePath,
    MerklePathLeaf, BEEF_V2,
};
use bsv_rs::Txid;
use std::collections::{HashMap, HashSet};

/// Notes that `paths` paths are looked at: what the work of an assembly is
/// counted in where the CPU's own count is not to be had
/// (`tests/bundle_work.rs`).
#[cfg(not(test))]
pub(super) fn look_at(_paths: usize) {}
#[cfg(test)]
pub(super) fn look_at(paths: usize) {
    one_at_a_time::LOOKED_AT.with(|sum| sum.set(sum.get() + paths as u64));
}

/// Notes a merge into a bundle that holds `held` paths and entries, or a link
/// of them: either may go over all of them, so one for each coin is work that
/// grows with the square of the coins, whatever the count of the paths.
#[cfg(not(test))]
pub(super) fn go_over(_held: usize) {}
#[cfg(test)]
pub(super) fn go_over(held: usize) {
    one_at_a_time::GONE_OVER.with(|sum| sum.set(sum.get() + held as u64));
}

/// Notes a merge into `beef`, which looks at each of its paths.
fn merge_into(beef: &Beef) {
    look_at(beef.bumps().len());
    go_over(size(beef));
}

/// The count of the paths and the entries `beef` holds.
pub(super) fn size(beef: &Beef) -> usize {
    beef.bumps().len().saturating_add(beef.txs().len())
}

/// The txid a leaf's hash is.
fn txid_in(leaf: &MerklePathLeaf) -> Option<Txid> {
    leaf.hash()
        .map(|hash| Txid::from_wire_bytes(*hash.as_wire_bytes()))
}

/// Every txid a path carries: the hashes of its lowest level, flagged or not.
pub(super) fn carried_by(path: &MerklePath) -> impl Iterator<Item = Txid> + '_ {
    path.path.iter().take(1).flatten().filter_map(txid_in)
}

/// Flag the first leaf of each of `txids` that `path` carries.
pub(super) fn flag_leaves(path: &mut MerklePath, mut txids: HashSet<Txid>) {
    for leaf in path.path.iter_mut().take(1).flatten() {
        if let Some(txid) = txid_in(leaf).filter(|txid| txids.remove(txid)) {
            leaf.node = MerkleNode::Txid(txid);
        }
    }
}

/// The paths of one block, and what they agree on.
struct Block {
    paths: Vec<MerklePath>,
    /// Kept from the second path on.
    union: Option<Union>,
    flagged: HashSet<Txid>,
}

/// What the paths of a block hold together.
#[derive(Default)]
struct Union {
    levels: usize,
    /// The hash at each level and offset, none for a copy of its neighbour.
    nodes: HashMap<(usize, u64), Option<MerkleHash>>,
    /// The one offset of each hash of the lowest level.
    offsets: HashMap<MerkleHash, u64>,
}

impl Union {
    /// Takes `path` in, where folding it with the others in one pass is
    /// folding them one at a time; false where that is not known. The path
    /// proves something, each of its transactions climbs to its root, it is
    /// held in order, a trim takes no transaction out of it, and it agrees
    /// with the others at every node, each transaction at one place.
    fn take(&mut self, path: &MerklePath) -> bool {
        let Some(lowest) = path.path.first() else {
            return false;
        };
        let in_order = |level: &Vec<MerklePathLeaf>| {
            let mut pairs = level.windows(2);
            pairs.all(|pair| pair[0].offset < pair[1].offset)
        };
        let whole = lowest.iter().any(MerklePathLeaf::is_txid)
            && path.path.iter().all(in_order)
            && MerklePath::combine_many(std::slice::from_ref(path))
                .is_ok_and(|trimmed| trimmed.path[0].len() == lowest.len());
        if !whole || (self.levels != 0 && self.levels != path.path.len()) {
            return false;
        }
        self.levels = path.path.len();
        path.path.iter().enumerate().all(|(level, leaves)| {
            leaves.iter().all(|leaf| {
                let (at, hash) = ((level, leaf.offset), leaf.hash());
                let agrees = *self.nodes.entry(at).or_insert(hash) == hash;
                agrees
                    && (level != 0
                        || hash.is_none_or(|hash| {
                            *self.offsets.entry(hash).or_insert(leaf.offset) == leaf.offset
                        }))
            })
        })
    }
}

impl Block {
    /// Its paths as one. A path alone stands as it came, untrimmed.
    fn fold(mut self) -> Result<MerklePath> {
        let mut path = if self.paths.len() == 1 {
            self.paths.remove(0)
        } else {
            MerklePath::combine_many(&self.paths)?
        };
        flag_leaves(&mut path, self.flagged);
        Ok(path)
    }
}

struct Entry {
    txid: Txid,
    /// None where the bundle holds the txid alone.
    raw: Option<Vec<u8>>,
    /// The path it took. A transaction of 64 bytes takes one too, that does
    /// not prove it, until a bundle is merged ([`Parts::unlink`]).
    path: Option<usize>,
    provable: bool,
}

struct Parts {
    version: u32,
    atomic_txid: Option<Txid>,
    blocks: Vec<Block>,
    by_root: HashMap<(u32, MerkleHash), usize>,
    /// The last path that carries each txid.
    carried: HashMap<Txid, usize>,
    entries: Vec<Entry>,
    at: HashMap<Txid, usize>,
    /// The entries that no path proves and that may have taken one.
    unprovable: Vec<Txid>,
    /// Those of them that have none, though a path may carry them.
    unlinked: Vec<Txid>,
}

impl Parts {
    fn new(version: u32, atomic_txid: Option<Txid>) -> Self {
        Self {
            version,
            atomic_txid,
            blocks: Vec::new(),
            by_root: HashMap::new(),
            carried: HashMap::new(),
            entries: Vec::new(),
            at: HashMap::new(),
            unprovable: Vec::new(),
            unlinked: Vec::new(),
        }
    }

    /// The parts of a bundle in hand; the bundle back where it does not hold
    /// what the merges would have given it.
    fn of(beef: Beef) -> std::result::Result<Self, Box<Beef>> {
        let mut parts = Self::new(beef.version, beef.atomic_txid);
        for (i, path) in beef.bumps().iter().enumerate() {
            if parts.add_path(path) != Some(i) {
                return Err(Box::new(beef));
            }
        }
        for held in beef.txs() {
            let raw = held.raw_tx().map(<[u8]>::to_vec);
            let path = held.bump_index_as_written();
            let txid = held.txid();
            let provable = raw.as_deref().is_none_or(path_can_prove);
            let loose = provable && path.is_none() && parts.carried.contains_key(&txid);
            if loose || raw.is_none() != held.is_txid_only() || parts.at.contains_key(&txid) {
                return Err(Box::new(beef));
            }
            parts.put(txid, raw, path);
        }
        Ok(parts)
    }

    /// The place of `path`'s block; `None`, nothing taken, where it is not to
    /// be folded in one pass.
    fn add_path(&mut self, path: &MerklePath) -> Option<usize> {
        look_at(1);
        let root = path.compute_root(None).ok();
        let key = root.map(|root| (path.block_height, root));
        let at = match key.and_then(|key| self.by_root.get(&key).copied()) {
            Some(at) => {
                let block = &mut self.blocks[at];
                if block.union.is_none() {
                    let mut union = Union::default();
                    if !union.take(&block.paths[0]) {
                        return None;
                    }
                    block.union = Some(union);
                }
                if !block.union.as_mut().is_some_and(|union| union.take(path)) {
                    return None;
                }
                block.paths.push(path.clone());
                at
            }
            None => {
                let at = self.blocks.len();
                self.blocks.push(Block {
                    paths: vec![path.clone()],
                    union: None,
                    flagged: HashSet::new(),
                });
                if let Some(key) = key {
                    self.by_root.insert(key, at);
                }
                at
            }
        };
        // A path added to its block's gives an entry without one the block's,
        // whichever of the block's paths carries it.
        let block = self.blocks[at].union.as_ref();
        let of_block = |txid: &Txid| {
            let hash = MerkleHash::from_wire_bytes(*txid.as_wire_bytes());
            block.is_some_and(|union| union.offsets.contains_key(&hash))
        };
        let unlinked = self.unlinked.extract_if(.., |txid| of_block(txid));
        let unlinked: Vec<Txid> = unlinked.collect();
        for txid in unlinked.into_iter().chain(carried_by(path)) {
            let last = self.carried.entry(txid).or_insert(at);
            *last = at.max(*last);
            if let Some(entry) = self.at.get(&txid).map(|i| &mut self.entries[*i]) {
                if entry.path.is_none() {
                    self.blocks[at].flagged.insert(txid);
                    entry.path = Some(at);
                    if !entry.provable {
                        self.unprovable.push(txid);
                    }
                }
            }
        }
        Some(at)
    }

    /// Adds an entry with the path it names, else the last that carries it.
    fn add_known(&mut self, txid: Txid, raw: Option<Vec<u8>>, named: Option<usize>) {
        let path = named.or_else(|| {
            let at = self.carried.get(&txid).copied()?;
            self.blocks[at].flagged.insert(txid);
            Some(at)
        });
        self.put(txid, raw, path);
    }

    /// In the place of the entry of its txid, else last.
    fn put(&mut self, txid: Txid, raw: Option<Vec<u8>>, path: Option<usize>) {
        let provable = raw.as_deref().is_none_or(path_can_prove);
        match path {
            _ if provable => {}
            Some(_) => self.unprovable.push(txid),
            None => self.unlinked.push(txid),
        }
        let entry = Entry {
            txid,
            raw,
            path,
            provable,
        };
        match self.at.get(&txid) {
            Some(i) => self.entries[*i] = entry,
            None => {
                self.at.insert(txid, self.entries.len());
                self.entries.push(entry);
            }
        }
    }

    /// The transactions no path proves have none again, as after every merge
    /// of a bundle (`proof_leaf::unlink_unprovable`).
    fn unlink(&mut self) {
        for txid in std::mem::take(&mut self.unprovable) {
            if let Some(entry) = self.at.get(&txid).map(|i| &mut self.entries[*i]) {
                if !entry.provable {
                    entry.path = None;
                    self.unlinked.push(txid);
                }
            }
        }
    }

    /// The paths first, then each entry by the path it took, so that the
    /// library looks for none.
    fn build(self) -> Result<Beef> {
        go_over(self.blocks.len().saturating_add(self.entries.len()));
        #[cfg(test)]
        if one_at_a_time::BUILD_REFUSED.get() {
            return Err(crate::Error::Internal("the build is refused".into()));
        }
        let folded = self.blocks.into_iter().map(Block::fold);
        let paths = folded.collect::<Result<Vec<_>>>()?;
        // A txid alone names no path as it is added: up to the last such, the
        // entries go in with the paths.
        let ids = self.entries.iter().rposition(|entry| entry.raw.is_none());
        let (with, after) = self
            .entries
            .split_at(ids.map_or(0, |last| last.saturating_add(1)));
        #[cfg(not(test))]
        let most = MERGED_PATHS;
        #[cfg(test)]
        let most = one_at_a_time::MERGED_PATHS.get();
        let read = (paths.len() > most)
            .then(|| read_back(&paths, with).ok())
            .flatten();
        let mut beef = match read {
            Some(beef) => beef,
            None => merged(paths, with)?,
        };
        beef.version = self.version;
        beef.atomic_txid = self.atomic_txid;
        for Entry { raw, path, .. } in after {
            if let Some(raw) = raw {
                beef.merge_raw_tx(raw.clone(), Some(path.unwrap_or(0)))?;
            }
        }
        for entry in &self.entries {
            beef.set_bump_index(entry.txid, entry.path)?;
        }
        Ok(beef)
    }
}

/// So many paths at most are merged: the library compares each with those
/// before it, which costs less than their bytes read back. More are read back,
/// which compares no two.
const MERGED_PATHS: usize = 256;

/// `paths` and `entries` through the bytes of a bundle (BRC-96), which hold no
/// path of an entry here.
fn read_back(paths: &[MerklePath], entries: &[Entry]) -> Result<Beef> {
    let mut out = Writer::new();
    out.write_u32_le(BEEF_V2);
    out.write_var_int(paths.len() as u64);
    for path in paths {
        path.to_writer(&mut out)?;
    }
    out.write_var_int(entries.len() as u64);
    for entry in entries {
        if let Some(raw) = &entry.raw {
            out.write_u8(0);
            out.write_bytes(raw);
        } else {
            out.write_u8(2);
            out.write_bytes(entry.txid.as_wire_bytes());
        }
    }
    Ok(Beef::from_binary(&out.into_bytes())?)
}

/// The same by the merges: of few paths, and of what the reader refuses. The
/// entries go in first, each naming a path, so that the library looks for none.
fn merged(paths: Vec<MerklePath>, entries: &[Entry]) -> Result<Beef> {
    let mut beef = Beef::new();
    for Entry { txid, raw, .. } in entries {
        if let Some(raw) = raw {
            beef.merge_raw_tx(raw.clone(), Some(0))?;
        } else {
            beef.merge_txid_only(*txid);
            beef.set_bump_index(*txid, Some(0))?;
        }
    }
    for path in paths {
        merge_into(&beef);
        beef.merge_bump(path);
    }
    Ok(beef)
}

/// So many paths and entries at most are merged as they come, at the cost they
/// had. A prune costs the same both ways at 19 proofs of blocks of their own
/// and at 27 of one block (39 and 55 paths and entries); at 32 proofs, the
/// first count past this, keeping them apart is 0.81 and 0.92 of the merges.
pub(super) const FEW: usize = 64;

#[cfg(not(test))]
pub(super) fn few() -> usize {
    FEW
}
#[cfg(test)]
pub(super) fn few() -> usize {
    one_at_a_time::FEW.get()
}

/// The bytes of `other` as `merge_beef` takes it: the order of a bundle read
/// from its bytes and not touched since is the one held, that of any other is
/// the library's sort, where the bundle is marked for one.
fn as_written(other: &Beef) -> Result<Vec<u8>> {
    let touched = LastEntrySpend::NotDetermined {
        reason: LastEntryUndetermined::NotInWireOrder,
    };
    if other.last_entry_spend() == touched {
        return Ok(other.clone().to_binary()?);
    }
    let mut bytes = Writer::new();
    other.to_writer(&mut bytes)?;
    Ok(bytes.into_bytes())
}

enum Held {
    /// Merged one at a time as they come, and `left` more so.
    Merged {
        beef: Beef,
        left: usize,
    },
    Apart(Parts),
}

/// [`Held::Merged`] to the end.
const ALL: usize = usize::MAX;

/// What a bundle will hold: see the module.
pub(super) struct Gathered(Held);

/// An entry a bundle holds.
pub(super) struct Found<'a> {
    pub(super) proven: bool,
    /// Its bytes; none where the txid alone is held.
    pub(super) raw: Option<&'a [u8]>,
}

impl Gathered {
    /// Nothing yet, and `count` paths and entries to come.
    pub(super) fn for_count(version: u32, atomic_txid: Option<Txid>, count: usize) -> Self {
        if count > few() {
            return Self(Held::Apart(Parts::new(version, atomic_txid)));
        }
        let mut beef = Beef::with_version(version);
        beef.atomic_txid = atomic_txid;
        Self(Held::Merged { beef, left: ALL })
    }

    /// What `beef` holds.
    pub(super) fn of(beef: Beef) -> Self {
        Self(Held::Merged { beef, left: few() })
    }

    /// The bundle.
    pub(super) fn build(self) -> Result<Beef> {
        match self.0 {
            Held::Apart(parts) => parts.build(),
            Held::Merged { beef, .. } => Ok(beef),
        }
    }

    /// Before `count` more paths and entries: past the few, what is merged is
    /// taken apart, where it can be.
    fn before(&mut self, count: usize) {
        let Held::Merged { beef, left } = &mut self.0 else {
            return;
        };
        if let Some(fewer) = left.checked_sub(count) {
            // `ALL` is no count: it stays.
            *left = if *left == ALL { ALL } else { fewer };
            return;
        }
        self.0 = match Parts::of(std::mem::take(beef)) {
            Ok(parts) => Held::Apart(parts),
            Err(beef) => Held::Merged {
                beef: *beef,
                left: ALL,
            },
        };
    }

    /// The place of the last path that carries `txid`.
    pub(super) fn path_of(&self, txid: Txid) -> Option<usize> {
        match &self.0 {
            Held::Apart(parts) => parts.carried.get(&txid).copied(),
            Held::Merged { beef, .. } => {
                look_at(beef.bumps().len());
                let carries = |path: &MerklePath| carried_by(path).any(|held| held == txid);
                beef.bumps().iter().rposition(carries)
            }
        }
    }

    /// The entry of `txid`.
    pub(super) fn find(&self, txid: Txid) -> Option<Found<'_>> {
        match &self.0 {
            Held::Apart(parts) => parts.at.get(&txid).map(|i| Found {
                proven: parts.entries[*i].provable && parts.entries[*i].path.is_some(),
                raw: parts.entries[*i].raw.as_deref(),
            }),
            Held::Merged { beef, .. } => beef.find_txid(txid).map(|entry| Found {
                proven: entry.bump_index().is_some(),
                raw: entry.raw_tx(),
            }),
        }
    }

    /// Flag the leaf of `txid` in the path at `at`.
    pub(super) fn flag(&mut self, at: usize, txid: Txid) {
        match &mut self.0 {
            Held::Apart(parts) => {
                parts.blocks[at].flagged.insert(txid);
            }
            Held::Merged { beef, .. } => {
                let _ = beef.edit_bump(at, |path| path.contains_and_mark(txid));
            }
        }
    }

    /// Adds a path; its block's place among the bundle's.
    pub(super) fn add_path(&mut self, path: MerklePath) -> Result<usize> {
        self.before(1);
        if let Held::Apart(parts) = &mut self.0 {
            if let Some(at) = parts.add_path(&path) {
                return Ok(at);
            }
            let parts = std::mem::replace(parts, Parts::new(0, None));
            self.0 = Held::Merged {
                beef: parts.build()?,
                left: ALL,
            };
        }
        match &mut self.0 {
            Held::Merged { beef, .. } => {
                merge_into(beef);
                Ok(beef.merge_bump(path))
            }
            Held::Apart(_) => unreachable!("merged above"),
        }
    }

    /// Adds `txid`'s own proof, its leaf flagged; `None`, nothing added, where
    /// the path does not carry it.
    pub(super) fn add_proof(&mut self, mut path: MerklePath, txid: Txid) -> Result<Option<usize>> {
        if !path.contains_and_mark(txid) {
            return Ok(None);
        }
        self.add_path(path).map(Some)
    }

    /// Adds a transaction's bytes in the place of the entry of its txid, else
    /// last, proven by the path at `named`, else by the last that carries it.
    /// The refusal of bytes that are no transaction is the library's own.
    pub(super) fn add_raw(&mut self, raw: Vec<u8>, named: Option<usize>) -> bsv_rs::Result<()> {
        self.before(1);
        match &mut self.0 {
            Held::Apart(parts) => {
                let entry = BeefTx::from_raw_tx(raw, None)?;
                let txid = entry.txid();
                parts.add_known(txid, entry.raw_tx().map(<[u8]>::to_vec), named);
            }
            Held::Merged { beef, .. } => {
                merge_into(beef);
                beef.merge_raw_tx(raw, named)?;
            }
        }
        Ok(())
    }

    /// Adds an entry of another bundle by its bytes, or its txid alone where
    /// that is all it holds and this one holds nothing of it; the path is
    /// looked for here.
    pub(super) fn add_entry(&mut self, entry: &BeefTx) -> Result<()> {
        self.before(1);
        // The bytes alone: `merge_transaction` would bring the sources an
        // in-memory transaction links.
        let raw = entry.raw_tx().map(<[u8]>::to_vec);
        let raw = raw.or_else(|| Some(entry.tx()?.to_binary()));
        match &mut self.0 {
            Held::Apart(parts) => {
                let txid = entry.txid();
                if raw.is_some() || !parts.at.contains_key(&txid) {
                    parts.add_known(txid, raw, None);
                }
            }
            Held::Merged { beef, .. } => {
                merge_into(beef);
                if let Some(raw) = raw {
                    beef.merge_raw_tx(raw, None)?;
                } else {
                    beef.merge_txid_only(entry.txid());
                }
            }
        }
        Ok(())
    }

    /// Adds what `other` holds, as the library's `merge_beef` does: what is
    /// merged is `other` as its bytes read ([`as_written`]), and an entry held
    /// whole here is kept.
    pub(super) fn merge(&mut self, other: &Beef) -> Result<()> {
        self.before(size(other));
        if let Held::Merged { beef, .. } = &mut self.0 {
            look_at(beef.bumps().len().saturating_mul(size(other)));
            return merge_beef_linked(beef, other);
        }
        let other = Beef::from_binary(&as_written(other)?)?;
        for path in other.bumps() {
            self.add_path(path.clone())?;
        }
        for entry in other.txs() {
            if self
                .find(entry.txid())
                .is_none_or(|held| held.raw.is_none())
            {
                self.add_entry(entry)?;
            }
        }
        match &mut self.0 {
            Held::Apart(parts) => parts.unlink(),
            Held::Merged { beef, .. } => link_txids_carried_by_bumps(beef),
        }
        Ok(())
    }
}

/// What the tests that hold the two ways to one answer ask for, on their own
/// thread.
#[cfg(test)]
pub(super) mod one_at_a_time {
    use std::cell::Cell;

    thread_local! {
        /// See [`super::look_at`].
        pub(in super::super) static LOOKED_AT: Cell<u64> = const { Cell::new(0) };
        /// See [`super::go_over`].
        pub(in super::super) static GONE_OVER: Cell<u64> = const { Cell::new(0) };
        /// [`super::FEW`]: `usize::MAX` asks for the merges one at a time.
        pub(in super::super) static FEW: Cell<usize> = const { Cell::new(super::FEW) };
        /// [`super::MERGED_PATHS`].
        pub(in super::super) static MERGED_PATHS: Cell<usize> =
            const { Cell::new(super::MERGED_PATHS) };
        /// Every bundle gathered apart is refused as it is built.
        pub(in super::super) static BUILD_REFUSED: Cell<bool> = const { Cell::new(false) };
    }

    /// `run` with the first `few` paths and entries merged as they come.
    pub(in super::super) fn with_few<T>(few: usize, run: impl FnOnce() -> T) -> T {
        let before = FEW.replace(few);
        let answer = run();
        FEW.set(before);
        answer
    }
}
