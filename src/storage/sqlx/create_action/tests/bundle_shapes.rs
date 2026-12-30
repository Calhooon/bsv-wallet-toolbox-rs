//! Bundles of many coins and many proofs, made byte by byte, for the tests of
//! what an assembled bundle holds (`bundle_bytes.rs`) and of what its assembly
//! costs (`bundle_work.rs`).

use super::super::*;
use bsv_rs::primitives::sha256d;
use bsv_rs::transaction::{MerkleHash, MerklePath, MerklePathLeaf};
use bsv_rs::Txid;

pub(super) type Hash = [u8; 32];

/// The height of the block, or of the first of them.
pub(super) const BASE: u32 = 700_000;
const DEPTH: usize = 12;
/// What each received coin is worth.
pub(super) const COIN: u64 = 1_000;
/// `OP_1`: anyone's coin.
pub(super) const OPEN: [u8; 1] = [0x51];

/// Where the proofs of a bundle sit.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Shape {
    /// Each at a height of its own.
    OwnHeights,
    /// All in one block, each its own path.
    OneApart,
    /// All in one block, folded into one compound path.
    OneFolded,
    /// Each at a height of its own, the first with a level left out: its root
    /// does not compute.
    NoRoot,
    /// Each its own path at one height, every other one in a block of its own.
    TwoBlocks,
    /// All in one block, every other path writing its last node, a copy of
    /// the one beside it, as the hash and not as the copy.
    CopyWritten,
    /// All in one block, each its own path, every third with a level left out:
    /// its root does not compute.
    OneNoRoot,
    /// All in one block, each its own path, every other one with a node more,
    /// which is not the one the next path has in its place.
    Disagree,
}

impl Shape {
    /// The key library reads the bytes of every path.
    pub(super) fn is_read(self) -> bool {
        !matches!(self, Self::NoRoot | Self::OneNoRoot | Self::Disagree)
    }
}

pub(super) fn text(txid: &Hash) -> String {
    Txid::from_wire_bytes(*txid).to_string()
}

fn filler(level: usize, offset: usize) -> Hash {
    sha256d(format!("filler {level} {offset}").as_bytes())
}

/// A transaction that spends `inputs` with empty scripts.
pub(super) fn tx(inputs: &[Hash], satoshis: u64) -> Vec<u8> {
    let mut raw = 1u32.to_le_bytes().to_vec();
    assert!(inputs.len() < 0x1_0000);
    raw.push(0xfd);
    raw.extend((inputs.len() as u16).to_le_bytes());
    if inputs.len() < 0xfd {
        raw.truncate(4);
        raw.push(inputs.len() as u8);
    }
    for txid in inputs {
        raw.extend(txid);
        raw.extend([0; 5]);
        raw.extend(u32::MAX.to_le_bytes());
    }
    raw.push(1);
    raw.extend(satoshis.to_le_bytes());
    raw.push(OPEN.len() as u8);
    raw.extend(OPEN);
    raw.extend([0; 4]);
    raw
}

/// The proven parent number `i`.
pub(super) fn parent(i: usize) -> Vec<u8> {
    tx(&[sha256d(format!("grandparent {i}").as_bytes())], 2 * COIN)
}

/// The levels of a block of 2^DEPTH transactions, `txids` at the even places
/// and `beside`, where there are any, each at the odd place next to its own.
/// Where they fill no more than its first half, its last node is a copy of the
/// one beside it.
fn block(txids: &[Hash], beside: &[Hash], name: usize) -> Vec<Vec<Hash>> {
    let width = 1usize << DEPTH;
    assert!(txids.len() * 2 <= width);
    let mut level: Vec<Hash> = (0..width).map(|o| filler(name, o)).collect();
    for (i, txid) in txids.iter().enumerate() {
        level[2 * i] = *txid;
    }
    for (i, txid) in beside.iter().enumerate() {
        level[2 * i + 1] = *txid;
    }
    let mut levels = vec![level];
    while levels.len() < DEPTH {
        let mut next: Vec<Hash> = levels[levels.len() - 1]
            .chunks(2)
            .map(|pair| sha256d(&pair.concat()))
            .collect();
        if levels.len() + 1 == DEPTH && txids.len() * 4 <= width {
            next[1] = next[0];
        }
        levels.push(next);
    }
    levels
}

fn hashed(offset: usize, hash: Hash) -> MerklePathLeaf {
    MerklePathLeaf::new(offset as u64, MerkleHash::from_wire_bytes(hash))
}

/// The path of the transaction at the even place `at`; its last node, a copy
/// of the one beside it, written as the copy unless `as_hash`.
fn path(levels: &[Vec<Hash>], at: usize, height: u32, as_hash: bool) -> MerklePath {
    let txid = Txid::from_wire_bytes(levels[0][at]);
    let first = vec![
        MerklePathLeaf::new_txid(at as u64, txid),
        hashed(at + 1, levels[0][at + 1]),
    ];
    let above = (1..DEPTH).map(|h| {
        let beside = (at >> h) ^ 1;
        if h + 1 == DEPTH && levels[h][0] == levels[h][1] && !as_hash {
            vec![MerklePathLeaf::new_duplicate(beside as u64)]
        } else {
            vec![hashed(beside, levels[h][beside])]
        }
    });
    MerklePath {
        block_height: height,
        path: std::iter::once(first).chain(above).collect(),
    }
}

/// The path of `txid` in a block of its own at `height`.
pub(super) fn lone(txid: Hash, height: u32) -> MerklePath {
    let level = |h: usize| vec![hashed(1, filler(height as usize + h, 1))];
    let mut path: Vec<Vec<MerklePathLeaf>> = (0..DEPTH).map(level).collect();
    path[0].insert(0, MerklePathLeaf::new_txid(0, Txid::from_wire_bytes(txid)));
    MerklePath {
        block_height: height,
        path,
    }
}

/// The paths of `txids`, in order, and the place of each one's among them.
pub(super) fn paths(txids: &[Hash], shape: Shape) -> (Vec<MerklePath>, Vec<usize>) {
    paths_beside(txids, &[], shape)
}

/// The same, each path with the one of `beside` as the hash next to its own
/// transaction's: it proves both, and names the first alone.
pub(super) fn paths_beside(
    txids: &[Hash],
    beside: &[Hash],
    shape: Shape,
) -> (Vec<MerklePath>, Vec<usize>) {
    let n = txids.len();
    let each = (0..n).collect();
    let height = |i: usize| {
        let mut path = lone(txids[i], BASE + i as u32);
        if let Some(beside) = beside.get(i) {
            path.path[0][1] = hashed(1, *beside);
        }
        path
    };
    let heights = || (0..n).map(height).collect();
    match shape {
        Shape::OwnHeights => (heights(), each),
        Shape::NoRoot => {
            let mut paths: Vec<MerklePath> = heights();
            paths[0].path[3].clear();
            (paths, each)
        }
        Shape::OneApart | Shape::CopyWritten => {
            let levels = block(txids, beside, 0);
            let written = |i: usize| shape == Shape::CopyWritten && i % 2 == 1;
            let one = |i: usize| path(&levels, 2 * i, BASE, written(i));
            ((0..n).map(one).collect(), each)
        }
        Shape::OneNoRoot => {
            let (mut paths, each) = paths_beside(txids, beside, Shape::OneApart);
            paths.iter_mut().step_by(3).for_each(|p| p.path[3].clear());
            (paths, each)
        }
        Shape::Disagree => {
            let (mut paths, each) = paths_beside(txids, beside, Shape::OneApart);
            for (i, path) in paths.iter_mut().enumerate().skip(1).step_by(2) {
                path.path[1].push(hashed(i + 2, filler(1, i)));
            }
            (paths, each)
        }
        Shape::OneFolded => {
            let levels = block(txids, beside, 0);
            let all: Vec<MerklePath> = (0..n).map(|i| path(&levels, 2 * i, BASE, false)).collect();
            (vec![MerklePath::combine_many(&all).unwrap()], vec![0; n])
        }
        Shape::TwoBlocks => {
            let blocks = [block(txids, beside, 0), block(txids, beside, 1)];
            let one = |i: usize| path(&blocks[i % 2], 2 * i, BASE, false);
            ((0..n).map(one).collect(), each)
        }
    }
}

pub(super) enum Entry {
    Raw(Vec<u8>),
    Proven(Vec<u8>, usize),
    TxidOnly(Hash),
}

fn count(out: &mut Vec<u8>, n: usize) {
    if n < 0xfd {
        out.push(n as u8);
    } else {
        out.push(0xfd);
        out.extend((n as u16).to_le_bytes());
    }
}

/// The bytes of the bundle that holds `paths` and `entries`, each as given.
pub(super) fn bundle(paths: &[MerklePath], entries: &[Entry]) -> Vec<u8> {
    let mut out = vec![0x02, 0x00, 0xbe, 0xef];
    count(&mut out, paths.len());
    for path in paths {
        out.extend(path.to_binary().unwrap());
    }
    count(&mut out, entries.len());
    for entry in entries {
        match entry {
            Entry::Raw(raw) => {
                out.push(0);
                out.extend(raw);
            }
            Entry::Proven(raw, at) => {
                out.push(1);
                count(&mut out, *at);
                out.extend(raw);
            }
            Entry::TxidOnly(txid) => {
                out.push(2);
                out.extend(txid);
            }
        }
    }
    out
}

/// `n` proven parents and the unproven transaction that spends them all, with
/// `more` beside them: the paths, the entries and the transaction.
pub(super) fn fan_in(
    n: usize,
    shape: Shape,
    more: Vec<Entry>,
) -> (Vec<MerklePath>, Vec<Entry>, Hash) {
    let parents: Vec<Vec<u8>> = (0..n).map(parent).collect();
    let txids: Vec<Hash> = parents.iter().map(|p| sha256d(p)).collect();
    let (paths, at) = paths(&txids, shape);
    let root = tx(&txids, COIN);
    let subject = sha256d(&root);
    let proven = |(raw, at)| Entry::Proven(raw, at);
    let mut entries: Vec<Entry> = parents.into_iter().zip(at).map(proven).collect();
    entries.extend(more);
    entries.push(Entry::Raw(root));
    (paths, entries, subject)
}

/// An entry of a transaction nothing in the bundle spends.
pub(super) fn stray() -> Entry {
    Entry::TxidOnly(sha256d(b"stray"))
}

/// The bundle in hand of `paths` and `entries`: read from its bytes where the
/// key library reads them, else built (a path with no root is not read).
pub(super) fn held(paths: Vec<MerklePath>, entries: Vec<Entry>) -> Beef {
    if let Ok(beef) = Beef::from_binary(&bundle(&paths, &entries)) {
        return beef;
    }
    let mut beef = Beef::new();
    let at: Vec<usize> = paths.into_iter().map(|p| beef.merge_bump(p)).collect();
    for entry in entries {
        match entry {
            Entry::Raw(raw) => drop(beef.merge_raw_tx(raw, None).unwrap()),
            Entry::Proven(raw, i) => drop(beef.merge_raw_tx(raw, Some(at[i])).unwrap()),
            Entry::TxidOnly(txid) => drop(beef.merge_txid_only(Txid::from_wire_bytes(txid))),
        }
    }
    beef
}

/// The change input of the coin `txid`.
pub(super) fn change_input(txid: String) -> AllocatedChangeInput {
    AllocatedChangeInput {
        output_id: 1,
        satoshis: COIN,
        txid,
        vout: 0,
        locking_script: OPEN.to_vec(),
        derivation_prefix: None,
        derivation_suffix: None,
        sender_identity_key: None,
        received: true,
    }
}

/// A store and its user, for coins to be put in ([`Store::receive`]).
pub(super) struct Store {
    pub(super) storage: StorageSqlx,
    pub(super) user_id: i64,
    basket: i64,
}

impl Store {
    pub(super) async fn new() -> Self {
        use crate::storage::WalletStorageWriter;
        let storage = StorageSqlx::in_memory().await.unwrap();
        storage.migrate("bundles", "02test_key").await.unwrap();
        storage.make_available().await.unwrap();
        let (user, _) = storage.find_or_insert_user("02bundle_user").await.unwrap();
        let basket = storage.find_or_create_default_basket(user.user_id).await;
        Self {
            storage,
            user_id: user.user_id,
            basket: basket.unwrap().basket_id,
        }
    }

    /// The bytes held of every transaction are none of a transaction.
    pub(super) async fn garble(&self) {
        sqlx::query("UPDATE transactions SET raw_tx = x'ffff'")
            .execute(self.storage.writer())
            .await
            .unwrap();
    }

    /// Puts in received coins, each its transaction and the bundle it came
    /// with, with a node's word and no proof of its own. Their change inputs.
    pub(super) async fn receive(&self, came: &[(Vec<u8>, Vec<u8>)]) -> Vec<AllocatedChangeInput> {
        let mut coins = Vec::new();
        let mut write = self.storage.write_tx().await.unwrap();
        for (coin, came) in came {
            let txid = text(&sha256d(coin));
            for sql in [
                "INSERT INTO transactions (user_id, status, reference, is_outgoing, satoshis, \
                 version, lock_time, description, txid, raw_tx, input_beef, created_at, updated_at) \
                 VALUES (?1, 'unproven', ?3, 0, 0, 1, 0, 'received', ?3, ?4, ?5, \
                 CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
                "INSERT INTO outputs (user_id, transaction_id, basket_id, vout, satoshis, \
                 locking_script, txid, type, spendable, change, provided_by, purpose, \
                 derivation_prefix, derivation_suffix, output_description, created_at, updated_at) \
                 SELECT ?1, transaction_id, ?2, 0, 1000, x'51', txid, 'P2PKH', 1, 1, 'storage', \
                 'receive', 'cA==', 'cw==', 'a coin', created_at, updated_at \
                 FROM transactions WHERE txid = ?3",
                "INSERT INTO broadcast_seen (txid, provider, status, seen_at) \
                 VALUES (?3, 'a node', 'seen', CURRENT_TIMESTAMP)",
                "INSERT INTO action_records (transaction_id, over_unproven) \
                 SELECT transaction_id, 0 FROM transactions WHERE txid = ?3",
            ] {
                sqlx::query(sql)
                    .bind(self.user_id)
                    .bind(self.basket)
                    .bind(&txid)
                    .bind(coin)
                    .bind(came)
                    .execute(&mut *write)
                    .await
                    .unwrap();
            }
            coins.push(change_input(txid));
        }
        write.commit().await.unwrap();
        coins
    }
}

/// A store of `n` received coins, each come with its proven parent and itself,
/// and each coin's change input.
pub(super) async fn received(n: usize, shape: Shape) -> (Store, Vec<AllocatedChangeInput>) {
    let store = Store::new().await;
    let parents: Vec<Vec<u8>> = (0..n).map(parent).collect();
    let txids: Vec<Hash> = parents.iter().map(|p| sha256d(p)).collect();
    let (paths, at) = paths(&txids, shape);
    let came = |(i, parent): (usize, Vec<u8>)| {
        let coin = tx(&[txids[i]], COIN);
        let entries = [Entry::Proven(parent, 0), Entry::Raw(coin.clone())];
        (coin, bundle(&[paths[at[i]].clone()], &entries))
    };
    let came: Vec<_> = parents.into_iter().enumerate().map(came).collect();
    let coins = store.receive(&came).await;
    (store, coins)
}

/// A store of `2 * n` received coins, two by two over one parent. The first
/// came with it unproven, and with a second parent proven since by a proof the
/// store holds; the second came with the shared parent proven.
pub(super) async fn proven_since(n: usize, shape: Shape) -> (Store, Vec<AllocatedChangeInput>) {
    let store = Store::new().await;
    let grandparents: Vec<Vec<u8>> = (0..n).map(parent).collect();
    let txids: Vec<Hash> = grandparents.iter().map(|p| sha256d(p)).collect();
    let (paths, at) = paths(&txids, shape);
    let (mut firsts, mut seconds) = (Vec::new(), Vec::new());
    for (i, grandparent) in grandparents.into_iter().enumerate() {
        let (shared, since) = (tx(&[txids[i]], COIN + 1), tx(&[txids[i]], COIN + 2));
        let (shared_id, since_id) = (sha256d(&shared), sha256d(&since));
        let (first, second) = (tx(&[shared_id, since_id], COIN), tx(&[shared_id], COIN));
        let entries = [
            Entry::Proven(grandparent, 0),
            Entry::Raw(shared.clone()),
            Entry::Raw(since.clone()),
            Entry::Raw(first.clone()),
        ];
        firsts.push((first, bundle(&[paths[at[i]].clone()], &entries)));
        let height = BASE + 10_000 + 2 * i as u32;
        let entries = [Entry::Proven(shared, 0), Entry::Raw(second.clone())];
        seconds.push((second, bundle(&[lone(shared_id, height)], &entries)));
        let path = lone(since_id, height + 1).to_binary().unwrap();
        seed_proven_tx(&store.storage, &text(&since_id), &since, &path).await;
    }
    firsts.extend(seconds);
    let coins = store.receive(&firsts).await;
    (store, coins)
}

/// A store of `n` received coins that came with no bundle, each over a parent
/// held with no proof, whose own parent is proven; every third parent is held
/// with that proof in a bundle of its own.
pub(super) async fn over_unproven(n: usize, shape: Shape) -> (Store, Vec<AllocatedChangeInput>) {
    let store = Store::new().await;
    let grandparents: Vec<Vec<u8>> = (0..n).map(parent).collect();
    let txids: Vec<Hash> = grandparents.iter().map(|p| sha256d(p)).collect();
    let (paths, at) = paths(&txids, shape);
    let (mut parents, mut coins) = (Vec::new(), Vec::new());
    for (i, grandparent) in grandparents.into_iter().enumerate() {
        let path = &paths[at[i]];
        let between = tx(&[txids[i]], COIN + 1);
        coins.push((tx(&[sha256d(&between)], COIN), Vec::new()));
        let came = if i % 3 == 2 {
            let entries = [Entry::Proven(grandparent, 0), Entry::Raw(between.clone())];
            bundle(std::slice::from_ref(path), &entries)
        } else {
            let path = path.to_binary().unwrap();
            seed_proven_tx(&store.storage, &text(&txids[i]), &grandparent, &path).await;
            Vec::new()
        };
        parents.push((between, came));
    }
    store.receive(&parents).await;
    let coins = store.receive(&coins).await;
    (store, coins)
}

/// A store of `2 * n` coins, two by two next to each other in a block. The
/// first of two is proven; the store holds no proof of the second and none of
/// its parent's bytes: the path of the first is all that proves it. Every
/// other two are picked the second first; not so where those parents are held,
/// `unreadable`: a walk that comes to one is refused.
pub(super) async fn beside_proven(
    n: usize,
    shape: Shape,
    unreadable: bool,
) -> (Store, Vec<AllocatedChangeInput>) {
    let store = Store::new().await;
    let firsts: Vec<Vec<u8>> = (0..n).map(parent).collect();
    let behind: Vec<Vec<u8>> = (0..n)
        .map(|i| tx(&[sha256d(format!("behind {i}").as_bytes())], COIN))
        .collect();
    let seconds: Vec<Vec<u8>> = behind.iter().map(|b| tx(&[sha256d(b)], COIN)).collect();
    if unreadable {
        let behind: Vec<_> = behind.into_iter().map(|raw| (raw, Vec::new())).collect();
        store.receive(&behind).await;
        store.garble().await;
    }
    let ids = |raws: &[Vec<u8>]| -> Vec<Hash> { raws.iter().map(|raw| sha256d(raw)).collect() };
    let (first_ids, second_ids) = (ids(&firsts), ids(&seconds));
    let (paths, at) = paths_beside(&first_ids, &second_ids, shape);
    let mut coins = Vec::new();
    for (i, first) in firsts.iter().enumerate() {
        let path = paths[at[i]].to_binary().unwrap();
        seed_proven_tx(&store.storage, &text(&first_ids[i]), first, &path).await;
        let mut two = [first_ids[i], second_ids[i]];
        if i % 2 == 1 && !unreadable {
            two.reverse();
        }
        coins.extend(two.map(|txid| change_input(text(&txid))));
    }
    let came: Vec<_> = seconds.into_iter().map(|raw| (raw, Vec::new())).collect();
    store.receive(&came).await;
    (store, coins)
}
