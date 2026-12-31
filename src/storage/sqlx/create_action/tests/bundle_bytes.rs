//! What an assembled bundle holds does not follow from how it was assembled:
//! for every shape of `bundle_shapes`, the bytes, the order of the entries,
//! each one's path and every refusal are the recorded ones
//! (`bundle_bytes.txt`), those of a merge of one proof at a time.

use super::super::*;
use super::bundle_shapes::*;
use super::{assemble_input_beef, change_coin_gap, split_txid_only_entries, AssemblyTrackers};
use crate::storage::sqlx::create_action::gathered::one_at_a_time;
use crate::storage::sqlx::create_action::inputs::ExtendedInput;
use bsv_rs::primitives::{sha256, sha256d};
use std::fmt::Write;

/// Of these the merges one at a time are run here too; of [`MANY`], for their
/// cost, the record alone.
const COUNTS: [usize; 4] = [1, 2, 10, 40];
const MANY: usize = 250;
/// More paths than are merged one by one (`gathered::MERGED_PATHS`), where
/// each proof has its own.
const PAST: usize = 300;
const RECORDED: &str = include_str!("bundle_bytes.txt");

/// Everything a bundle in hand holds, in the order it holds it, and the bytes
/// it writes.
pub(super) fn whole(beef: &Beef) -> String {
    let mut out = format!("{} {:?}\n", beef.version, beef.atomic_txid);
    for path in beef.bumps() {
        writeln!(out, "{}", path.to_hex().unwrap()).unwrap();
    }
    for entry in beef.txs() {
        let raw = entry.raw_tx().map(hex::encode);
        let at = entry.bump_index_as_written();
        writeln!(out, "{} {at:?} {raw:?}", entry.txid()).unwrap();
    }
    let written = beef.clone().to_binary().map(hex::encode);
    writeln!(out, "{:?}", written.map_err(|e| e.to_string())).unwrap();
    out
}

/// One line of the record: a digest of what is held, or the refusal's text.
fn named(n: usize, shape: Shape, what: &str, holds: Result<String>) -> String {
    let holds = match holds {
        Ok(holds) => hex::encode(&sha256(holds.as_bytes())[..12]),
        Err(refusal) => format!("refused: {refusal}"),
    };
    format!("{shape:?} {n}: {what}: {holds}\n")
}

/// Its first parent held by its txid alone.
fn by_id(entries: Vec<Entry>) -> Vec<Entry> {
    let mut entries = entries;
    if let Entry::Proven(raw, _) = &entries[0] {
        entries[0] = Entry::TxidOnly(bsv_rs::primitives::sha256d(raw));
    }
    entries
}

/// The prune and the split of a bundle of `n` proofs.
fn functions(n: usize, shape: Shape) -> String {
    let mut out = String::new();
    for (what, more, id, reversed) in [
        ("whole", false, false, false),
        ("one entry more", true, false, false),
        ("one by its txid", true, true, false),
        ("one by its txid, last entry first", true, true, true),
    ] {
        let (paths, mut entries, subject) =
            fan_in(n, shape, if more { vec![stray()] } else { vec![] });
        if id {
            entries = by_id(entries);
        }
        if reversed {
            entries.reverse();
        }
        let beef = held(paths, entries);
        let mut roots = vec![text(&subject)];
        let mut pruned = beef.clone();
        let holds = prune_beef_to_roots(&mut pruned, &roots).map(|()| whole(&pruned));
        out += &named(n, shape, &format!("prune, {what}"), holds);
        for asked in [false, true] {
            if asked {
                roots.extend(beef.txs().iter().map(|t| t.txid().to_string()));
            }
            let holds = split_txid_only_entries(&beef, &roots)
                .map(|(kept, from_storage)| format!("{from_storage:?} {}", whole(&kept)));
            let all = if asked { ", every entry a root" } else { "" };
            out += &named(n, shape, &format!("split, {what}{all}"), holds);
        }
    }
    out
}

/// The assembly over `coins` and the caller's `inputs`; a tracker answers yes
/// for every root where the caller brings a bundle or where it is `asked`.
async fn assembled(
    storage: &StorageSqlx,
    inputs: &[ExtendedInput],
    coins: &[AllocatedChangeInput],
    caller: Option<&[u8]>,
    known: bool,
    asked: bool,
) -> Result<String> {
    let mut conn = storage.pool().acquire().await.unwrap();
    let writer = Some(storage.writer());
    let every = bsv_rs::transaction::MockChainTracker::always_valid(900_000);
    let trackers = AssemblyTrackers {
        verify: (asked || caller.is_some()).then_some(&every as &dyn ChainTracker),
        ..AssemblyTrackers::default()
    };
    let answer = assemble_input_beef(
        &mut conn,
        writer,
        trackers,
        inputs,
        coins,
        caller,
        &[],
        known,
    );
    Ok(hex::encode(answer.await?.unwrap()))
}

fn input(txid: &Hash) -> ExtendedInput {
    ExtendedInput {
        received: false,
        vin: 0,
        txid: text(txid),
        vout: 0,
        satoshis: COIN,
        locking_script: OPEN.to_vec(),
        unlocking_script_length: 1,
        input_description: None,
        output: None,
    }
}

/// The assembly of `createAction` over `n` coins received, over `n` proven
/// ones, over coins some of whose parents are proven since, and over the
/// caller's own bundle of `n` proofs, its entries in one order and another.
async fn assemblies(n: usize, shape: Shape) -> String {
    let mut out = String::new();
    if shape.is_read() {
        let (Store { storage, .. }, mut coins) = received(n, shape).await;
        let holds = assembled(&storage, &[], &coins, None, false, false).await;
        out += &named(n, shape, "coins received", holds);
        // Every third one's parent proven again since, by the same path.
        let parents: Vec<Vec<u8>> = (0..n).map(parent).collect();
        let txids: Vec<Hash> = parents.iter().map(|p| sha256d(p)).collect();
        let (paths, at) = paths(&txids, shape);
        for i in 0..n {
            let path = paths[at[i]].to_binary().unwrap();
            seed_proven_tx(&storage, &text(&txids[i]), &parents[i], &path).await;
            if i % 3 != 1 {
                coins[i].txid = text(&txids[i]);
            }
        }
        let holds = assembled(&storage, &[], &coins, None, false, false).await;
        out += &named(n, shape, "coins proven and received", holds);

        let (Store { storage, .. }, coins) = proven_since(n, shape).await;
        let holds = assembled(&storage, &[], &coins, None, false, true).await;
        out += &named(n, shape, "coins with a parent proven since", holds);
    }
    let store = Store::new().await;
    // A coin of the store, proven, that an entry of the caller's spends.
    let coin = tx(&[sha256d(b"elsewhere")], COIN);
    let coin_id = sha256d(&coin);
    let spends = tx(&[coin_id], COIN);
    let spends_id = sha256d(&spends);
    let path = lone(coin_id, BASE + 20_000).to_binary().unwrap();
    seed_proven_tx(&store.storage, &text(&coin_id), &coin, &path).await;
    for (what, more, id, order) in [
        ("as it came", false, false, 0),
        ("one entry more", true, false, 0),
        ("one by its txid", true, true, 0),
        ("last entry first", false, false, 1),
        ("one by its txid, last entry first", true, true, 1),
        ("one that spends a coin first", false, false, 2),
        ("one that spends a coin among them", false, false, 3),
    ] {
        for known in [false, true] {
            let (paths, mut entries, subject) =
                fan_in(n, shape, if more { vec![stray()] } else { vec![] });
            if id {
                entries = by_id(entries);
            }
            let mut inputs = vec![input(&subject)];
            let mut coins = Vec::new();
            if order == 1 {
                entries.reverse();
            }
            if order >= 2 {
                let at = if order == 2 { 0 } else { entries.len() };
                entries.insert(at, Entry::Raw(spends.clone()));
                inputs.push(input(&spends_id));
                coins.push(change_input(text(&coin_id)));
            }
            let caller = bundle(&paths, &entries);
            let holds =
                assembled(&store.storage, &inputs, &coins, Some(&caller), known, true).await;
            let known = if known { ", trusted" } else { "" };
            out += &named(n, shape, &format!("the caller's, {what}{known}"), holds);
        }
    }
    out
}

/// Every third parent held by its txid alone.
fn some_by_id(mut entries: Vec<Entry>) -> Vec<Entry> {
    for entry in entries.iter_mut().step_by(3) {
        if let Entry::Proven(raw, _) = entry {
            *entry = Entry::TxidOnly(sha256d(raw));
        }
    }
    entries
}

/// Bundles of `n` proofs with many entries held by their txid alone, and the
/// coins the walk goes past the first bundle for: those over a parent with no
/// proof, and those proven by the path of the one beside them.
async fn further(n: usize, shape: Shape) -> String {
    let mut out = String::new();
    for reversed in [false, true] {
        let (paths, entries, subject) = fan_in(n, shape, vec![stray()]);
        let mut entries = some_by_id(entries);
        if reversed {
            entries.reverse();
        }
        let order = if reversed { ", last entry first" } else { "" };
        let caller = bundle(&paths, &entries);
        let beef = held(paths, entries);
        let roots = [text(&subject)];
        let mut pruned = beef.clone();
        let holds = prune_beef_to_roots(&mut pruned, &roots).map(|()| whole(&pruned));
        out += &named(n, shape, &format!("prune, a third by txid{order}"), holds);
        let holds = split_txid_only_entries(&beef, &roots)
            .map(|(kept, from_storage)| format!("{from_storage:?} {}", whole(&kept)));
        out += &named(n, shape, &format!("split, a third by txid{order}"), holds);
        let Store { storage, .. } = Store::new().await;
        for known in [false, true] {
            let inputs = [input(&subject)];
            let holds = assembled(&storage, &inputs, &[], Some(&caller), known, true).await;
            let known = if known { ", trusted" } else { "" };
            let what = format!("the caller's, a third by txid{order}{known}");
            out += &named(n, shape, &what, holds);
        }
    }
    if shape.is_read() {
        let (Store { storage, .. }, coins) = over_unproven(n, shape).await;
        let holds = assembled(&storage, &[], &coins, None, false, false).await;
        out += &named(n, shape, "coins over a parent with no proof", holds);
        for (unreadable, what) in [
            (false, "coins beside a proven one"),
            (true, "coins beside a proven one, over unreadable bytes"),
        ] {
            let (Store { storage, .. }, coins) = beside_proven(n, shape, unreadable).await;
            let holds = assembled(&storage, &[], &coins, None, false, false).await;
            out += &named(n, shape, what, holds);
        }
    }
    out
}

/// The lines of `shape` over `counts`.
async fn lines(shape: Shape, counts: &[usize]) -> String {
    let mut out = String::new();
    for n in counts {
        out += &functions(*n, shape);
        out += &assemblies(*n, shape).await;
    }
    out
}

fn assert_same(what: &str, held: &str, expected: &str) {
    let lines = held.lines().zip(expected.lines());
    let differ: Vec<_> = lines.filter(|(a, b)| a != b).collect();
    let count = differ.len();
    assert!(differ.is_empty(), "{what}: {count} differ: {differ:#?}");
    assert_eq!(held.lines().count(), expected.lines().count(), "{what}");
}

/// The lines of `shape` as gathered are the recorded ones, and those of the
/// merges one at a time, run here. To record them, `BUNDLE_BYTES_RECORD` names
/// a folder; the record is of the commit ahead of `gathered.rs` (836c58fd).
async fn holds(shape: Shape) {
    let few = lines(shape, &COUNTS).await;
    let mut past = String::new();
    for n in COUNTS.into_iter().chain([PAST]) {
        past += &further(n, shape).await;
    }
    let gathered = few.clone() + &lines(shape, &[MANY]).await + &past;
    if let Ok(folder) = std::env::var("BUNDLE_BYTES_RECORD") {
        std::fs::write(format!("{folder}/{shape:?}.txt"), &gathered).unwrap();
        return;
    }
    let of_shape = |line: &&str| line.starts_with(&format!("{shape:?} "));
    let recorded: Vec<&str> = RECORDED.lines().filter(of_shape).collect();
    assert_same("the record", &gathered, &recorded.join("\n"));
    let before = one_at_a_time::FEW.replace(usize::MAX);
    let one_by_one = lines(shape, &COUNTS).await;
    let mut past_one_by_one = String::new();
    for n in COUNTS.into_iter().chain([PAST]) {
        past_one_by_one += &further(n, shape).await;
    }
    one_at_a_time::FEW.set(before);
    assert_same("one at a time", &few, &one_by_one);
    assert_same("further, one at a time", &past, &past_one_by_one);
}

macro_rules! a_bundle_holds_what_one_proof_at_a_time_gives_it {
    ($($name:ident: $shape:ident,)*) => {
        $(#[tokio::test]
        async fn $name() {
            holds(Shape::$shape).await;
        })*

        #[test]
        fn every_line_of_the_record_is_of_a_shape_tested() {
            let shapes = [$(Shape::$shape),*].map(|shape| format!("{shape:?} "));
            let tested = |line: &str| shapes.iter().any(|shape| line.starts_with(shape));
            assert!(RECORDED.lines().all(tested));
            let refused = RECORDED.lines().filter(|line| line.contains(": refused: "));
            println!("{} lines, {} refused", RECORDED.lines().count(), refused.count());
        }
    };
}

a_bundle_holds_what_one_proof_at_a_time_gives_it! {
    each_at_a_height_of_its_own: OwnHeights,
    all_in_one_block: OneApart,
    all_in_one_path: OneFolded,
    a_root_that_does_not_compute: NoRoot,
    two_blocks_at_one_height: TwoBlocks,
    a_copy_written_as_its_hash: CopyWritten,
    roots_of_one_block_that_do_not_compute: OneNoRoot,
    paths_of_one_block_that_disagree: Disagree,
}

/// Where the walk refuses and the bundle could not be built either, the walk's
/// refusal is the call's, as it was when nothing was built after the walk.
#[tokio::test]
async fn a_refusal_of_the_walk_stands_ahead_of_one_of_the_build() {
    let (store, mut coins) = received(40, Shape::OwnHeights).await;
    let whole = assembled(&store.storage, &[], &coins, None, false, false);
    one_at_a_time::BUILD_REFUSED.set(true);
    let built = whole.await.unwrap_err().to_string();
    // The last coin's transaction is not in the store.
    let gone = text(&sha256d(b"not stored"));
    coins.push(change_input(gone.clone()));
    let refused = async |coins: &[AllocatedChangeInput]| {
        let answer = assembled(&store.storage, &[], coins, None, false, false).await;
        answer.unwrap_err().to_string()
    };
    let both = refused(&coins).await;
    let mut conn = store.storage.pool().acquire().await.unwrap();
    let mut queue: Vec<_> = coins.iter().map(|coin| (coin.txid.clone(), 0)).collect();
    let (mut beef, mut walked) = (Beef::new(), HashSet::new());
    let (tracker, storage) = (None, None);
    let by_walk = beef_bfs_walk(
        &mut conn,
        None,
        &mut beef,
        &mut queue,
        &mut walked,
        storage,
        tracker,
    );
    let by_walk = by_walk.await.unwrap_err().to_string();
    let gap = change_coin_gap(&mut conn, None, None, &gone).await.unwrap();
    one_at_a_time::BUILD_REFUSED.set(false);
    let walk_alone = refused(&coins).await;
    assert!(built.contains("the build is refused"), "{built}");
    assert!(walk_alone.contains(&gone), "{walk_alone}");
    assert_eq!(both, walk_alone);
    assert_eq!(by_walk, walk_alone);
    assert_eq!(gap.unwrap().missing(), [gone]);
}

/// The same of what one coin lacks, over a coin whose bundle is large enough to
/// be gathered apart: seventy proven parents and one whose bytes are none of a
/// transaction, the last the walk comes to.
#[tokio::test]
async fn a_refusal_of_the_walk_stands_ahead_of_one_of_the_build_for_one_coin() {
    let store = Store::new().await;
    let mut parents = Vec::new();
    for i in 0..70 {
        let (raw, height) = (parent(i), BASE + i as u32);
        let id = sha256d(&raw);
        let path = lone(id, height).to_binary().unwrap();
        seed_proven_tx(&store.storage, &text(&id), &raw, &path).await;
        parents.push(id);
    }
    // Held under their own hash.
    let unreadable = b"no transaction".to_vec();
    let whole = tx(&parents, COIN);
    parents.push(sha256d(&unreadable));
    let lacking = tx(&parents, COIN);
    store.receive(&[(unreadable, Vec::new())]).await;
    let coins = [(whole, Vec::new()), (lacking, Vec::new())];
    let coins = store.receive(&coins).await;
    let (whole, lacking) = (&coins[0].txid, &coins[1].txid);

    let mut conn = store.storage.pool().acquire().await.unwrap();
    let mut answers = Vec::new();
    for refused in [false, true] {
        one_at_a_time::BUILD_REFUSED.set(refused);
        let of_whole = change_coin_gap(&mut conn, None, None, whole).await;
        let gap = change_coin_gap(&mut conn, None, None, lacking).await;
        let coin = &coins[1..];
        let call = assembled(&store.storage, &[], coin, None, false, false).await;
        one_at_a_time::BUILD_REFUSED.set(false);
        if refused {
            let built = of_whole.err().expect("the build of one coin is refused");
            assert!(built.to_string().contains("the build is refused"));
        } else {
            assert!(of_whole.unwrap().is_none(), "the coin lacks nothing");
        }
        let gap = gap.unwrap().expect("the coin lacks an ancestor");
        assert!(!gap.is_fault());
        answers.push((gap.missing().to_vec(), call.unwrap_err().to_string()));
    }
    assert_eq!(answers[0], answers[1]);
    assert_eq!(answers[1].0, std::slice::from_ref(lacking));
    assert!(
        answers[1].1.contains("are not a transaction"),
        "{answers:?}"
    );
}
