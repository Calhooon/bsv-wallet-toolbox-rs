//! What an assembled bundle holds does not follow from how it was assembled:
//! for every shape of `bundle_shapes`, the bytes, the order of the entries,
//! each one's path and every refusal are the recorded ones
//! (`bundle_bytes.txt`), those of a merge of one proof at a time.

use super::super::*;
use super::bundle_shapes::*;
use super::{assemble_input_beef, split_txid_only_entries, AssemblyTrackers};
use crate::storage::sqlx::create_action::inputs::ExtendedInput;
use bsv_rs::primitives::sha256;
use std::fmt::Write;

const COUNTS: [usize; 4] = [1, 2, 10, 250];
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
    for (what, more, id) in [
        ("whole", false, false),
        ("one entry more", true, false),
        ("one by its txid", true, true),
    ] {
        let (paths, mut entries, subject) =
            fan_in(n, shape, if more { vec![stray()] } else { vec![] });
        if id {
            entries = by_id(entries);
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

async fn assembled(
    storage: &StorageSqlx,
    inputs: &[ExtendedInput],
    coins: &[AllocatedChangeInput],
    caller: Option<&[u8]>,
    known: bool,
) -> Result<String> {
    let mut conn = storage.pool().acquire().await.unwrap();
    let writer = Some(storage.writer());
    let none = AssemblyTrackers::default();
    let every = bsv_rs::transaction::MockChainTracker::always_valid(900_000);
    let trackers = AssemblyTrackers {
        verify: caller.is_some().then_some(&every as &dyn ChainTracker),
        ..none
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

/// The assembly of `createAction` over `n` coins received, over `n` proven
/// ones, and over the caller's own bundle of `n` proofs.
async fn assemblies(n: usize, shape: Shape) -> String {
    let mut out = String::new();
    if shape != Shape::NoRoot {
        let (storage, _, coins) = received(n, shape).await;
        let holds = assembled(&storage, &[], &coins, None, false).await;
        out += &named(n, shape, "coins received", holds);
        // Every third one's parent proven again since, by the same path.
        let parents: Vec<Vec<u8>> = (0..n).map(parent).collect();
        let txids: Vec<Hash> = parents
            .iter()
            .map(|p| bsv_rs::primitives::sha256d(p))
            .collect();
        let (paths, at) = paths(&txids, shape);
        let mut coins = coins;
        for i in 0..n {
            let path = paths[at[i]].to_binary().unwrap();
            seed_proven_tx(&storage, &text(&txids[i]), &parents[i], &path).await;
            if i % 3 != 1 {
                coins[i].txid = text(&txids[i]);
            }
        }
        let holds = assembled(&storage, &[], &coins, None, false).await;
        out += &named(n, shape, "coins proven and received", holds);
    }
    let storage = StorageSqlx::in_memory().await.unwrap();
    use crate::storage::WalletStorageWriter;
    storage.migrate("bundles", "02test_key").await.unwrap();
    storage.make_available().await.unwrap();
    for (what, more, id, known) in [
        ("as it came", false, false, false),
        ("one entry more", true, false, true),
        ("one by its txid", true, true, true),
    ] {
        let (paths, mut entries, subject) =
            fan_in(n, shape, if more { vec![stray()] } else { vec![] });
        if id {
            entries = by_id(entries);
        }
        let input = ExtendedInput {
            received: false,
            vin: 0,
            txid: text(&subject),
            vout: 0,
            satoshis: COIN,
            locking_script: OPEN.to_vec(),
            unlocking_script_length: 1,
            input_description: None,
            output: None,
        };
        let caller = bundle(&paths, &entries);
        let holds = assembled(&storage, &[input], &[], Some(&caller), known).await;
        out += &named(n, shape, &format!("the caller's, {what}"), holds);
    }
    out
}

#[tokio::test]
async fn a_bundle_holds_what_one_proof_at_a_time_gives_it() {
    let mut out = String::new();
    for shape in SHAPES {
        for n in COUNTS {
            out += &functions(n, shape);
            out += &assemblies(n, shape).await;
        }
    }
    if let Ok(path) = std::env::var("BUNDLE_BYTES_RECORD") {
        std::fs::write(path, &out).unwrap();
        return;
    }
    let differ: Vec<_> = out
        .lines()
        .zip(RECORDED.lines())
        .filter(|(a, b)| a != b)
        .collect();
    assert!(differ.is_empty(), "{} differ: {differ:#?}", differ.len());
    assert_eq!(out.lines().count(), RECORDED.lines().count());
}
