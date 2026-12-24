//! WHOLE STAYS WHOLE (#967): the index of inputs is complete when a store is
//! opened, and every write after that indexes its own rows. Shown over random
//! histories of two stores of one wallet that sync each way: after every step
//! each transaction whose bytes either store holds, in whatever table, has
//! every input of those bytes in the index.
#![cfg(feature = "sqlite")]

#[path = "common/received_spend.rs"]
mod common;
#[path = "common/standing.rs"]
mod standing;

use std::collections::BTreeSet;
use std::time::Duration;

use bsv_rs::primitives::{to_base64, PrivateKey};
use bsv_rs::transaction::Transaction;
use bsv_rs::wallet::*;
use bsv_wallet_toolbox_rs::storage::PurgeParams;
use bsv_wallet_toolbox_rs::{MonitorStorage, StorageSqlx, WalletStorageWriter};
use standing::*;

/// How many histories, and the steps of each.
const HISTORIES: u64 = 24;
const STEPS: usize = 30;

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % n
    }
}

/// The inputs the stored bytes name that the index does not, and how many
/// stored copies were read.
async fn not_indexed(store: &StorageSqlx) -> (Vec<String>, usize) {
    let held: Vec<(String, Vec<u8>)> = sqlx::query_as(
        "SELECT lower(txid), raw_tx FROM transactions WHERE length(raw_tx) > 0 \
         UNION SELECT lower(txid), raw_tx FROM proven_txs WHERE length(raw_tx) > 0 \
         UNION SELECT lower(txid), raw_tx FROM proven_tx_reqs WHERE length(raw_tx) > 0",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    let indexed: BTreeSet<(String, i64, String, i64)> = sqlx::query_as(
        "SELECT source_txid, source_vout, txid, vin FROM tx_inputs WHERE vin IS NOT NULL",
    )
    .fetch_all(store.pool())
    .await
    .unwrap()
    .into_iter()
    .collect();
    let noted: Vec<String> =
        sqlx::query_scalar("SELECT txid FROM tx_inputs WHERE source_txid = '' AND source_vout < 2")
            .fetch_all(store.pool())
            .await
            .unwrap();
    let left: Vec<String> =
        sqlx::query_scalar("SELECT 'written and not indexed: ' || txid FROM tx_inputs WHERE source_vout = 2 AND source_txid = ''")
            .fetch_all(store.pool())
            .await
            .unwrap();
    let (mut missing, mut asked) = (left, 0);
    for (txid, raw) in held {
        asked += 1;
        // Bytes a provider answered that are not the transaction's are noted.
        let own = Transaction::from_binary(&raw).ok();
        let Some(tx) = own.filter(|tx| tx.id() == txid) else {
            if !noted.contains(&txid) {
                missing.push(format!("no note of {txid}"));
            }
            continue;
        };
        for (vin, input) in tx.inputs().iter().enumerate() {
            let source = input.get_source_txid().unwrap().to_string();
            let vout = i64::from(input.source_output_index);
            let row = (source, vout, txid.clone(), vin as i64);
            if !indexed.contains(&row) {
                missing.push(format!("{row:?}"));
            }
        }
    }
    (missing, asked)
}

struct Device {
    store: StorageSqlx,
    wallet: W,
    /// The references of actions not signed yet.
    unsigned: Vec<Vec<u8>>,
}

/// One step at `at`; its name. Most may be refused: what they write counts.
async fn step(rng: &mut Rng, devices: &mut [Device; 2], at: usize, root: &PrivateKey) -> String {
    let identity = root.public_key().to_hex();
    let store = devices[at].store.clone();
    let txids: Vec<(String, String)> = sqlx::query_as(
        "SELECT txid, reference FROM transactions WHERE length(txid) > 0 ORDER BY transaction_id",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    let (txid, reference) = txids[rng.below(txids.len())].clone();
    let satoshis = 100 + 700 * rng.below(8) as u64;
    let what = rng.below(12);
    match what {
        0 => {
            let suffix = to_base64(&satoshis.to_le_bytes());
            fund(root, &devices[at].wallet, &suffix).await;
        }
        1..=3 => {
            let args = payment_of(satoshis, rng.below(2) == 0, true);
            let _ = devices[at].wallet.create_action(args, APP).await;
        }
        4 => {
            let args = payment_of(satoshis, true, false);
            if let Ok(made) = devices[at].wallet.create_action(args, APP).await {
                let made = made.signable_transaction.unwrap().reference;
                devices[at].unsigned.push(made);
            }
        }
        5 => {
            if let Some(reference) = devices[at].unsigned.pop() {
                let args = SignActionArgs {
                    spends: Default::default(),
                    reference: to_base64(&reference),
                    options: None,
                };
                let _ = devices[at].wallet.sign_action(args, APP).await;
            }
        }
        6 => {
            let _ = try_abort(&devices[at].wallet, &reference).await;
        }
        7 => seen(&store, &txid).await,
        8 => {
            let _ = store
                .ingest_merkle_proof(&txid, &path_of(&txid), HEIGHT, &"cc".repeat(32), None)
                .await;
        }
        9 => {
            let doubled = rng.below(2) == 0;
            let _ = MonitorStorage::mark_transaction_rejected(&store, &txid, doubled).await;
        }
        10 => sync(&store, &devices[1 - at].store, &identity).await,
        _ => {
            pass(&store, 60).await;
            let params = PurgeParams {
                max_age_days: 0,
                purge_completed: true,
                purge_failed: true,
            };
            MonitorStorage::un_fail(&store).await.unwrap();
            MonitorStorage::review_status(&store).await.unwrap();
            MonitorStorage::send_waiting_transactions(&store, Duration::ZERO)
                .await
                .unwrap();
            MonitorStorage::synchronize_transaction_statuses(&store)
                .await
                .unwrap();
            MonitorStorage::purge_data(&store, params).await.unwrap();
            store.make_available().await.unwrap();
        }
    }
    format!("{what} at {at} of {txid}")
}

async fn history(seed: u64) -> usize {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let root = PrivateKey::random();
    let identity = root.public_key().to_hex();
    let mut opened = Vec::new();
    for key in ["1", "2"] {
        let (store, wallet) = open(&root, key).await;
        opened.push(Device {
            store,
            wallet,
            unsigned: Vec::new(),
        });
    }
    let mut devices: [Device; 2] = opened.try_into().ok().unwrap();
    for suffix in SUFFIXES {
        fund(&root, &devices[0].wallet, suffix).await;
    }
    sync(&devices[0].store, &devices[1].store, &identity).await;
    let (mut done, mut asked) = (Vec::new(), 0);
    for _ in 0..STEPS {
        let at = rng.below(2);
        done.push(step(&mut rng, &mut devices, at, &root).await);
        for device in &devices {
            let (missing, of) = not_indexed(&device.store).await;
            assert!(missing.is_empty(), "seed {seed}: {missing:?}\n{done:#?}");
            asked += of;
        }
    }
    asked
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_write_indexes_its_own_rows() {
    let histories = (1..=HISTORIES).map(|seed| tokio::spawn(history(seed)));
    let mut asked = 0;
    for one in histories.collect::<Vec<_>>() {
        asked += one.await.unwrap();
    }
    assert!(asked > 1_000, "{asked} copies were read");
}
