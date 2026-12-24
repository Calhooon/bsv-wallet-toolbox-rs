//! Valid AtomicBEEFs of a chosen size, in three shapes. Every key, parent and
//! block is synthetic; every spend is signed and passes the door's scripts.
//! The bytes are written here, not by `bsv-rs`, so a bundle of a hundred
//! thousand transactions is built in seconds.

use bsv_rs::primitives::{hash160, sha256d, PrivateKey};
use bsv_rs::transaction::{MerkleHash, MerklePath, MerklePathLeaf};
use bsv_rs::wallet::{Counterparty, KeyDeriverApi, ProtoWallet, Protocol, SecurityLevel};

pub const PREFIX: &str = "YmVuY2gtcHJlZml4";
pub const SUFFIX: &str = "YmVuY2gtc3VmZml4";
/// After Genesis, so the spends are judged under the live rules.
pub const TIP: u32 = 900_100;
/// The levels of a merkle path in a block of about 4,000 transactions.
const LEVELS: usize = 12;
const COIN: u64 = 1_000_000_000;

#[derive(Clone, Copy)]
pub enum Shape {
    /// One large transaction, a data output beside the payment, on a proven
    /// parent.
    Large,
    /// A chain of small unproven transactions that ends in the payment, the
    /// first on a proven parent.
    Deep,
    /// The payment spends many inputs, each of its own proven transaction, in
    /// a block of its own.
    Wide,
}

impl Shape {
    pub fn named(name: &str) -> Self {
        match name {
            "large" => Self::Large,
            "deep" => Self::Deep,
            "wide" => Self::Wide,
            other => panic!("no shape {other}: large, deep or wide"),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Large => "large",
            Self::Deep => "deep",
            Self::Wide => "wide",
        }
    }
}

pub struct Bundle {
    pub shape: Shape,
    pub bytes: Vec<u8>,
    /// The payment, in wire order.
    pub txid: [u8; 32],
    pub transactions: usize,
}

pub fn wallet_key() -> PrivateKey {
    key(1)
}

pub fn payer_key() -> PrivateKey {
    key(2)
}

fn key(number: u8) -> PrivateKey {
    PrivateKey::from_hex(&format!("{number:064x}")).expect("a key")
}

fn p2pkh(public_key: &[u8]) -> Vec<u8> {
    [&[0x76, 0xa9, 0x14][..], &hash160(public_key), &[0x88, 0xac]].concat()
}

/// The lock of a BRC-29 payment from the payer to the wallet.
fn payment_lock() -> Vec<u8> {
    let payer = ProtoWallet::new(Some(payer_key()));
    let to = payer
        .key_deriver()
        .derive_public_key(
            &Protocol::new(SecurityLevel::Counterparty, "3241645161d8"),
            &format!("{PREFIX} {SUFFIX}"),
            &Counterparty::Other(wallet_key().public_key()),
            false,
        )
        .expect("the payment's key");
    p2pkh(&to.to_compressed())
}

fn number(out: &mut Vec<u8>, value: usize) {
    match value {
        0..=0xfc => out.push(value as u8),
        0xfd..=0xffff => {
            out.push(0xfd);
            out.extend((value as u16).to_le_bytes());
        }
        _ => {
            out.push(0xfe);
            out.extend(u32::try_from(value).expect("a size").to_le_bytes());
        }
    }
}

fn output(satoshis: u64, script: &[u8]) -> Vec<u8> {
    let mut out = satoshis.to_le_bytes().to_vec();
    number(&mut out, script.len());
    out.extend(script);
    out
}

fn transaction(inputs: &[([u8; 32], u32, Vec<u8>)], outputs: &[Vec<u8>]) -> Vec<u8> {
    let mut raw = 1u32.to_le_bytes().to_vec();
    number(&mut raw, inputs.len());
    for (txid, vout, script) in inputs {
        raw.extend(txid);
        raw.extend(vout.to_le_bytes());
        number(&mut raw, script.len());
        raw.extend(script);
        raw.extend(u32::MAX.to_le_bytes());
    }
    number(&mut raw, outputs.len());
    raw.extend(outputs.concat());
    raw.extend(0u32.to_le_bytes());
    raw
}

/// The payer: it holds every coin of the bundles and signs their spends.
struct Payer {
    key: PrivateKey,
    public: Vec<u8>,
    lock: Vec<u8>,
}

impl Payer {
    fn new() -> Self {
        let key = payer_key();
        let public = key.public_key().to_compressed().to_vec();
        let lock = p2pkh(&public);
        Self { key, public, lock }
    }

    /// A spend of output 0 of each of `coins`, signed ALL|FORKID. What the
    /// inputs share is hashed once.
    fn spend(&self, coins: &[([u8; 32], u64)], outputs: &[Vec<u8>]) -> Vec<u8> {
        let (mut prevouts, mut sequences) = (Vec::new(), Vec::new());
        for (txid, _) in coins {
            prevouts.extend(txid);
            prevouts.extend([0; 4]);
            sequences.extend(u32::MAX.to_le_bytes());
        }
        let shared = [sha256d(&prevouts), sha256d(&sequences)].concat();
        let hashed_outputs = sha256d(&outputs.concat());
        let inputs: Vec<_> = coins
            .iter()
            .map(|(txid, satoshis)| {
                let mut image = 1u32.to_le_bytes().to_vec();
                image.extend(&shared);
                image.extend(txid);
                image.extend([0; 4]);
                number(&mut image, self.lock.len());
                image.extend(&self.lock);
                image.extend(satoshis.to_le_bytes());
                image.extend(u32::MAX.to_le_bytes());
                image.extend(hashed_outputs);
                image.extend(0u32.to_le_bytes());
                image.extend(0x41u32.to_le_bytes());
                let mut signature = self.key.sign(&sha256d(&image)).expect("signed").to_der();
                signature.push(0x41);
                let mut script = vec![signature.len() as u8];
                script.extend(signature);
                script.push(self.public.len() as u8);
                script.extend(&self.public);
                (*txid, 0, script)
            })
            .collect();
        transaction(&inputs, outputs)
    }

    /// A mined transaction that pays the payer, told apart by `tag`, and its
    /// merkle path in the block at `height`.
    fn proven(&self, tag: u32, height: u32) -> (Vec<u8>, Vec<u8>) {
        let mut from = [0x11; 32];
        from[..4].copy_from_slice(&tag.to_le_bytes());
        let raw = transaction(&[(from, 7, vec![0x00])], &[output(COIN, &self.lock)]);
        let mut path = vec![vec![
            leaf(0, &[tag.to_le_bytes(), [0; 4]].concat()),
            MerklePathLeaf::new_txid(1, bsv_rs::Txid::from_wire_bytes(sha256d(&raw))),
        ]];
        for level in 1..LEVELS as u32 {
            path.push(vec![leaf(
                1,
                &[tag.to_le_bytes(), level.to_le_bytes()].concat(),
            )]);
        }
        let path = MerklePath::new(height, path).expect("a path");
        (raw, path.to_binary().expect("a path writes"))
    }
}

fn leaf(offset: u64, seed: &[u8]) -> MerklePathLeaf {
    MerklePathLeaf::new(offset, MerkleHash::from_wire_bytes(sha256d(seed)))
}

/// The transactions of a BEEF V2, each with the index of its path if mined.
struct Writer {
    paths: Vec<u8>,
    path_count: usize,
    entries: Vec<u8>,
    transactions: usize,
    last: [u8; 32],
}

impl Writer {
    fn new(size: usize) -> Self {
        Self {
            paths: Vec::new(),
            path_count: 0,
            entries: Vec::with_capacity(size),
            transactions: 0,
            last: [0; 32],
        }
    }

    fn mined(&mut self, (raw, path): (Vec<u8>, Vec<u8>)) -> [u8; 32] {
        self.entries.push(1);
        number(&mut self.entries, self.path_count);
        self.paths.extend(path);
        self.path_count += 1;
        self.add(&raw)
    }

    fn unmined(&mut self, raw: &[u8]) -> [u8; 32] {
        self.entries.push(0);
        self.add(raw)
    }

    fn add(&mut self, raw: &[u8]) -> [u8; 32] {
        self.entries.extend(raw);
        self.transactions += 1;
        self.last = sha256d(raw);
        self.last
    }

    /// The AtomicBEEF of the last transaction written.
    fn finish(self, shape: Shape) -> Bundle {
        let mut bytes = vec![1, 1, 1, 1];
        bytes.extend(self.last);
        bytes.extend([0x02, 0x00, 0xbe, 0xef]);
        number(&mut bytes, self.path_count);
        bytes.extend(&self.paths);
        number(&mut bytes, self.transactions);
        bytes.extend(&self.entries);
        bytes.shrink_to_fit();
        Bundle {
            shape,
            bytes,
            txid: self.last,
            transactions: self.transactions,
        }
    }
}

/// A bundle of about `size` bytes whose output 0 pays the wallet.
pub fn build(shape: Shape, size: usize) -> Bundle {
    let payer = Payer::new();
    let pay = output(10_000, &payment_lock());
    let mut beef = Writer::new(size);
    match shape {
        Shape::Large => {
            let parent = beef.mined(payer.proven(0, TIP - 100));
            let mut data = vec![0x00, 0x6a, 0x4e];
            data.extend(u32::try_from(size).expect("a size").to_le_bytes());
            data.extend((0..=250u8).cycle().take(size));
            beef.unmined(&payer.spend(&[(parent, COIN)], &[pay, output(0, &data)]));
        }
        Shape::Deep => {
            let mut parent = beef.mined(payer.proven(0, TIP - 100));
            let mut value = COIN;
            while beef.entries.len() < size {
                let next = output(value - 20, &payer.lock);
                parent = beef.unmined(&payer.spend(&[(parent, value)], &[next]));
                value -= 20;
            }
            beef.unmined(&payer.spend(&[(parent, value)], &[pay]));
        }
        Shape::Wide => {
            // An input and its signature: 148 bytes, 147 for some.
            let (raw, path) = payer.proven(0, TIP - 100);
            let count = size / (raw.len() + 3 + path.len() + 148);
            let coins: Vec<_> = (0..count as u32)
                .map(|tag| (beef.mined(payer.proven(tag, TIP - 100 - tag)), COIN))
                .collect();
            beef.unmined(&payer.spend(&coins, &[pay]));
        }
    }
    beef.finish(shape)
}
