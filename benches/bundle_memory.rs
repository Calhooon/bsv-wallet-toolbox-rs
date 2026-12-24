//! What a door holds in memory while it takes in a large bundle (#908).
//!
//! A measurement, no gate. For three shapes of a valid AtomicBEEF at each size
//! it prints the peak of live heap bytes a call adds, the call's time and what
//! the store file grew by; with `BUNDLE_WHERE=1`, the code that held the bytes
//! at the peak. How to run it and what is counted: `benches/README.md`.

#[path = "common/large_bundles.rs"]
mod large_bundles;
#[path = "common/live_heap.rs"]
mod live_heap;

use std::future::Future;
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bsv_rs::transaction::beef_stream::ChainTip;
use bsv_rs::transaction::{Beef, ChainTracker, ChainTrackerError};
use bsv_rs::wallet::{
    BasketInsertion, CreateActionArgs, CreateActionInput, CreateActionOptions, CreateActionOutput,
    InternalizeActionArgs, InternalizeOutput, Outpoint, ProtoWallet, WalletInterface,
    WalletPayment,
};
use bsv_wallet_toolbox_rs::services::mock::MockWalletServices;
use bsv_wallet_toolbox_rs::storage::{RequestSyncChunkArgs, StorageClient, SyncChunk, SyncOffset};
use bsv_wallet_toolbox_rs::{
    MonitorStorage, StorageSqlx, Wallet, WalletStorageSync, WalletStorageWriter,
};
use tempfile::TempDir;

use large_bundles::{Bundle, Shape, PREFIX, SUFFIX, TIP};
use live_heap::{sqlite_peak, sqlite_reset, Reading};

#[global_allocator]
static HEAP: live_heap::Counting = live_heap::Counting;

const ORIGINATOR: &str = "bench.local";
const MEGABYTE: usize = 1_000_000;

/// The entities a sync asks for, as the storage manager names them.
const ENTITIES: [&str; 12] = [
    "provenTx",
    "outputBasket",
    "outputTag",
    "txLabel",
    "transaction",
    "output",
    "txLabelMap",
    "outputTagMap",
    "certificate",
    "certificateField",
    "commission",
    "provenTxReq",
];

/// Every root stands: the proofs are synthetic, and nothing asks a network.
struct EveryRoot;

#[async_trait::async_trait]
impl ChainTracker for EveryRoot {
    async fn is_valid_root_for_height(&self, _: &str, _: u32) -> Result<bool, ChainTrackerError> {
        Ok(true)
    }

    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(TIP)
    }

    async fn mining_tip(&self) -> Result<Option<ChainTip>, ChainTrackerError> {
        #[allow(deprecated)]
        let tip = ChainTip::new(TIP, 1_700_000_000)
            .with_genesis_height(bsv_rs::block::ChainParams::mainnet().genesis_height)
            .with_csv_height(419_328);
        Ok(Some(tip))
    }
}

/// A wallet over a new store in a file of its own.
struct Host {
    wallet: Wallet<StorageSqlx, MockWalletServices>,
    file: PathBuf,
    _folder: TempDir,
}

impl Host {
    async fn new() -> Self {
        let folder = tempfile::tempdir().expect("a folder under TMPDIR");
        let file = folder.path().join("wallet.db");
        let root = large_bundles::wallet_key();
        let identity = root.public_key().to_hex();
        let store = StorageSqlx::open(file.to_str().expect("a UTF-8 path"))
            .await
            .expect("open");
        store
            .migrate("bundle-memory", &identity)
            .await
            .expect("migrate");
        store.make_available().await.expect("available");
        store
            .set_max_acceptable_proof_height(TIP)
            .await
            .expect("proof gate");
        store.set_chain_tracker(Arc::new(EveryRoot)).await;
        let wallet = Wallet::new(Some(root), store, MockWalletServices::new())
            .await
            .expect("wallet");
        Self {
            wallet,
            file,
            _folder: folder,
        }
    }

    /// The store file's bytes, its write-ahead log folded in first.
    async fn file_bytes(&self) -> u64 {
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .execute(self.wallet.storage().writer())
            .await
            .expect("checkpoint");
        let wal = self.file.with_extension("db-wal");
        size(&self.file) + size(&wal)
    }

    async fn receive(&self, args: InternalizeActionArgs) {
        let taken = self
            .wallet
            .internalize_action(args, Some(ORIGINATOR))
            .await
            .expect("the door takes the bundle");
        assert!(taken.accepted);
    }

    async fn close(self) {
        self.wallet.storage().pool().close().await;
        self.wallet.storage().writer().close().await;
    }
}

fn size(path: &Path) -> u64 {
    std::fs::metadata(path).map_or(0, |file| file.len())
}

/// One measured call.
struct Run {
    heap: Reading,
    sqlite: i64,
    time: Duration,
    growth: Option<u64>,
}

/// `call` alone, its arguments already live before it.
async fn measured<T>(call: impl Future<Output = T>) -> (T, Run) {
    sqlite_reset();
    live_heap::start();
    let started = Instant::now();
    let answer = call.await;
    let time = started.elapsed();
    let run = Run {
        heap: live_heap::read(),
        sqlite: sqlite_peak(),
        time,
        growth: None,
    };
    (answer, run)
}

fn payment(bundle: &Bundle) -> InternalizeActionArgs {
    let remittance = WalletPayment {
        derivation_prefix: PREFIX.into(),
        derivation_suffix: SUFFIX.into(),
        sender_identity_key: large_bundles::payer_key().public_key().to_hex(),
    };
    received(bundle, "wallet payment", Some(remittance), None)
}

fn insertion(bundle: &Bundle) -> InternalizeActionArgs {
    let remittance = BasketInsertion {
        basket: "received".into(),
        custom_instructions: None,
        tags: None,
    };
    received(bundle, "basket insertion", None, Some(remittance))
}

fn received(
    bundle: &Bundle,
    protocol: &str,
    payment_remittance: Option<WalletPayment>,
    insertion_remittance: Option<BasketInsertion>,
) -> InternalizeActionArgs {
    InternalizeActionArgs {
        tx: bundle.bytes.clone(),
        outputs: vec![InternalizeOutput {
            output_index: 0,
            protocol: protocol.into(),
            payment_remittance,
            insertion_remittance,
        }],
        description: "a large bundle".into(),
        labels: None,
        seek_permission: None,
    }
}

/// A deferred spend of the bundle's payment, the bundle as `inputBEEF`.
fn spend(bundle: &Bundle) -> CreateActionArgs {
    CreateActionArgs {
        description: "spend from a large bundle".into(),
        input_beef: Some(bundle.bytes.clone()),
        inputs: Some(vec![CreateActionInput {
            outpoint: Outpoint::new(bsv_rs::Txid::from_wire_bytes(bundle.txid), 0),
            input_description: "the payment".into(),
            unlocking_script: None,
            unlocking_script_length: Some(108),
            sequence_number: None,
        }]),
        outputs: Some(vec![CreateActionOutput {
            locking_script: vec![0x51],
            satoshis: 1_000,
            output_description: "an output".into(),
            basket: None,
            custom_instructions: None,
            tags: None,
        }]),
        lock_time: None,
        version: None,
        labels: None,
        options: Some(CreateActionOptions {
            sign_and_process: Some(false),
            no_send: Some(true),
            ..Default::default()
        }),
    }
}

async fn receive(args: InternalizeActionArgs) -> Run {
    let host = Host::new().await;
    let before = host.file_bytes().await;
    let ((), mut run) = measured(host.receive(args)).await;
    run.growth = Some(host.file_bytes().await.saturating_sub(before));
    assert_eq!(host.wallet.services().call_count("post_beef"), 1);
    host.close().await;
    run
}

async fn create(bundle: &Bundle) -> Run {
    let host = Host::new().await;
    let args = spend(bundle);
    let before = host.file_bytes().await;
    let call = host.wallet.create_action(args, Some(ORIGINATOR));
    let (made, mut run) = measured(call).await;
    let made = made.expect("the door takes the inputBEEF");
    assert!(made.signable_transaction.is_some());
    run.growth = Some(host.file_bytes().await.saturating_sub(before));
    host.close().await;
    run
}

/// The library's own parse, the parsed bundle dropped after the reading.
async fn parse(bundle: &Bundle) -> Run {
    let (beef, run) = measured(async { Beef::from_binary(&bundle.bytes) }).await;
    drop(beef.expect("parses"));
    run
}

/// The storage manager's own request (`managers/storage_manager.rs`).
fn chunk_request(identity: &str) -> RequestSyncChunkArgs {
    RequestSyncChunkArgs {
        from_storage_identity_key: identity.into(),
        to_storage_identity_key: "02".repeat(33),
        identity_key: identity.into(),
        since: None,
        max_rough_size: 100_000,
        max_items: 1000,
        offsets: ENTITIES
            .map(|name| SyncOffset {
                name: name.into(),
                offset: 0,
            })
            .to_vec(),
    }
}

/// The rows of a chunk, in the order of [`ENTITIES`].
fn rows_of(chunk: &SyncChunk) -> [usize; 12] {
    fn rows<T>(of: &Option<Vec<T>>) -> usize {
        of.as_ref().map_or(0, Vec::len)
    }
    [
        rows(&chunk.proven_txs),
        rows(&chunk.output_baskets),
        rows(&chunk.output_tags),
        rows(&chunk.tx_labels),
        rows(&chunk.transactions),
        rows(&chunk.outputs),
        rows(&chunk.tx_label_maps),
        rows(&chunk.output_tag_maps),
        rows(&chunk.certificates),
        rows(&chunk.certificate_fields),
        rows(&chunk.commissions),
        rows(&chunk.proven_tx_reqs),
    ]
}

fn carries(chunk: &SyncChunk, bundle: &Bundle) -> bool {
    chunk.proven_tx_reqs.iter().flatten().any(|request| {
        request
            .input_beef
            .as_ref()
            .is_some_and(|held| held.len() == bundle.bytes.len())
    })
}

/// The four calls of a sync: the store's two, then the storage client's two
/// against a loopback server that holds no answer in memory. Beside them, the
/// client's words where it refused the answer (it reads 16 MiB of one).
async fn sync(bundle: &Bundle) -> ([Run; 4], Option<String>) {
    let source = Host::new().await;
    source.receive(insertion(bundle)).await;
    let identity = source.wallet.identity_key().to_string();
    let mut request = chunk_request(&identity);

    let target = Host::new().await;
    // As the manager asks: chunk after chunk, each written before the next.
    let (request, chunk, get) = loop {
        let call = source.wallet.storage().get_sync_chunk(request.clone());
        let (chunk, get) = measured(call).await;
        let chunk = chunk.expect("a chunk");
        if carries(&chunk, bundle) {
            break (request, chunk, get);
        }
        let mut carried = 0;
        for (offset, rows) in request.offsets.iter_mut().zip(rows_of(&chunk)) {
            offset.offset += rows as u32;
            carried += rows;
        }
        assert!(carried > 0, "a chunk holds the bundle");
        let store = target.wallet.storage();
        let written = store.process_sync_chunk(request.clone(), chunk).await;
        written.expect("an earlier chunk is written");
    };

    let folder = tempfile::tempdir().expect("a folder under TMPDIR");
    let answer = folder.path().join("answer.json");
    let file = std::fs::File::create(&answer).expect("the answer's file");
    serde_json::to_writer(std::io::BufWriter::new(file), &chunk).expect("written");

    let before = target.file_bytes().await;
    let call = target
        .wallet
        .storage()
        .process_sync_chunk(request.clone(), chunk.clone());
    let (written, mut process) = measured(call).await;
    assert!(written.expect("the chunk is written").inserts > 0);
    process.growth = Some(target.file_bytes().await.saturating_sub(before));

    let peer = ProtoWallet::new(Some(large_bundles::wallet_key()));
    let mut client = StorageClient::new_unauthenticated(peer, serve(answer));
    client.set_timeout(Duration::from_secs(300));
    let (read, client_get) = measured(client.get_sync_chunk(request.clone())).await;
    let refused = match read {
        Ok(read) => {
            assert!(carries(&read, bundle));
            None
        }
        Err(refusal) => Some(refusal.to_string()),
    };
    let (sent, client_process) = measured(client.process_sync_chunk(request, chunk)).await;
    sent.expect("the chunk is sent");

    source.close().await;
    target.close().await;
    ([get, process, client_get, client_process], refused)
}

/// A loopback server on a thread of its own: a request is read through one
/// small buffer and `getSyncChunk` answered from the file at `answer`, so what
/// is counted is the client's alone. It ends with the process.
fn serve(answer: PathBuf) -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a loopback port");
    let url = format!("http://{}", listener.local_addr().expect("address"));
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            // A client that stops reading at its bound closes the connection.
            if let Err(fault) = answer_one(stream.expect("a connection"), &answer) {
                assert!(
                    matches!(
                        fault.kind(),
                        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset
                    ),
                    "{fault}"
                );
            }
        }
    });
    url
}

fn answer_one(mut stream: std::net::TcpStream, answer: &Path) -> std::io::Result<()> {
    let mut part = vec![0u8; 1 << 16];
    // The head and the first bytes of the body, which name the method.
    let mut start = Vec::new();
    let (head, length) = loop {
        let read = stream.read(&mut part)?;
        if read == 0 {
            return Ok(());
        }
        start.extend_from_slice(&part[..read]);
        let Some(end) = start.windows(4).position(|at| at == b"\r\n\r\n") else {
            continue;
        };
        let text = String::from_utf8_lossy(&start[..end]).to_lowercase();
        let length = text
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .and_then(|length| length.parse::<usize>().ok())
            .expect("a content length");
        if start.len() - end - 4 >= length.min(256) {
            break (end + 4, length);
        }
    };
    let body = &start[head..];
    let get = body.windows(12).take(256).any(|at| at == b"getSyncChunk");
    // The request's id is its last field.
    let mut tail = body[body.len().saturating_sub(64)..].to_vec();
    let mut left = length - body.len();
    while left > 0 {
        let read = stream.read(&mut part)?;
        if read == 0 {
            return Ok(());
        }
        left -= read;
        tail.extend_from_slice(&part[read.saturating_sub(64)..read]);
        tail.drain(..tail.len().saturating_sub(64));
    }
    let tail = String::from_utf8_lossy(&tail).into_owned();
    let id = tail.rsplit("\"id\":").next().unwrap_or_default();
    let id: String = id.chars().take_while(char::is_ascii_digit).collect();
    let open = format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":");
    let small = br#"{"done":true,"maxUpdatedAt":null,"updates":0,"inserts":1,"error":null}"#;
    let result = if get {
        size(answer)
    } else {
        small.len() as u64
    };
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{open}",
        open.len() as u64 + result + 1
    )?;
    if get {
        std::io::copy(&mut std::fs::File::open(answer)?, &mut stream)?;
    } else {
        stream.write_all(small)?;
    }
    stream.write_all(b"}")
}

const HEAD: &str = "| Call | Shape | Transactions | Bundle MB | Peak heap MB | Peak / bundle | \
     Kept after MB | SQLite peak MB | Time ms (middle) | File growth MB |\n\
     |---|---|---|---|---|---|---|---|---|---|";

fn megabytes(bytes: f64) -> f64 {
    bytes / MEGABYTE as f64
}

/// The middle of the runs, each column by itself; the peaks' spread is told
/// apart where it passes one part in a hundred.
fn report(call: &str, bundle: &Bundle, runs: &[Run]) {
    let middle = |of: &dyn Fn(&Run) -> f64| {
        let mut all: Vec<f64> = runs.iter().map(of).collect();
        all.sort_by(f64::total_cmp);
        (all[all.len() / 2], all[0], all[all.len() - 1])
    };
    let (peak, low, high) = middle(&|run| run.heap.peak as f64);
    let spread = if high - low > peak / 100.0 {
        format!(" ({:.1} to {:.1})", megabytes(low), megabytes(high))
    } else {
        String::new()
    };
    let growth = match runs[0].growth {
        Some(_) => format!(
            "{:.2}",
            megabytes(middle(&|run| run.growth.unwrap_or_default() as f64).0)
        ),
        None => "-".into(),
    };
    println!(
        "| {call} | {} | {} | {:.2} | {:.2}{spread} | {:.2} | {:.2} | {:.2} | {:.1} | {growth} |",
        bundle.shape.name(),
        bundle.transactions,
        megabytes(bundle.bytes.len() as f64),
        megabytes(peak),
        peak / bundle.bytes.len() as f64,
        megabytes(middle(&|run| run.heap.kept as f64).0),
        megabytes(middle(&|run| run.sqlite as f64).0),
        middle(&|run| run.time.as_secs_f64() * 1e3).0,
    );
}

/// The call run once more, the holders of its bytes recorded on the way to
/// the peak it was just seen to reach.
async fn report_holders<F: Future>(call: &str, bundle: &Bundle, runs: &[Run], again: F) {
    if std::env::var_os("BUNDLE_WHERE").is_none() {
        return;
    }
    let peak = runs.iter().map(|run| run.heap.peak).min().expect("a run");
    live_heap::record_at(peak - peak / 200);
    again.await;
    println!("\n{call}, {}: held at the peak", bundle.shape.name());
    for holder in live_heap::holders(12) {
        println!("  {:9.2} MB  {}", megabytes(holder.bytes as f64), holder.at);
    }
    println!();
}

fn listed(name: &str, default: &str) -> Vec<String> {
    let value = std::env::var(name).unwrap_or_else(|_| default.into());
    value.split(',').map(|part| part.trim().into()).collect()
}

async fn all() {
    let number = |text: String| text.parse::<usize>().expect("a whole number");
    let runs = number(listed("BUNDLE_RUNS", "9").remove(0)).max(1);
    let calls = listed("BUNDLE_CALLS", "payment,insertion,create,parse,sync");
    let wanted = |call: &str| calls.iter().any(|named| named == call);
    println!("{HEAD}");
    for size in listed("BUNDLE_MB", "10").into_iter().map(number) {
        for shape in listed("BUNDLE_SHAPES", "large,deep,wide") {
            let bundle = large_bundles::build(Shape::named(&shape), size * MEGABYTE);
            // `$run` is evaluated afresh for each run and for the record.
            macro_rules! rows {
                ($name:expr, $run:expr) => {{
                    let mut taken = Vec::with_capacity(runs);
                    for _ in 0..runs {
                        taken.push($run.await);
                    }
                    report($name, &bundle, &taken);
                    report_holders($name, &bundle, &taken, async { $run.await }).await;
                }};
            }
            if wanted("payment") {
                rows!("internalizeAction, payment", receive(payment(&bundle)));
            }
            if wanted("insertion") {
                rows!("internalizeAction, insertion", receive(insertion(&bundle)));
            }
            if wanted("create") {
                rows!("createAction, inputBEEF", create(&bundle));
            }
            if wanted("parse") {
                rows!("Beef::from_binary alone", parse(&bundle));
            }
            if wanted("sync") {
                let mut taken: [Vec<Run>; 4] = Default::default();
                let mut refused = None;
                for _ in 0..runs {
                    let (four, refusal) = sync(&bundle).await;
                    refused = refusal;
                    for (runs, run) in taken.iter_mut().zip(four) {
                        runs.push(run);
                    }
                }
                let names = [
                    "store getSyncChunk",
                    "store processSyncChunk",
                    "client getSyncChunk",
                    "client processSyncChunk",
                ];
                for (name, runs) in names.iter().zip(&taken) {
                    report(name, &bundle, runs);
                }
                if let Some(refusal) = refused {
                    println!("\nclient getSyncChunk, {shape}: refused, {refusal}\n");
                }
            }
        }
    }
}

fn main() {
    tokio::runtime::Runtime::new()
        .expect("runtime")
        .block_on(all());
}
