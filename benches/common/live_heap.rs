//! A counting global allocator: the bytes live, their peak, and on request
//! which code held them when a chosen level was reached.
//!
//! Counted: every byte asked of Rust's allocator by any thread, by the size
//! asked for. A buffer that grows in place or by a move is counted at its new
//! size alone. Not counted: SQLite, which asks C's allocator and keeps its own
//! count ([`sqlite_peak`]), thread stacks, and what the allocator adds.

use std::alloc::{GlobalAlloc, Layout, System};
use std::backtrace::Backtrace;
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::SeqCst};
use std::sync::Mutex;

pub struct Counting;

static LIVE: AtomicI64 = AtomicI64::new(0);
static PEAK: AtomicI64 = AtomicI64::new(0);
static BASE: AtomicI64 = AtomicI64::new(0);

/// The level above the base at which the next call's holders are kept.
static LEVEL: AtomicI64 = AtomicI64::new(0);
static RECORDING: AtomicBool = AtomicBool::new(false);
static RECORD: Mutex<Option<Record>> = Mutex::new(None);

thread_local! {
    /// The recorder's own allocations are neither counted nor recorded.
    static OWN: Cell<bool> = const { Cell::new(false) };
}

const DEPTH: usize = 64;

extern "C" {
    fn backtrace(frames: *mut *mut std::ffi::c_void, size: std::ffi::c_int) -> std::ffi::c_int;
    fn sqlite3_memory_used() -> i64;
    fn sqlite3_memory_highwater(reset: std::ffi::c_int) -> i64;
}

#[derive(Default)]
struct Record {
    /// Each live block taken since the start: its size and its stack.
    blocks: HashMap<usize, (i64, u64)>,
    stacks: HashMap<u64, (i64, Backtrace)>,
    at_level: Vec<(i64, u64)>,
    reached: bool,
}

pub struct Reading {
    /// The most live at once, above what was live at [`start`].
    pub peak: i64,
    /// What is still live above that when the call has answered.
    pub kept: i64,
}

pub struct Holder {
    pub bytes: i64,
    pub at: String,
}

fn own<T>(work: impl FnOnce() -> T) -> T {
    let before = OWN.replace(true);
    let done = work();
    OWN.set(before);
    done
}

fn taken(block: *mut u8, size: usize) {
    if block.is_null() || OWN.get() {
        return;
    }
    let size = size as i64;
    let live = LIVE.fetch_add(size, SeqCst) + size;
    PEAK.fetch_max(live, SeqCst);
    if RECORDING.load(SeqCst) {
        own(|| record(block as usize, size, live));
    }
}

fn record(block: usize, size: i64, live: i64) {
    let mut frames = [std::ptr::null_mut(); DEPTH];
    // SAFETY: `frames` holds DEPTH pointers.
    let depth = unsafe { backtrace(frames.as_mut_ptr(), DEPTH as i32) };
    let stack = frames[..depth.max(0) as usize]
        .iter()
        .fold(0xcbf2_9ce4_8422_2325u64, |hash, frame| {
            (hash ^ *frame as u64).wrapping_mul(0x0100_0000_01b3)
        });
    let mut kept = RECORD.lock().unwrap_or_else(|held| held.into_inner());
    let Some(kept) = kept.as_mut() else { return };
    kept.blocks.insert(block, (size, stack));
    kept.stacks
        .entry(stack)
        .or_insert_with(|| (0, Backtrace::force_capture()))
        .0 += size;
    if !kept.reached && live - BASE.load(SeqCst) >= LEVEL.load(SeqCst) {
        kept.reached = true;
        kept.at_level = kept
            .stacks
            .iter()
            .map(|(stack, (bytes, _))| (*bytes, *stack))
            .collect();
    }
}

fn freed(block: *mut u8, size: usize) {
    if OWN.get() {
        return;
    }
    LIVE.fetch_sub(size as i64, SeqCst);
    if RECORDING.load(SeqCst) {
        own(|| {
            let mut kept = RECORD.lock().unwrap_or_else(|held| held.into_inner());
            let Some(kept) = kept.as_mut() else { return };
            if let Some((size, stack)) = kept.blocks.remove(&(block as usize)) {
                if let Some(held) = kept.stacks.get_mut(&stack) {
                    held.0 -= size;
                }
            }
        });
    }
}

// SAFETY: every call goes to `System` with the caller's own arguments.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let block = System.alloc(layout);
        taken(block, layout.size());
        block
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let block = System.alloc_zeroed(layout);
        taken(block, layout.size());
        block
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        // Ahead of the free: another thread may be handed the address.
        freed(block, layout.size());
        System.dealloc(block, layout);
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        freed(block, layout.size());
        let moved = System.realloc(block, layout, size);
        if moved.is_null() {
            taken(block, layout.size());
        } else {
            taken(moved, size);
        }
        moved
    }
}

/// The holders are kept when the next measured call first reaches `level`.
pub fn record_at(level: i64) {
    LEVEL.store(level, SeqCst);
    own(|| *RECORD.lock().expect("the record") = Some(Record::default()));
}

/// The start of a measured call.
pub fn start() {
    let live = LIVE.load(SeqCst);
    BASE.store(live, SeqCst);
    PEAK.store(live, SeqCst);
    let asked = RECORD.lock().expect("the record").is_some();
    RECORDING.store(asked, SeqCst);
}

/// The end of a measured call.
pub fn read() -> Reading {
    RECORDING.store(false, SeqCst);
    let base = BASE.load(SeqCst);
    Reading {
        peak: PEAK.load(SeqCst) - base,
        kept: LIVE.load(SeqCst) - base,
    }
}

/// The recorded level's holders by the code nearest the allocation, the
/// largest first: at most `most` of them, then what the others held together.
pub fn holders(most: usize) -> Vec<Holder> {
    own(|| {
        let record = RECORD.lock().expect("the record").take();
        let Some(record) = record else {
            return Vec::new();
        };
        let mut by_place: HashMap<String, i64> = HashMap::new();
        for (bytes, stack) in &record.at_level {
            if *bytes != 0 {
                *by_place.entry(place(&record.stacks[stack].1)).or_default() += bytes;
            }
        }
        let mut held: Vec<Holder> = by_place
            .into_iter()
            .map(|(at, bytes)| Holder { bytes, at })
            .collect();
        held.sort_by_key(|holder| std::cmp::Reverse(holder.bytes));
        let total = held.iter().map(|holder| holder.bytes).sum();
        let rest = held.iter().skip(most).map(|holder| holder.bytes).sum();
        held.truncate(most);
        held.push(Holder {
            bytes: rest,
            at: "every other place".into(),
        });
        held.push(Holder {
            bytes: total,
            at: "all of them".into(),
        });
        held
    })
}

/// The four innermost frames that lie in this crate, `bsv-rs` or a crate of
/// the registry, as file and line.
fn place(stack: &Backtrace) -> String {
    let text = stack.to_string();
    let mut frames: Vec<&str> = Vec::new();
    for line in text.lines() {
        let Some(at) = line.trim().strip_prefix("at ") else {
            continue;
        };
        let at = match at.split_once("/registry/src/") {
            Some((_, inside)) => inside.split_once('/').map_or(inside, |(_, path)| path),
            None if at.contains("/rustc/") || at.contains("live_heap.rs") => continue,
            None if at.contains("/rust/deps/") || at.contains("/library/") => continue,
            None if at.contains("/benches/") => continue,
            None => at.rsplit_once("/src/").map_or(at, |(_, path)| path),
        };
        if frames.last() != Some(&at) {
            frames.push(at);
        }
    }
    // The nearest two, and the nearest two of this crate.
    let ours = frames
        .iter()
        .filter(|at| !at.contains("/src/"))
        .take(2)
        .copied();
    let mut named: Vec<&str> = frames.iter().take(2).copied().collect();
    for at in ours {
        if !named.contains(&at) {
            named.push(at);
        }
    }
    if named.is_empty() {
        return "a frame with no line".into();
    }
    named.join(" < ")
}

/// SQLite's own peak from here, above what it holds now.
pub fn sqlite_reset() {
    // SAFETY: SQLite's memory counters, callable from any thread.
    unsafe {
        sqlite3_memory_highwater(1);
        SQLITE_BASE.store(sqlite3_memory_used(), SeqCst);
    }
}

pub fn sqlite_peak() -> i64 {
    // SAFETY: as above.
    unsafe { sqlite3_memory_highwater(0) - SQLITE_BASE.load(SeqCst) }
}

static SQLITE_BASE: AtomicI64 = AtomicI64::new(0);
