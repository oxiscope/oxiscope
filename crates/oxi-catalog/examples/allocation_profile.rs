//! Isolated phase probe, not a server throughput benchmark.
//! Run release builds separately in `allocation` and `timing` modes.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    hint::black_box,
    io::Write,
    time::Instant,
};

use flate2::{Compression, write::GzEncoder};
use oxi_catalog::Store;
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Clone, Copy, Default, Serialize, Debug)]
struct Counts {
    allocation_calls: u64,
    reallocation_calls: u64,
    deallocation_calls: u64,
    allocated_bytes: u64,
    freed_bytes: u64,
    live_delta_bytes: i64,
    peak_live_delta_bytes: i64,
}

impl Counts {
    fn change(&mut self, allocated: usize, freed: usize) {
        self.allocated_bytes += allocated as u64;
        self.freed_bytes += freed as u64;
        self.live_delta_bytes += allocated as i64 - freed as i64;
        self.peak_live_delta_bytes = self.peak_live_delta_bytes.max(self.live_delta_bytes);
    }
    fn merge(&mut self, other: Self) {
        self.allocation_calls += other.allocation_calls;
        self.reallocation_calls += other.reallocation_calls;
        self.deallocation_calls += other.deallocation_calls;
        self.allocated_bytes += other.allocated_bytes;
        self.freed_bytes += other.freed_bytes;
        self.live_delta_bytes += other.live_delta_bytes;
        self.peak_live_delta_bytes = self.peak_live_delta_bytes.max(other.peak_live_delta_bytes);
    }
}
thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static COUNTS: Cell<Counts> = const { Cell::new(Counts {
        allocation_calls: 0, reallocation_calls: 0, deallocation_calls: 0,
        allocated_bytes: 0, freed_bytes: 0, live_delta_bytes: 0, peak_live_delta_bytes: 0,
    }) };
}
fn record(f: impl FnOnce(&mut Counts)) {
    let _ = ACTIVE.try_with(|active| {
        if active.get() {
            let _ = COUNTS.try_with(|slot| {
                let mut value = slot.get();
                f(&mut value);
                slot.set(value);
            });
        }
    });
}
struct Allocator;
// SAFETY: every operation delegates unchanged pointers/layouts to System;
// thread-local instrumentation does not allocate or retain allocator pointers.
unsafe impl GlobalAlloc for Allocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            record(|c| {
                c.allocation_calls += 1;
                c.change(layout.size(), 0);
            });
        }
        pointer
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            record(|c| {
                c.allocation_calls += 1;
                c.change(layout.size(), 0);
            });
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        record(|c| {
            c.deallocation_calls += 1;
            c.change(0, layout.size());
        });
        unsafe { System.dealloc(pointer, layout) };
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let result = unsafe { System.realloc(pointer, layout, size) };
        if !result.is_null() {
            record(|c| {
                c.reallocation_calls += 1;
                c.change(size, layout.size());
            });
        }
        result
    }
}
#[global_allocator]
static ALLOCATOR: Allocator = Allocator;

struct Scope;
impl Drop for Scope {
    fn drop(&mut self) {
        ACTIVE.with(|a| a.set(false));
    }
}
#[derive(Clone, Copy, Default, Serialize)]
struct SqliteMemory {
    first_before_bytes: i64,
    last_after_bytes: i64,
    maximum_absolute_peak_bytes: i64,
}
struct Sample {
    rust: Counts,
    sqlite: SqliteMemory,
}
fn measure<T>(enabled: bool, f: impl FnOnce() -> T) -> (T, u128, Sample) {
    ACTIVE.with(|a| assert!(!a.get(), "nested allocation scope"));
    COUNTS.with(|c| c.set(Counts::default()));
    // SQLite's own allocator is outside Rust GlobalAlloc. These APIs are
    // thread-safe but process-global; this probe runs phases on one thread.
    let before = unsafe { rusqlite::ffi::sqlite3_memory_used() };
    unsafe { rusqlite::ffi::sqlite3_memory_highwater(1) };
    ACTIVE.with(|a| a.set(enabled));
    let scope = Scope;
    let start = Instant::now();
    let result = f();
    let elapsed = start.elapsed().as_nanos();
    drop(scope);
    let after = unsafe { rusqlite::ffi::sqlite3_memory_used() };
    let peak = unsafe { rusqlite::ffi::sqlite3_memory_highwater(0) };
    (
        result,
        elapsed,
        Sample {
            rust: COUNTS.with(Cell::get),
            sqlite: SqliteMemory {
                first_before_bytes: before,
                last_after_bytes: after,
                maximum_absolute_peak_bytes: peak,
            },
        },
    )
}

fn fixture(size: usize, id: usize) -> Value {
    let mut event = json!({
        "event_id": format!("{id:032x}"), "platform":"javascript", "level":"error",
        "release":"example@1.0.0", "environment":"benchmark", "timestamp":1700000000,
        "exception":{"values":[{"type":"TypeError","value":"request failed",
            "stacktrace":{"frames":[
                {"filename":"src/api.ts","function":"request","lineno":42,"in_app":true},
                {"filename":"src/main.ts","function":"handle","lineno":17,"in_app":true}
            ]}}]},
        "breadcrumbs":[{"category":"http","message":"GET /example","level":"info"},
            {"category":"app","message":"processing request","level":"info"}],
        "tags":{"service":"example","region":"test"}, "extra":{"padding":""}
    });
    let base = event.to_string().len();
    assert!(size >= base);
    // Deterministic varied ASCII: no JSON escaping, no all-identical padding.
    let mut state = 0x12345678_u32;
    let padding: String = (base..size)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            (b'a' + (state % 26) as u8) as char
        })
        .collect();
    event["extra"]["padding"] = Value::String(padding);
    event
}
fn envelope(event: &Value) -> Vec<u8> {
    let payload = event.to_string();
    format!(
        "{{}}\n{{\"type\":\"event\",\"length\":{}}}\n{}\n",
        payload.len(),
        payload
    )
    .into_bytes()
}
#[derive(Serialize)]
struct Row {
    phase: String,
    event_bytes: usize,
    group_size: usize,
    events: usize,
    measured_calls: usize,
    elapsed_ns: u128,
    ns_per_event: f64,
    allocations: Option<Counts>,
    sqlite_memory: SqliteMemory,
}
fn row(phase: &str, size: usize, group: usize, enabled: bool) -> Row {
    Row {
        phase: phase.into(),
        event_bytes: size,
        group_size: group,
        events: 0,
        measured_calls: 0,
        elapsed_ns: 0,
        ns_per_event: 0.0,
        allocations: enabled.then(Counts::default),
        sqlite_memory: SqliteMemory::default(),
    }
}
impl Row {
    fn add(&mut self, events: usize, time: u128, sample: Sample) {
        if self.measured_calls == 0 {
            self.sqlite_memory.first_before_bytes = sample.sqlite.first_before_bytes;
        }
        self.sqlite_memory.last_after_bytes = sample.sqlite.last_after_bytes;
        self.sqlite_memory.maximum_absolute_peak_bytes = self
            .sqlite_memory
            .maximum_absolute_peak_bytes
            .max(sample.sqlite.maximum_absolute_peak_bytes);
        self.events += events;
        self.measured_calls += 1;
        self.elapsed_ns += time;
        self.ns_per_event = self.elapsed_ns as f64 / self.events.max(1) as f64;
        if let Some(total) = self.allocations.as_mut() {
            total.merge(sample.rust);
        }
    }
}
fn run(enabled: bool, events: usize) -> anyhow::Result<Vec<Row>> {
    let mut rows = Vec::new();
    for size in [1024, 10 * 1024, 64 * 1024] {
        let event = fixture(size, 1);
        let body = envelope(&event);
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&body)?;
        let compressed = encoder.finish()?;
        for (encoding, bytes) in [("identity", &body), ("gzip", &compressed)] {
            // Warm parser/decompressor before measured calls.
            drop(oxi_ingest::decode(bytes, encoding)?);
            let mut result = row(&format!("decode_{encoding}"), size, 1, enabled);
            for _ in 0..events {
                let (decoded, time, counts) =
                    measure(enabled, || oxi_ingest::decode(black_box(bytes), encoding));
                let decoded = decoded?;
                assert_eq!(decoded.events.len(), 1);
                result.add(1, time, counts);
                drop(decoded);
            }
            rows.push(result);
        }
        for phase in [
            "serialize_size_only",
            "serialized_size_counted",
            "serialize_payload",
        ] {
            let mut result = row(phase, size, 1, enabled);
            for _ in 0..events {
                let (_, time, counts) = measure(enabled, || {
                    if phase == "serialize_size_only" {
                        black_box(black_box(&event).to_string().len());
                    } else if phase == "serialized_size_counted" {
                        black_box(oxi_catalog::serialized_size(black_box(&event)).unwrap());
                    } else {
                        black_box(black_box(&event).to_string());
                    }
                });
                result.add(1, time, counts);
            }
            rows.push(result);
        }
        for group in [1, 64] {
            let directory = tempfile::tempdir()?;
            let mut store = Store::open(directory.path())?;
            for phase in [
                "enqueue_fresh",
                "enqueue_duplicate_pending",
                "drain_pending",
                "enqueue_duplicate_indexed",
            ] {
                let mut result = row(phase, size, group, enabled);
                for offset in (0..events).step_by(group) {
                    let count = group.min(events - offset);
                    if phase == "drain_pending" {
                        let (drained, time, counts) =
                            measure(enabled, || store.drain_pending(count));
                        assert_eq!(drained?, count);
                        result.add(count, time, counts);
                    } else {
                        // Fixture creation/Value clones excluded. Input destruction within
                        // enqueue IS counted, so live deltas can legitimately be negative.
                        let batches: Vec<_> = (offset..offset + count)
                            .map(|id| vec![fixture(size, id + 1)])
                            .collect();
                        let (outcome, time, counts) =
                            measure(enabled, || store.enqueue_batches(batches, u64::MAX));
                        let outcome = outcome?;
                        assert_eq!(outcome.len(), count);
                        for item in outcome {
                            let item = item.expect("unbounded test inbox");
                            assert_eq!(item.accepted, usize::from(phase == "enqueue_fresh"));
                            assert_eq!(item.duplicates, usize::from(phase != "enqueue_fresh"));
                        }
                        result.add(count, time, counts);
                    }
                }
                rows.push(result);
            }
            let stats = store.queue_stats()?;
            assert_eq!(stats["indexed_events"], events);
            assert_eq!(stats["pending_events"], 0);
            for id in 1..=events {
                assert_eq!(store.event(&format!("{id:032x}"))?, Some(fixture(size, id)));
            }
        }
    }
    Ok(rows)
}
fn main() -> anyhow::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    anyhow::ensure!(
        !args.is_empty() && args.len() <= 2,
        "usage: allocation_profile <allocation|timing> [events=128]"
    );
    let enabled = match args[0].as_str() {
        "allocation" => true,
        "timing" => false,
        _ => anyhow::bail!("mode must be allocation or timing"),
    };
    let events = args.get(1).map(|s| s.parse()).transpose()?.unwrap_or(128);
    anyhow::ensure!(
        (64..=4096).contains(&events) && events % 64 == 0,
        "events must be a multiple of 64 in 64..=4096"
    );
    let rows = run(enabled, events)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "schema_version":1, "mode":args[0], "os":std::env::consts::OS,
            "arch":std::env::consts::ARCH, "events_per_phase":events,
            "methodology": {
                "allocator":"Rust System, current thread only; SQLite C malloc excluded",
            "sqlite_memory":"SQLite process-global memory_used/highwater, reset before each call; absolute bytes, not added to Rust phase deltas; excludes OS page cache, allocator overhead and other native libraries",
                "timing":"separate timing mode disables counters but retains allocator TLS branch; no server concurrency or HTTP",
                "allocated_bytes":"requested allocation sizes plus full new size for every successful realloc; not bytes physically copied",
                "peak_live_delta_bytes":"maximum positive live-byte delta above call entry, maximum across calls; excludes pre-existing input and SQLite heap",
                "live_delta_bytes":"sum of call exit minus entry deltas; outputs freed after scope, consumed inputs freed within scope",
            "setup":"fixtures, gzip encoding, database creation and validation of every indexed payload excluded; decoder warmed, catalog cold first call included; fresh database per size/group; OS cache not flushed",
                "storage":"actual Store WAL synchronous=FULL; filesystem durability semantics depend on platform; group means one event per envelope",
                "workload":"synthetic realistic structure, fixed two stack frames/two breadcrumbs and one issue; deterministic varied ASCII padding",
                "interpretation":"phase results are not additive end-to-end latency or RSS; allocation mode timing includes instrumentation"
            }, "rows":rows
        }))?
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn counter_handles_input_frees_and_reallocation() {
        let mut c = Counts::default();
        c.change(0, 100);
        assert_eq!(c.live_delta_bytes, -100);
        c.change(200, 0);
        c.change(300, 200);
        assert_eq!(c.live_delta_bytes, 200);
        assert_eq!(c.peak_live_delta_bytes, 200);
        assert_eq!(c.allocated_bytes, 500);
        assert_eq!(c.freed_bytes, 300);
    }
    #[test]
    fn allocator_scope_counts_and_stops() {
        let (value, _, counts) = measure(true, || black_box(Vec::<u8>::with_capacity(100)));
        assert_eq!(counts.rust.allocated_bytes, 100);
        assert_eq!(counts.rust.live_delta_bytes, 100);
        assert_eq!(counts.rust.allocation_calls, 1);
        drop(value);
        assert!(!ACTIVE.with(Cell::get));
        let (_, _, counts) = measure(false, || black_box(vec![1_u8; 100]));
        assert_eq!(counts.rust.allocated_bytes, 0);
    }
    #[test]
    fn fixtures_match_sizes_and_decode() {
        for size in [1024, 10240, 65536] {
            let event = fixture(size, 42);
            assert_eq!(event.to_string().len(), size);
            assert_eq!(
                oxi_ingest::decode(&envelope(&event), "identity")
                    .unwrap()
                    .events,
                vec![event]
            );
        }
    }
    #[test]
    fn catalog_phases_verify_fresh_duplicate_and_drain() {
        let rows = run(false, 64).unwrap();
        assert_eq!(rows.len(), 39);
        assert!(
            rows.iter()
                .all(|r| r.events == 64 && r.allocations.is_none())
        );
    }

    #[test]
    fn counted_size_uses_no_heap_allocations() {
        for size in [1024, 10240, 65536] {
            let event = fixture(size, 42);
            let expected = event.to_string().len();
            let (actual, _, counts) = measure(true, || {
                oxi_catalog::serialized_size(black_box(&event)).unwrap()
            });
            assert_eq!(actual, expected);
            assert_eq!(counts.rust.allocation_calls, 0);
            assert_eq!(counts.rust.reallocation_calls, 0);
            assert_eq!(counts.rust.allocated_bytes, 0);
        }
    }
}
