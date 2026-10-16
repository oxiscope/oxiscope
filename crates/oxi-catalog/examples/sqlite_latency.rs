//! Isolated Store attribution experiment, not HTTP capacity or fsync-only timing.
//! cargo run --release -p oxi-catalog --example sqlite_latency -- auto 512 1024
//! Arguments: auto|manual, events (1..4096), exact JSON bytes (1024|65536), optional temp parent.
use anyhow::{Context, Result, ensure};
use oxi_catalog::{Store, WriteDiagnostics};
use serde_json::{Value, json};
use std::{path::Path, time::Instant};

fn event(id: usize, bytes: usize) -> Value {
    let mut event = json!({"event_id": format!("{id:032x}"), "message":"checkpoint probe", "extra":{"padding":""}});
    let padding = bytes - event.to_string().len();
    // Deterministic printable data avoids an unrealistically compressible payload.
    let mut state = id as u64 + 1;
    let text: String = (0..padding)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (b'a' + (state % 26) as u8) as char
        })
        .collect();
    event["extra"]["padding"] = json!(text);
    assert_eq!(event.to_string().len(), bytes);
    event
}
fn timing(sample: &WriteDiagnostics) -> Value {
    json!({"normalization_us":sample.normalization.as_secs_f64()*1e6,
        "precommit_us":sample.precommit.as_secs_f64()*1e6,
        "commit_us":sample.commit.as_secs_f64()*1e6})
}
fn wal_bytes(path: &Path) -> u64 {
    std::fs::metadata(path.join("oxiscope.sqlite-wal"))
        .map(|m| m.len())
        .unwrap_or(0)
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    ensure!(
        (3..=4).contains(&args.len()),
        "usage: sqlite_latency auto|manual EVENTS JSON_BYTES [TEMP_PARENT]"
    );
    let mode = &args[0];
    ensure!(
        mode == "auto" || mode == "manual",
        "mode must be auto or manual"
    );
    let events: usize = args[1].parse().context("invalid event count")?;
    let bytes: usize = args[2].parse().context("invalid JSON bytes")?;
    ensure!((1..=4096).contains(&events), "event count must be 1..4096");
    ensure!(
        bytes == 1024 || bytes == 65536,
        "JSON bytes must be 1024 or 65536"
    );
    let directory = if let Some(parent) = args.get(3) {
        tempfile::tempdir_in(parent)?
    } else {
        tempfile::tempdir()?
    };
    let mut store = Store::open(directory.path())?;
    store.enable_write_diagnostics();
    if mode == "manual" {
        store.set_wal_autocheckpoint(0)?;
    }
    let autocheckpoint_pages = store.wal_autocheckpoint()?;
    let synchronous = store.synchronous_level()?;
    ensure!(synchronous == 2, "probe requires synchronous=FULL");
    let mut samples = Vec::with_capacity(events.div_ceil(64));
    let mut timed_cycle_us = 0.0;
    for first in (1..=events).step_by(64) {
        let count = (events - first + 1).min(64);
        let batch = (first..first + count)
            .map(|id| vec![event(id, bytes)])
            .collect();
        let start = Instant::now();
        let results = store.enqueue_batches(batch, 16 * 1024 * 1024)?;
        let enqueue_elapsed_us = start.elapsed().as_secs_f64() * 1e6;
        let enqueue = timing(store.last_write_diagnostics().unwrap());
        ensure!(
            results.iter().all(|r| r
                .as_ref()
                .is_ok_and(|r| r.accepted == 1 && r.duplicates == 0)),
            "unexpected enqueue result"
        );
        let mut remaining = count;
        let mut drains = Vec::new();
        let mut drain_elapsed_us = 0.0;
        while remaining > 0 {
            let start = Instant::now();
            let drained = store.drain_pending(256)?;
            let elapsed_us = start.elapsed().as_secs_f64() * 1e6;
            ensure!(
                drained > 0 && drained <= remaining,
                "invalid drain progress"
            );
            remaining -= drained;
            drain_elapsed_us += elapsed_us;
            drains.push(json!({"events":drained,"elapsed_us":elapsed_us,"timing":timing(store.last_write_diagnostics().unwrap())}));
        }
        let checkpoint = if mode == "manual" {
            Some(store.checkpoint_passive()?)
        } else {
            None
        };
        let checkpoint_us = checkpoint
            .as_ref()
            .map(|c| c.elapsed.as_secs_f64() * 1e6)
            .unwrap_or(0.0);
        timed_cycle_us += enqueue_elapsed_us + drain_elapsed_us + checkpoint_us;
        samples.push(json!({"events":count,"enqueue_elapsed_us":enqueue_elapsed_us,"enqueue":enqueue,
            "drains":drains,"checkpoint":checkpoint,"wal_bytes_after_cycle":wal_bytes(directory.path())}));
    }
    // Both policies pay any final outstanding checkpoint work; verification is excluded.
    let final_checkpoint = store.checkpoint_passive()?;
    timed_cycle_us += final_checkpoint.elapsed.as_secs_f64() * 1e6;
    let stats = store.queue_stats()?;
    ensure!(
        stats["pending_events"] == 0 && stats["indexed_events"] == events,
        "unexpected final queue state"
    );
    for id in 1..=events {
        let actual = store
            .event(&format!("{id:032x}"))?
            .context("missing indexed event")?;
        ensure!(
            actual == event(id, bytes),
            "indexed payload differs for event {id}"
        );
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "schema_version":1,"mode":mode,"events":events,"json_bytes_per_event":bytes,"enqueue_group_max":64,
            "platform":{"os":std::env::consts::OS,"arch":std::env::consts::ARCH},
            "sqlite_version":rusqlite::version(),"wal_autocheckpoint_pages":autocheckpoint_pages,
            "synchronous":synchronous,"samples":samples,"final_checkpoint":final_checkpoint,
            "timed_work_us":timed_cycle_us,"verified_events":events,"final_queue":stats,
            "notes":["Fresh database; no warmup. Generation, reporting, metadata reads and verification excluded from timed work.",
            "Manual PASSIVE after each enqueue/drain cycle differs in frequency from default page-triggered checkpoints; attribution experiment, not a production recommendation.",
            "Commit includes automatic checkpoint work when enabled; wall time does not isolate fsync.",
            "Single writer, one issue, bounded groups; no HTTP or concurrent readers. WAL file size is allocated length, not outstanding checkpoint work."]
        }))?
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixture_has_exact_size_and_stable_unique_ids() {
        for size in [1024, 65536] {
            assert_eq!(event(1, size).to_string().len(), size);
            assert_eq!(event(1, size), event(1, size));
            assert_ne!(event(1, size), event(2, size));
        }
    }
}
