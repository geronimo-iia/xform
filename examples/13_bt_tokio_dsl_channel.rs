//! Example 13: Hot policy swap with `CompiledAsyncBt` + `run_channel` (`bt-dsl-json` + `tokio`).
//!
//! Demonstrates:
//! - `CompiledAsyncBt` spliced into an `xform!` pipeline via `pipe_async`
//! - `run_channel` driving the pipeline as a bounded Tokio mpsc actor
//! - Hot policy swap: same inputs, same registry, different decision algorithm
//!   - aggressive:   `parallel_race [ fast, slow ]` — picks whichever finishes first
//!   - conservative: `action_async slow` alone — deterministic single path, no racing
//!   - degraded:     `action sync` — pure sync fallback, no async I/O at all
//!
//! Run with: `cargo run --example 13_bt_tokio_dsl_channel --features "bt-dsl-json,tokio"`

use std::time::Duration;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use xform::bt::dsl::{BtRegistry, BtSpec};
use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, Describe, StopReason, xform};

// ---------------------------------------------------------------------------
// Blackboard
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Task {
    id: u32,
    value: u32,
    /// Which action wrote the result and what value it produced.
    result: Option<String>,
    /// How many action hops ran (1 for single-path, 1 for the race winner).
    hops: u32,
}

impl Task {
    fn new(id: u32, value: u32) -> Self {
        Self {
            id,
            value,
            result: None,
            hops: 0,
        }
    }
}

// ---------------------------------------------------------------------------
// Registry — shared across all three policies
// ---------------------------------------------------------------------------

fn build_registry() -> BtRegistry<Task> {
    let mut reg = BtRegistry::<Task>::new_clonable();

    // Fast async action: resolves immediately without yielding.
    reg.register_action_async("process_fast", |(): ()| {
        |mut t: Task| async move {
            t.hops += 1;
            t.result = Some(format!("fast:{}", t.value * 2));
            Tick::ok(t)
        }
    });

    // Slow async action: simulates I/O latency with a 10 ms sleep.
    reg.register_action_async("process_slow", |(): ()| {
        |mut t: Task| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            t.hops += 1;
            t.result = Some(format!("slow:{}", t.value + 1000));
            Tick::ok(t)
        }
    });

    // Sync fallback: no async I/O at all — runs inline inside CompiledAsyncBt.
    reg.register_action("process_sync", |(): ()| {
        |t: &mut Task| {
            t.hops += 1;
            t.result = Some(format!("sync:{}", t.value));
            BtStatus::Success
        }
    });

    reg
}

// ---------------------------------------------------------------------------
// Policy specs — same inputs, different decision algorithm
// ---------------------------------------------------------------------------

// Aggressive: race fast vs slow, take whichever finishes first.
// process_fast never yields so it always wins on a single-threaded executor.
const AGGRESSIVE_SPEC: &str = r#"{
    "version": "0.3",
    "name": "aggressive",
    "root": {
        "label": "race",
        "parallel_race": [
            { "label": "fast_path", "action_async": "process_fast" },
            { "label": "slow_path", "action_async": "process_slow" }
        ]
    }
}"#;

// Conservative: skip the race, always use the slow deterministic path.
// Predictable latency, no branch cancellation overhead.
const CONSERVATIVE_SPEC: &str = r#"{
    "version": "0.3",
    "name": "conservative",
    "root": {
        "label": "single_path",
        "action_async": "process_slow"
    }
}"#;

// Degraded: no async I/O at all — pure sync fallback when the service is down.
// CompiledAsyncBt runs sync actions inline without ever suspending.
const DEGRADED_SPEC: &str = r#"{
    "version": "0.3",
    "name": "degraded",
    "root": {
        "label": "sync_fallback",
        "action": "process_sync"
    }
}"#;

// ---------------------------------------------------------------------------
// run_batch: compile a spec, splice into xform!, drive via run_channel
// ---------------------------------------------------------------------------

async fn run_batch(
    reg: &BtRegistry<Task>,
    spec_json: &str,
    tasks: Vec<Task>,
    print_mermaid: bool,
) -> Vec<Tick<Task>> {
    let spec = BtSpec::from_json_str(spec_json).expect("valid JSON spec");
    let brain = reg.compile_async(&spec).expect("valid registry bindings");

    if print_mermaid {
        println!("=== Policy: {} ===", spec.name.as_deref().unwrap_or("?"));
        println!("{}", brain.describe().to_mermaid());
    }

    // brain is spliced into an xform! pipeline via pipe_async.
    // run_channel drives the whole pipeline as a bounded mpsc actor:
    //   - in_tx  → sends Task items into the pipeline
    //   - out_rx ← receives Tick<Task> results
    //   - dropping in_tx signals upstream closed → actor exits with UpstreamClosed
    let pipeline = xform!(Task {
        ["policy"] pipe_async(brain) =>
    });

    let (in_tx, in_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let cancel = CancellationToken::new();

    let driver = tokio::spawn(pipeline.run_channel(in_rx, out_tx, cancel));

    for task in tasks {
        in_tx.send(task).await.unwrap();
    }
    drop(in_tx);

    let mut ticks = Vec::new();
    while let Some(Ok(tick)) = out_rx.recv().await {
        ticks.push(tick);
    }

    let reason = driver.await.unwrap();
    println!("  channel stopped → {reason:?}");
    assert_eq!(reason, StopReason::UpstreamClosed);
    ticks
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let reg = build_registry();

    // Same three tasks sent through every policy — inputs never change.
    let tasks = vec![Task::new(1, 10), Task::new(2, 20), Task::new(3, 30)];
    println!("Tasks: id=1 value=10, id=2 value=20, id=3 value=30");
    println!("Same inputs, same registry — only the decision algorithm changes.\n");

    // --- Policy 1: aggressive — parallel_race [ fast, slow ] ---
    // Both branches start concurrently. fast never yields so it always wins.
    // The slow branch is cancelled as soon as fast completes.
    // result prefix = "fast:", hops = 1 (only the winning branch increments hops).
    println!("Hot-swap 1 → aggressive (parallel_race: fast wins, slow cancelled)\n");
    let v1 = run_batch(&reg, AGGRESSIVE_SPEC, tasks.clone(), true).await;
    for tick in &v1 {
        println!(
            "  task {} value={} → status={:?}, hops={}, result={:?}",
            tick.ctx.id, tick.ctx.value, tick.status, tick.ctx.hops, tick.ctx.result
        );
    }
    assert!(v1.iter().all(|t| t.status == BtStatus::Success));
    assert!(
        v1.iter()
            .all(|t| t.ctx.result.as_deref().unwrap_or("").starts_with("fast:"))
    );
    assert!(v1.iter().all(|t| t.ctx.hops == 1));

    println!();

    // --- Policy 2: conservative — single slow path, no racing ---
    // Deterministic: always process_slow, always 1 hop, result prefix = "slow:".
    // No branch cancellation, predictable latency.
    println!("Hot-swap 2 → conservative (single slow path, no racing)\n");
    let v2 = run_batch(&reg, CONSERVATIVE_SPEC, tasks.clone(), true).await;
    for tick in &v2 {
        println!(
            "  task {} value={} → status={:?}, hops={}, result={:?}",
            tick.ctx.id, tick.ctx.value, tick.status, tick.ctx.hops, tick.ctx.result
        );
    }
    assert!(v2.iter().all(|t| t.status == BtStatus::Success));
    assert!(
        v2.iter()
            .all(|t| t.ctx.result.as_deref().unwrap_or("").starts_with("slow:"))
    );
    assert!(v2.iter().all(|t| t.ctx.hops == 1));

    println!();

    // --- Policy 3: degraded — pure sync, no async I/O ---
    // CompiledAsyncBt runs the sync action inline without ever suspending.
    // result prefix = "sync:", hops = 1. Zero async overhead.
    println!("Hot-swap 3 → degraded (pure sync fallback, no async I/O)\n");
    let v3 = run_batch(&reg, DEGRADED_SPEC, tasks.clone(), true).await;
    for tick in &v3 {
        println!(
            "  task {} value={} → status={:?}, hops={}, result={:?}",
            tick.ctx.id, tick.ctx.value, tick.status, tick.ctx.hops, tick.ctx.result
        );
    }
    assert!(v3.iter().all(|t| t.status == BtStatus::Success));
    assert!(
        v3.iter()
            .all(|t| t.ctx.result.as_deref().unwrap_or("").starts_with("sync:"))
    );
    assert!(v3.iter().all(|t| t.ctx.hops == 1));
}
