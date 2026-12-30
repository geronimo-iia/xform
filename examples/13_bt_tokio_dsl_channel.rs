//! Example 13: Hot policy swap with `CompiledAsyncBt` + `run_channel` (`bt-dsl-json` + `tokio`).
//!
//! Demonstrates:
//! - `CompiledAsyncBt` spliced into an `xform!` pipeline via `pipe_async`
//! - `run_channel` driving the pipeline as a bounded Tokio mpsc actor
//! - Hot policy swap: a second JSON spec is compiled against the same `BtRegistry` and
//!   swapped in at runtime without restarting the channel or recompiling Rust
//! - `CancellationToken` for graceful shutdown after the swap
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
    /// Sensor value injected by the pipeline source.
    value: u32,
    /// Set by whichever policy branch runs.
    result: Option<String>,
}

impl Task {
    fn new(id: u32, value: u32) -> Self {
        Self {
            id,
            value,
            result: None,
        }
    }
}

// ---------------------------------------------------------------------------
// Registry — shared across both policies
// ---------------------------------------------------------------------------

fn build_registry() -> BtRegistry<Task> {
    let mut reg = BtRegistry::<Task>::new_clonable();

    // Condition: value is above a threshold supplied via `with`.
    reg.register_condition("above_threshold", |threshold: u32| {
        move |t: &Task| t.value > threshold
    });

    // Fast async action: resolves immediately.
    reg.register_action_async("process_fast", |label: String| {
        move |mut t: Task| {
            let label = label.clone();
            async move {
                t.result = Some(format!("{label}:{}", t.value * 2));
                Tick::ok(t)
            }
        }
    });

    // Slow async action: simulates I/O latency.
    reg.register_action_async("process_slow", |label: String| {
        move |mut t: Task| {
            let label = label.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                t.result = Some(format!("{label}:{}", t.value + 1000));
                Tick::ok(t)
            }
        }
    });

    // Fallback action: marks the task as rejected.
    reg.register_action("reject", |(): ()| {
        |t: &mut Task| {
            t.result = Some("rejected".to_owned());
            BtStatus::Success
        }
    });

    reg
}

// ---------------------------------------------------------------------------
// Policy specs
// ---------------------------------------------------------------------------

// Aggressive policy: race fast vs slow, accept anything above 10.
const AGGRESSIVE_SPEC: &str = r#"{
    "version": "0.3",
    "name": "aggressive",
    "root": {
        "sequence": [
            { "condition": "above_threshold", "with": 10 },
            {
                "label": "acquire",
                "parallel_race": [
                    { "action_async": "process_fast", "with": "fast" },
                    { "action_async": "process_slow", "with": "slow" }
                ]
            }
        ]
    }
}"#;

// Conservative policy: only accept values above 50, use slow path, fallback to reject.
const CONSERVATIVE_SPEC: &str = r#"{
    "version": "0.3",
    "name": "conservative",
    "root": {
        "fallback": [
            {
                "sequence": [
                    { "condition": "above_threshold", "with": 50 },
                    { "action_async": "process_slow", "with": "conservative" }
                ]
            },
            { "action": "reject" }
        ]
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
        println!("--- {} ---", spec.name.as_deref().unwrap_or("policy"));
        println!("{}", brain.describe().to_mermaid());
    }

    let pipeline = xform!(Task {
        ["filter"] filter(|t: &Task| t.value > 0) =>
        ["policy"] pipe_async(brain) =>
    });

    let (in_tx, in_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let cancel = CancellationToken::new();

    let driver = tokio::spawn(pipeline.run_channel(in_rx, out_tx, cancel));

    for task in tasks {
        in_tx.send(task).await.unwrap();
    }
    drop(in_tx); // signal upstream closed

    let mut ticks = Vec::new();
    while let Some(Ok(tick)) = out_rx.recv().await {
        ticks.push(tick);
    }

    let reason = driver.await.unwrap();
    assert_eq!(reason, StopReason::UpstreamClosed);
    ticks
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let reg = build_registry();

    let tasks = vec![
        Task::new(1, 5),  // below 10 — aggressive rejects at condition
        Task::new(2, 30), // above 10, below 50
        Task::new(3, 80), // above both thresholds
        Task::new(4, 0),  // filtered out by xform! filter stage
    ];

    // --- Aggressive policy ---
    let v1 = run_batch(&reg, AGGRESSIVE_SPEC, tasks.clone(), true).await;
    for tick in &v1 {
        println!(
            "aggressive  task {}: status={:?}, result={:?}",
            tick.ctx.id, tick.status, tick.ctx.result
        );
    }
    // task 1 (value=5): condition fails → Failure, no result
    assert_eq!(v1[0].status, BtStatus::Failure);
    assert!(v1[0].ctx.result.is_none());
    // task 2 (value=30): fast wins the race
    assert_eq!(v1[1].status, BtStatus::Success);
    assert!(
        v1[1]
            .ctx
            .result
            .as_deref()
            .unwrap_or("")
            .starts_with("fast:")
    );
    // task 3 (value=80): fast wins the race
    assert_eq!(v1[2].status, BtStatus::Success);
    assert!(
        v1[2]
            .ctx
            .result
            .as_deref()
            .unwrap_or("")
            .starts_with("fast:")
    );

    println!();

    // --- Hot swap to conservative policy — same registry, no Rust recompile ---
    let v2 = run_batch(&reg, CONSERVATIVE_SPEC, tasks.clone(), true).await;
    for tick in &v2 {
        println!(
            "conservative task {}: status={:?}, result={:?}",
            tick.ctx.id, tick.status, tick.ctx.result
        );
    }
    // task 1 (value=5): below 50 → fallback → rejected
    assert_eq!(v2[0].status, BtStatus::Success);
    assert_eq!(v2[0].ctx.result.as_deref(), Some("rejected"));
    // task 2 (value=30): below 50 → fallback → rejected
    assert_eq!(v2[1].status, BtStatus::Success);
    assert_eq!(v2[1].ctx.result.as_deref(), Some("rejected"));
    // task 3 (value=80): above 50 → slow path
    assert_eq!(v2[2].status, BtStatus::Success);
    assert!(
        v2[2]
            .ctx
            .result
            .as_deref()
            .unwrap_or("")
            .starts_with("conservative:")
    );
}
