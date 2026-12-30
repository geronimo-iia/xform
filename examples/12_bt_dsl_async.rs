//! Example 12: Async external DSL (`bt-dsl-json` + `tokio`) demonstrating:
//! - `action_async` and `try_action_async` leaves in a `CompiledAsyncBt`
//! - `timeout` rolling back a partial blackboard mutation to a clean snapshot
//! - `parallel_race` between two async branches — fastest winner survives
//! - `on_error` hook capturing `try_action_async` failures with operator context
//!
//! Run with: `cargo run --example 12_bt_dsl_async --features "bt-dsl-json,tokio"`

use core::ops::ControlFlow;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use xform::AsyncTransducer;
use xform::bt::dsl::{BtRegistry, BtSpec};
use xform::bt::{BtStatus, Tick};

// ---------------------------------------------------------------------------
// Blackboard
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
struct Probe {
    /// Sensor reading acquired by the winning async branch.
    reading: Option<u32>,
    /// Tracks whether a partial mutation happened before a timeout.
    partial: bool,
    /// Accumulated error labels from `on_error`.
    errors: Vec<&'static str>,
}

impl Probe {
    fn fresh() -> Self {
        Self {
            reading: None,
            partial: false,
            errors: Vec::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Shared registry
// ---------------------------------------------------------------------------

fn build_registry() -> BtRegistry<Probe, &'static str> {
    let mut reg = BtRegistry::<Probe, &'static str>::new_clonable();

    // Fast sensor: resolves immediately.
    reg.register_action_async("read_fast", |(): ()| {
        |mut p: Probe| async move {
            p.reading = Some(42);
            Tick::ok(p)
        }
    });

    // Slow sensor: sleeps 80 ms — will lose a race against read_fast.
    reg.register_action_async("read_slow", |(): ()| {
        |mut p: Probe| async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            p.reading = Some(99);
            Tick::ok(p)
        }
    });

    // Mutates the blackboard then sleeps 200 ms — will be cut by a 30 ms timeout.
    reg.register_action_async("read_stall", |(): ()| {
        |mut p: Probe| async move {
            p.partial = true; // mutation before the stall
            tokio::time::sleep(Duration::from_millis(200)).await;
            p.reading = Some(7);
            Tick::ok(p)
        }
    });

    // Fallible action: succeeds only when a reading is already present.
    reg.register_try_action_async("validate", |(): ()| {
        |p: Probe| async move {
            if p.reading.is_some() {
                Ok(Tick::ok(p))
            } else {
                Err("no_reading")
            }
        }
    });

    reg
}

// ---------------------------------------------------------------------------
// Helper: tick once and unwrap
// ---------------------------------------------------------------------------

async fn tick_once<T>(tree: &mut T, bb: Probe) -> Result<Tick<Probe>, &'static str>
where
    T: AsyncTransducer<Probe, Out = Tick<Probe>, Err = &'static str>,
{
    let mut out = None;
    let _ = tree
        .push_async(bb, |t| {
            out = Some(t);
            core::future::ready(Ok(ControlFlow::Continue(())))
        })
        .await?;
    Ok(out.expect("tree emits one tick per push"))
}

// ---------------------------------------------------------------------------
// Demo 1: parallel_race — fast branch wins
// ---------------------------------------------------------------------------

const RACE_SPEC: &str = r#"{
    "version": "0.3",
    "name": "sensor_race",
    "root": {
        "label": "acquire",
        "parallel_race": [
            { "label": "fast_path", "action_async": "read_fast" },
            { "label": "slow_path", "action_async": "read_slow" }
        ]
    }
}"#;

async fn demo_parallel_race(reg: &BtRegistry<Probe, &'static str>) {
    let mut tree = reg
        .compile_async(&BtSpec::from_json_str(RACE_SPEC).unwrap())
        .unwrap();

    let tick = tick_once(&mut tree, Probe::fresh()).await.unwrap();
    println!(
        "parallel_race : status={:?}, reading={:?}",
        tick.status, tick.ctx.reading
    );
    assert_eq!(tick.status, BtStatus::Success);
    assert_eq!(tick.ctx.reading, Some(42)); // fast_path wins
}

// ---------------------------------------------------------------------------
// Demo 2: timeout — stalling action is cut, snapshot restored
// ---------------------------------------------------------------------------

const TIMEOUT_SPEC: &str = r#"{
    "version": "0.3",
    "name": "bounded_read",
    "root": {
        "label": "bounded",
        "timeout": {
            "duration": "30ms",
            "child": { "action_async": "read_stall" }
        }
    }
}"#;

async fn demo_timeout_rollback(reg: &BtRegistry<Probe, &'static str>) {
    let mut tree = reg
        .compile_async(&BtSpec::from_json_str(TIMEOUT_SPEC).unwrap())
        .unwrap();

    let initial = Probe::fresh();
    let tick = tick_once(&mut tree, initial.clone()).await.unwrap();
    println!(
        "timeout       : status={:?}, partial={}, reading={:?}",
        tick.status, tick.ctx.partial, tick.ctx.reading
    );
    // Timeout fires before read_stall completes; snapshot (partial=false) is restored.
    assert_eq!(tick.status, BtStatus::Failure);
    assert_eq!(tick.ctx, initial);
}

// ---------------------------------------------------------------------------
// Demo 3: try_action_async + on_error hook
// ---------------------------------------------------------------------------

const VALIDATE_SPEC: &str = r#"{
    "version": "0.3",
    "name": "validate_reading",
    "root": {
        "sequence": [
            { "label": "acquire", "action_async": "read_fast" },
            { "label": "check",   "try_action_async": "validate" }
        ]
    }
}"#;

const VALIDATE_FAIL_SPEC: &str = r#"{
    "version": "0.3",
    "name": "validate_no_reading",
    "root": {
        "label": "check",
        "try_action_async": "validate"
    }
}"#;

async fn demo_try_action_on_error(reg: &BtRegistry<Probe, &'static str>) {
    // Success path: read_fast fills reading, then validate passes.
    let mut ok_tree = reg
        .compile_async(&BtSpec::from_json_str(VALIDATE_SPEC).unwrap())
        .unwrap();
    let tick = tick_once(&mut ok_tree, Probe::fresh()).await.unwrap();
    println!(
        "validate ok   : status={:?}, reading={:?}",
        tick.status, tick.ctx.reading
    );
    assert_eq!(tick.status, BtStatus::Success);
    assert_eq!(tick.ctx.reading, Some(42));

    // Failure path: validate called with no reading — on_error hook fires.
    let log: Arc<Mutex<Vec<String>>> = Arc::default();
    let captured = Arc::clone(&log);

    let mut fail_tree = reg
        .compile_async(&BtSpec::from_json_str(VALIDATE_FAIL_SPEC).unwrap())
        .unwrap()
        .on_error(move |ctx, err| {
            let entry = format!("{}/{}: {err}", ctx.operator, ctx.label.unwrap_or(""));
            println!("on_error      : {entry}");
            captured.lock().unwrap().push(entry);
        });

    let result = tick_once(&mut fail_tree, Probe::fresh()).await;
    assert_eq!(result, Err("no_reading"));

    let entries = log.lock().unwrap();
    assert_eq!(entries.as_slice(), ["try_action_async/check: no_reading"]);
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let reg = build_registry();

    demo_parallel_race(&reg).await;
    demo_timeout_rollback(&reg).await;
    demo_try_action_on_error(&reg).await;
}
