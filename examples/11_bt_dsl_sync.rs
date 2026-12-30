//! Example 11: Synchronous external DSL (`bt-dsl` feature, no Tokio).
//!
//! Demonstrates `CompiledSyncBt` as a standalone sync transducer:
//! - `fallback_mem` resuming a multi-step recovery across ticks
//! - `repeat_while` looping while a registered condition holds
//! - `do_while` executing a child once then repeating while a condition holds
//! - `retry` intra-tick retry on a flaky condition
//! - `CompileLimits` tightening resource bounds on untrusted documents
//! - `Describe` Mermaid export from a runtime-compiled tree
//!
//! Run with: `cargo run --example 11_bt_dsl_sync --features bt-dsl-json`

use core::ops::ControlFlow;

use xform::bt::dsl::{BtRegistry, BtSpec, CompileLimits};
use xform::bt::{BtStatus, Tick};
use xform::{Describe, SyncTransducer};

#[derive(Debug, Clone)]
struct Buffer {
    /// Items waiting to be flushed.
    pending: u32,
    /// Total items flushed so far.
    flushed: u32,
    /// Whether the downstream sink is accepting writes.
    sink_ready: bool,
    /// Consecutive flush failures.
    flush_failures: u32,
}

impl Buffer {
    fn new(pending: u32, sink_ready: bool) -> Self {
        Self {
            pending,
            flushed: 0,
            sink_ready,
            flush_failures: 0,
        }
    }
}

// ---------------------------------------------------------------------------
// DSL document: flush loop with fallback_mem recovery
// ---------------------------------------------------------------------------

const FLUSH_SPEC: &str = r#"{
    "version": "0.3",
    "name": "buffer_flush",
    "root": {
        "sequence": [
            {
                "label": "drain_loop",
                "repeat_while": {
                    "while": "has_pending",
                    "child": {
                        "label": "flush_attempt",
                        "fallback_mem": [
                            {
                                "label": "try_flush",
                                "sequence": [
                                    { "condition": "sink_ready" },
                                    { "action": "flush_one" }
                                ]
                            },
                            {
                                "label": "recover_sink",
                                "action": "reset_sink"
                            }
                        ]
                    }
                }
            },
            { "label": "done", "action": "mark_done" }
        ]
    }
}"#;

// ---------------------------------------------------------------------------
// DSL document: do_while draining with intra-tick retry
// ---------------------------------------------------------------------------

const DRAIN_SPEC: &str = r#"{
    "version": "0.3",
    "name": "drain_with_retry",
    "root": {
        "label": "drain",
        "do_while": {
            "child": {
                "retry": { "n": 2, "child": { "action": "flush_one" } }
            },
            "while": "has_pending"
        }
    }
}"#;

fn build_registry() -> BtRegistry<Buffer> {
    let mut reg = BtRegistry::<Buffer>::new();

    reg.register_condition("has_pending", |(): ()| |b: &Buffer| b.pending > 0);
    reg.register_condition("sink_ready", |(): ()| |b: &Buffer| b.sink_ready);
    reg.register_action("flush_one", |(): ()| {
        |b: &mut Buffer| {
            if b.sink_ready && b.pending > 0 {
                b.pending -= 1;
                b.flushed += 1;
                b.flush_failures = 0;
                BtStatus::Success
            } else {
                b.flush_failures += 1;
                BtStatus::Failure
            }
        }
    });
    reg.register_action("reset_sink", |(): ()| {
        |b: &mut Buffer| {
            b.sink_ready = true;
            BtStatus::Success
        }
    });
    reg.register_action("mark_done", |(): ()| |_: &mut Buffer| BtStatus::Success);

    reg
}

fn main() {
    let reg = build_registry();

    // --- flush loop: sink always ready, drains all 3 pending items ---
    let spec = BtSpec::from_json_str(FLUSH_SPEC).unwrap();
    let mut tree = reg.compile_sync(&spec).unwrap();

    println!("Mermaid:\n{}", tree.describe().to_mermaid());

    let mut tick = Tick::fail(Buffer::new(0, true));

    let _ = tree.push_sync(Buffer::new(3, true), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!(
        "flush (sink ok)  : {:?}, flushed={}, pending={}",
        tick.status, tick.ctx.flushed, tick.ctx.pending
    );
    assert_eq!(tick.status, BtStatus::Success);
    assert_eq!(tick.ctx.flushed, 3);
    assert_eq!(tick.ctx.pending, 0);

    let mut b = Buffer::new(2, false);
    b.sink_ready = false;
    let _ = tree.push_sync(b, |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!(
        "flush (sink down): {:?}, flushed={}, pending={}",
        tick.status, tick.ctx.flushed, tick.ctx.pending
    );
    assert_eq!(tick.status, BtStatus::Success);
    assert_eq!(tick.ctx.flushed, 2);

    // --- do_while with intra-tick retry ---
    let drain_spec = BtSpec::from_json_str(DRAIN_SPEC).unwrap();
    let mut drain_tree = reg.compile_sync(&drain_spec).unwrap();

    let _ = drain_tree.push_sync(Buffer::new(4, true), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!(
        "do_while drain   : {:?}, flushed={}, pending={}",
        tick.status, tick.ctx.flushed, tick.ctx.pending
    );
    assert_eq!(tick.status, BtStatus::Success);
    assert_eq!(tick.ctx.flushed, 4);

    // --- CompileLimits: reject a document that exceeds max_nodes ---
    let limits = CompileLimits {
        max_nodes: 2,
        ..CompileLimits::default()
    };
    let err = reg.compile_sync_with_limits(&spec, &limits).unwrap_err();
    println!("limits rejected  : {err}");
}
