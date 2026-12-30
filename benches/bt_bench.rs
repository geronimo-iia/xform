//! Criterion benchmark suite for `bt!` macro-compiled trees, `CompiledSyncBt`, and
//! `CompiledAsyncBt` (inline-sync fast path and `parallel_race` boxing cost).

use core::future::{Future, ready};
use core::ops::ControlFlow;
use core::pin::Pin;

use criterion::{Criterion, Throughput, black_box, criterion_group, criterion_main};
use xform::bt::dsl::{BtRegistry, BtSpec};
use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, SyncTransducer, define_btree};

// ============================================================================
// Shared blackboard
// ============================================================================

#[derive(Clone)]
struct Agent {
    battery: u8,
    armed: bool,
    step: u32,
}

impl Agent {
    fn new() -> Self {
        Self {
            battery: 80,
            armed: false,
            step: 0,
        }
    }
}

// ============================================================================
// Shared DSL spec: sequence [ condition, action, action ]
// ============================================================================

const SPEC_JSON: &str = r#"{
    "version": "0.3",
    "root": {
        "sequence": [
            { "condition": "battery_ok" },
            { "action": "arm" },
            { "action": "step" }
        ]
    }
}"#;

fn build_registry() -> BtRegistry<Agent> {
    let mut reg = BtRegistry::<Agent>::new();
    reg.register_condition("battery_ok", |(): ()| |a: &Agent| a.battery > 20);
    reg.register_action("arm", |(): ()| {
        |a: &mut Agent| {
            a.armed = true;
            BtStatus::Success
        }
    });
    reg.register_action("step", |(): ()| {
        |a: &mut Agent| {
            a.step += 1;
            BtStatus::Success
        }
    });
    reg
}

// ============================================================================
// Benchmark 1: `bt!` macro-compiled tree tick throughput
// ============================================================================

define_btree! {
    pub fn macro_mission(): Agent {
        sequence [
            condition(|a: &Agent| a.battery > 20),
            action(|a: &mut Agent| { a.armed = true; BtStatus::Success }),
            action(|a: &mut Agent| { a.step += 1; BtStatus::Success }),
        ]
    }
}

fn bench_bt_macro(c: &mut Criterion) {
    // Verify ZST: stateless closures should produce a 0-byte tree.
    assert_eq!(
        core::mem::size_of_val(&macro_mission()),
        0,
        "macro_mission should be a ZST"
    );

    let mut group = c.benchmark_group("bt_macro_tick");
    group.throughput(Throughput::Elements(1));

    group.bench_function("drive_sync_10k", |b| {
        b.iter(|| {
            let mut tree = macro_mission();
            let mut successes = 0u32;
            for _ in 0..black_box(10_000u32) {
                let _ = tree.push_sync(Agent::new(), |t: Tick<Agent>| {
                    if t.status == BtStatus::Success {
                        successes += 1;
                    }
                    Ok(ControlFlow::Continue(()))
                });
            }
            black_box(successes)
        });
    });

    group.finish();
}

// ============================================================================
// Benchmark 2: `CompiledSyncBt` tick throughput (DSL VM, sync-only tree)
// ============================================================================

fn bench_dsl_sync(c: &mut Criterion) {
    let spec = BtSpec::from_json_str(SPEC_JSON).unwrap();
    let reg = build_registry();
    let mut tree = reg.compile_sync(&spec).unwrap();

    let mut group = c.benchmark_group("bt_dsl_sync_tick");
    group.throughput(Throughput::Elements(1));

    group.bench_function("drive_sync_10k", |b| {
        b.iter(|| {
            let mut successes = 0u32;
            for _ in 0..black_box(10_000u32) {
                let _ = tree.push_sync(Agent::new(), |t: Tick<Agent>| {
                    if t.status == BtStatus::Success {
                        successes += 1;
                    }
                    Ok(ControlFlow::Continue(()))
                });
            }
            black_box(successes)
        });
    });

    group.finish();
}

// ============================================================================
// Benchmark 3: `CompiledAsyncBt` inline-sync fast path (no async leaves)
// ============================================================================

fn bench_dsl_async_sync_path(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("build tokio runtime");

    let spec = BtSpec::from_json_str(SPEC_JSON).unwrap();
    let reg = build_registry();

    let mut group = c.benchmark_group("bt_dsl_async_inline_sync_tick");
    group.throughput(Throughput::Elements(1));

    group.bench_function("push_async_10k", |b| {
        b.to_async(&rt).iter_batched(
            || reg.compile_async(&spec).unwrap(),
            |mut tree| async move {
                let mut successes = 0u32;
                for _ in 0..black_box(10_000u32) {
                    let _ = tree
                        .push_async(Agent::new(), |t: Tick<Agent>| {
                            if t.status == BtStatus::Success {
                                successes += 1;
                            }
                            ready(Ok(ControlFlow::Continue(())))
                        })
                        .await;
                }
                black_box(successes)
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.finish();
}

// ============================================================================
// Benchmark 4: `CompiledAsyncBt` with `parallel_race` (BoxFuture alloc per tick)
// ============================================================================

const RACE_SPEC_JSON: &str = r#"{
    "version": "0.3",
    "root": {
        "parallel_race": [
            { "action_async": "fast" },
            { "action_async": "slow" }
        ]
    }
}"#;

fn bench_dsl_async_parallel_race(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("build tokio runtime");

    let spec = BtSpec::from_json_str(RACE_SPEC_JSON).unwrap();
    let mut reg = BtRegistry::<Agent>::new_clonable();
    reg.register_action_async("fast", |(): ()| {
        move |mut a: Agent| -> Pin<Box<dyn Future<Output = Tick<Agent>> + Send + 'static>> {
            Box::pin(async move {
                a.step += 1;
                Tick::ok(a)
            })
        }
    });
    reg.register_action_async("slow", |(): ()| {
        move |mut a: Agent| -> Pin<Box<dyn Future<Output = Tick<Agent>> + Send + 'static>> {
            Box::pin(async move {
                a.step += 10;
                Tick::ok(a)
            })
        }
    });

    let mut group = c.benchmark_group("bt_dsl_async_parallel_race_tick");
    group.throughput(Throughput::Elements(1));

    group.bench_function("push_async_1k", |b| {
        b.to_async(&rt).iter_batched(
            || reg.compile_async(&spec).unwrap(),
            |mut tree| async move {
                let mut successes = 0u32;
                for _ in 0..black_box(1_000u32) {
                    let _ = tree
                        .push_async(Agent::new(), |t: Tick<Agent>| {
                            if t.status == BtStatus::Success {
                                successes += 1;
                            }
                            ready(Ok(ControlFlow::Continue(())))
                        })
                        .await;
                }
                black_box(successes)
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_bt_macro,
    bench_dsl_sync,
    bench_dsl_async_sync_path,
    bench_dsl_async_parallel_race,
);
criterion_main!(benches);
