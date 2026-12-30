# External Behavior Tree DSL (`xform::bt::dsl`)

Enable `bt-dsl`, `bt-dsl-json`, or `bt-dsl-yaml` to compile external JSON, YAML, or `serde` behavior tree documents into flat bytecode transducers over a strongly typed Rust blackboard `B`.

```toml
[dependencies]
# Core AST, ParamValue deserializer, validator, registry, and VMs (no_std + alloc, zero new deps)
xform = { version = "0.2", features = ["bt-dsl"] }

# Add JSON parsing (serde_json, no_std + alloc compatible)
xform = { version = "0.2", features = ["bt-dsl-json"] }

# Add YAML parsing (serde-saphyr) and Tokio async timing/concurrency
xform = { version = "0.2", features = ["bt-dsl-yaml", "tokio"] }
```

Compiled external trees implement `SyncTransducer`, `AsyncTransducer`, and `Describe` over the same `Tick<B>` contract as `bt!`. You can drive them with `collect_sync`, `into_iter_sync`, `into_stream`, or `run_channel`, export Mermaid flowcharts via `describe().to_mermaid()`, and splice them into compile-time `xform!` pipelines via `pipe(...)` or `pipe_async(...)`.

## Document Schema (`BtSpec`)

Every external document deserializes into `BtSpec`. YAML, JSON, TOML, RON, and binary `serde` formats share one schema.

| Field | Type | Required | Purpose |
|---|---|---|---|
| `version` | `String` | yes | Schema version (`"0.3"`). Unknown versions fail validation. |
| `name` | `Option<String>` | no | Pipeline name exposed in `PipelineDescriptor::name`. |
| `definitions` | `BTreeMap<String, BtNodeSpec>` | no | Named reusable subtrees referenced by `sub`; must form an acyclic DAG. |
| `root` | `BtNodeSpec` | yes | Entry node ticked for each input blackboard `B`. |

Each node object holds one operator key plus optional `label` (for `Describe` and `tracing`) and `with` (typed configuration deserialized once at compile time). Duration fields on `cooldown`, `delay_async`, and `timeout` accept either an integer millisecond count (`250`) or a unit string supporting `us`, `ms`, `s`, and `m` (`"500us"`, `"250ms"`, `"1.5s"`, `"2m"`).

## Operator Grammar

### Leaves

| Operator | Shape | Registry Method | Mode |
|---|---|---|---|
| `condition` | `{ condition: "name", with?: {...}, label?: "..." }` | `register_condition` | Sync & Async |
| `action` | `{ action: "name", with?: {...}, label?: "..." }` | `register_action` | Sync & Async |
| `try_action` | `{ try_action: "name", with?: {...}, label?: "..." }` | `register_try_action` | Sync & Async |
| `action_async` | `{ action_async: "name", with?: {...}, label?: "..." }` | `register_action_async` | Async only |
| `try_action_async` | `{ try_action_async: "name", with?: {...}, label?: "..." }` | `register_try_action_async` | Async only |
| `sub` | `{ sub: "name", with?: {...}, label?: "..." }` | Local `definitions` first, else `register_subtree` / `register_subtree_async` | Matches target |

### Composites and Routing

| Operator | Shape | Semantics |
|---|---|---|
| `sequence` | `{ sequence: [node, ...] }` | Runs from index 0; stops on first `Failure` or `Running`. |
| `sequence_mem` | `{ sequence_mem: [node, ...] }` | Resumes at the child that returned `Running`; resets on `Success` or `Failure`. |
| `sequence_threshold` | `{ sequence_threshold: { k: 2, children: [...] } }` | Succeeds once `k` children succeed (`1 <= k <= len`); fails early when `k` is unreachable. |
| `fallback` / `selector` | `{ fallback: [node, ...] }` | Runs from index 0; stops on first `Success` or `Running`. |
| `fallback_mem` | `{ fallback_mem: [node, ...] }` | Resumes at the child that returned `Running`; resets on `Success` or `Failure`. |
| `random_fallback` | `{ random_fallback: { rng: "name", with?: {...}, children: [...] } }` | Shuffles child order with registered `FnMut(usize) -> usize` and runs `fallback`. |
| `decision` | `{ decision: { if: "cond", with?: {...}, then: node, else: node } }` | Ticks `then` when `if` returns `true`, otherwise `else`. |
| `guard` | `{ guard: { if: "cond", with?: {...}, child: node } }` | Ticks `child` when `if` returns `true`; skips `child` and returns `Success` when `false`. |
| `switch` | `{ switch: { key: "name", cases: { ... }, default: node } }` | Routes on exact `DslKey` (`String`, `i64`, or `bool`) from `register_key`, falling back to `default`. |

`switch` accepts discrete exact keys only because JSON object keys have no guaranteed ordering. Express ordered numeric thresholds with a `fallback` list of parameterized `condition` nodes instead.

### Decorators, Retries, and Loops

| Operator | Shape | Feature / Semantics |
|---|---|---|
| `invert` | `{ invert: node }` | Swaps `Success` and `Failure`; preserves `Running`. |
| `force_success` | `{ force_success: node }` | Maps `Failure` to `Success`; preserves `Running`. |
| `force_failure` | `{ force_failure: node }` | Maps `Success` to `Failure`; preserves `Running`. |
| `run_once` | `{ run_once: node }` | Caches the first non-`Running` status and returns it on later ticks. |
| `cooldown` | `{ cooldown: { duration: "500ms", child: node } }` | Requires `std`. Returns `Failure` until `duration` elapses after a `Success`. |
| `retry` | `{ retry: { n: 3, child: node } }` | Re-runs `child` up to `n` times in one tick on `Failure`. |
| `retry_ticks` | `{ retry_ticks: { n: 3, child: node } }` | Returns `Running` for `n - 1` consecutive failures across ticks before failing. |
| `retry_until_success` | `{ retry_until_success: node }` | Loops `child` until `Success` (breaks on `Running`). |
| `retry_until_failure` | `{ retry_until_failure: node }` | Loops `child` until `Failure` (breaks on `Running`). |
| `repeat_n` | `{ repeat_n: { n: 4, child: node } }` | Runs `child` up to `n` times while it returns `Success`. |
| `repeat_while` | `{ repeat_while: { while: "cond", with?: {...}, child: node } }` | Loops while `while` holds and `child` returns `Success`. |
| `repeat_until` | `{ repeat_until: { until: "cond", with?: {...}, child: node } }` | Loops until `until` holds while `child` returns `Success`. |
| `do_while` | `{ do_while: { child: node, while: "cond", with?: {...} } }` | Ticks `child` once, then repeats while `Success` and `while` holds. |

### Tokio Async Timers and Concurrent Composites

| Operator | Shape | Requirement & Semantics |
|---|---|---|
| `delay_async` | `{ delay_async: { duration: "50ms", child: node } }` | Requires `tokio`. Sleeps `duration`, then ticks `child`. |
| `timeout` | `{ timeout: { duration: "200ms", child: node } }` | Requires `tokio` and `BtRegistry::new_clonable()`. Rolls back partial mutations to a snapshot on expiry. |
| `parallel_race` | `{ parallel_race: [node, ...] }` | Requires `tokio` and `BtRegistry::new_clonable()`. Races branches with biased `tokio::select!` and drops losers. |
| `parallel_join` | `{ parallel_join: { join: "name", k: 2, left: node, right: node } }` | Requires `tokio` and `register_join`. Splits `B -> (B1, B2)`, runs `left` and `right` via `tokio::join!`, merges `(B1, B2) -> B`. |

## Binding Host Operators with `BtRegistry`

`BtRegistry<B, Err>` binds operator names from `BtSpec` to typed Rust factories. Each factory deserializes its `P: DeserializeOwned` config struct once during `compile_sync` or `compile_async`, so ticks incur zero parameter parsing.

```rust,ignore
use serde::Deserialize;
use xform::bt::dsl::{BtRegistry, BtSpec, DslKey};
use xform::bt::{BtStatus, Tick};
use xform::{Describe, SyncTransducer, define_btree, xform};

#[derive(Debug, Clone)]
struct Rover {
    battery: u8,
    mode: &'static str,
    moved: bool,
}

#[derive(Deserialize)]
struct MinBattery {
    min_pct: u8,
}

define_btree! {
    fn emergency_park(): Rover {
        action(|r| { r.moved = false; BtStatus::Success })
    }
}

fn load_controller(json_src: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut reg = BtRegistry::<Rover>::new();
    reg.register_condition("battery_above", |cfg: MinBattery| {
        move |r: &Rover| r.battery >= cfg.min_pct
    });
    reg.register_action("advance", |(): ()| {
        |r: &mut Rover| { r.moved = true; BtStatus::Success }
    });
    reg.register_key("rover_mode", |r: &Rover| DslKey::from(r.mode));
    reg.register_subtree("emergency_park", |(): ()| emergency_park());

    let spec = BtSpec::from_json_str(json_src)?;
    let brain = reg.compile_sync(&spec)?;
    println!("{}", brain.describe().to_mermaid());

    let pipeline = xform!(Rover {
        ["valid"] filter(|r| r.battery > 0) =>
        ["brain"] pipe(brain) =>
    });

    let ticks: Vec<Tick<Rover>> = pipeline.collect_sync([Rover {
        battery: 80,
        mode: "patrol",
        moved: false,
    }])?;
    assert_eq!(ticks[0].status, BtStatus::Success);
    Ok(())
}
```

Use `BtRegistry::new()` for non-`Clone` blackboards. Use `BtRegistry::new_clonable()` (or `.with_clone()`) when `B: Clone` and the document uses `timeout` or `parallel_race`; compiling those nodes against a non-clonable registry returns `DslError::CloneRequired`. For `parallel_join`, register a typed codec via `reg.register_join(name, split, merge, left_reg, right_reg)` where `left_reg` targets `B1` and `right_reg` targets `B2`.

See [examples/08_bt_dsl_yaml.rs](../../examples/08_bt_dsl_yaml.rs) for a complete Tokio example demonstrating YAML loading, Mermaid output, `xform!` `pipe_async` splicing into `run_channel`, and hot-swapping two YAML policies against one registry.

## Hardening Untrusted Input (`CompileLimits`)

`compile_sync` and `compile_async` validate every `BtSpec` against `CompileLimits::default()` before allocating VM arrays. Call `compile_sync_with_limits` or `compile_async_with_limits` to tighten bounds on untrusted documents.

| Guard | Default | Rejection Condition |
|---|---|---|
| `max_nodes` | `1_024` | Expanded instruction count (including inlined `definitions`) exceeds bound. |
| `max_depth` | `64` | Tree nesting depth exceeds bound. |
| `max_children_per_node` | `64` | Composite child list or `switch` case map exceeds bound. |
| `max_loop_count` | `10_000` | `retry`, `retry_ticks`, or `repeat_n` count exceeds bound. |
| `max_duration` | `24h` | `cooldown`, `delay_async`, or `timeout` duration exceeds bound. |
| `allow_unbounded_loops` | `true` | Set `false` to reject `retry_until_*`, `repeat_while`, `repeat_until`, and `do_while`. |

Validation also runs a three-color DFS over `definitions` and rejects cyclic `sub` references with `DslError::CyclicDefinition { cycle }`. All other compile errors carry a dot/bracket tree path (for example `root.sequence[1].switch[patrol]`) via `DslError::path()`.

## Static `build.rs` Codegen (`emit_bt_macro_source`)

`emit_bt_macro_source(&spec, bb_ty, err_ty)` validates a `BtSpec`, inlines local `definitions`, and emits a `::xform::bt!(...)` expression targeting `bb_ty` and `err_ty`. Use it in `build.rs` when you prototype with YAML hot-reload during development and want zero-overhead static `bt!` compilation in `#![no_std]` release firmware.

```rust,ignore
// build.rs
use std::{env, fs, path::PathBuf};
use xform::bt::dsl::{BtSpec, emit_bt_macro_source};

fn main() {
    println!("cargo:rerun-if-changed=missions/rover.yaml");
    let yaml = fs::read_to_string("missions/rover.yaml").unwrap();
    let spec = BtSpec::from_yaml_str(&yaml).unwrap();
    let src = emit_bt_macro_source(&spec, "Rover", "::core::convert::Infallible").unwrap();
    let out = PathBuf::from(env::var("OUT_DIR").unwrap()).join("rover_bt.rs");
    fs::write(out, src).unwrap();
}
```

Include the generated file where the referenced Rust leaf functions are in scope:

```rust,ignore
let mission = include!(concat!(env!("OUT_DIR"), "/rover_bt.rs"));
```

`emit_bt_macro_source` requires parameterless Rust identifiers or `::`-separated paths for leaf, condition, key, RNG, and external `sub` names. It returns `DslError::InvalidParams` if a node carries a non-null `with` payload, contains an invalid Rust identifier, or uses `parallel_join` (whose sub-blackboard types `B1` and `B2` and split/merge closures do not appear in `BtSpec`).
