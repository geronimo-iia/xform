# xform

[![CI](https://github.com/geronimo-iia/xform/actions/workflows/ci.yml/badge.svg)](https://github.com/geronimo-iia/xform/actions/workflows/ci.yml)
[![docs.rs](https://docs.rs/xform/badge.svg)](https://docs.rs/xform)
[![Crates.io](https://img.shields.io/crates/v/xform.svg)](https://crates.io/crates/xform)
[![MSRV](https://img.shields.io/badge/rustc-1.100+-blue.svg)](https://www.rust-lang.org)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE)

`xform` compiles declarative pipelines (`xform!`, `define_transducer!`) and behavior trees (`bt!`, `define_btree!`) into flat, zero-allocation state machines in pure safe Rust (`#![forbid(unsafe_code)]`, `#![no_std]` + `alloc`, zero default external dependencies, zero proc-macros).

- Four execution quadrants from one definition: synchronous `Iterator`, fused internal loop, incremental push sink, executor-agnostic `futures_core::Stream`, and bounded Tokio `mpsc` actor.
- Flat loop fusion: non-capturing stateless pipelines compile to 0-byte ZSTs, and a 4-stage async pipeline produces a `<= 88`-byte `push_async` future (vs. 200 bytes for nested RPITIT combinators).
- Zero-overhead introspection: every pipeline and behavior tree implements `Describe`, exporting ASCII trees, Mermaid flowcharts, and optional `serde` JSON.
- Optional behavior trees (`feature = "bt"`): compile `bt!` and `define_btree!` trees into flat transducers that run standalone or splice into `xform!` via `pipe(...)` and `pipe_async(...)`.

## Origin

A few years ago, I wrote [async-btree](https://github.com/geronimo-iia/async-btree), an exploratory Python project diving into behavior trees and async mechanisms.

Since my earliest days with Python, I've loved reading deep dives on monads and transducers. I tried many times to implement them in a clean, practical form—only to end up disappointed whenever a design had to scale beyond a simple proof of concept. Either the abstractions became too heavy, or the performance fell off a cliff. To me, that friction is always a clear signal: it's time to switch tools rather than keep fighting the language's limits.

Once upon a time, I met a "little person" (no big feet, and no, he didn't live in the Shire), who happened to work on the Rust compiler. Guess what? Compilers have been my favorite field since university. So, like many of you, this old guy fell down the Rust rabbit hole—you know, one language to rule them all, and all that.

Along the way, I had to wrestle with the borrow checker and learn from incredible ecosystems like Tokio and Zenoh. And now, armed with Rust's zero-cost abstractions and macro system, I figured: *maybe—just maybe—it's time to take another shot at transducers*.

That experiment became `xform`.

## Why `xform`?

Even in Rust today, writing a data pipeline usually means picking one execution model upfront—and rewriting your logic when requirements change:

- `std::iter::Iterator` — great when you want zero-cost sync pull, right up until you need to `.await`, get pushed items from an actor mailbox without extra channels, or cleanly flush multi-stage buffers (`chunk` → `reduce`) when the stream dries up.
- `futures::Stream` (`StreamExt`) — handles async pull, sure, if you enjoy wrestling with manual `Pin` projections, pulling in proc-macro generators (like `async-stream` with internal `unsafe` TLS tricks), and polling nested combinator futures.
- Hand-rolled `tokio::sync::mpsc` loops — gives you natural async push with backpressure and `tokio::select!` cancellation, at the cost of tangling your domain logic in channel plumbing so it can never run synchronously over a plain in-memory slice.
- RPITIT trait combinators (`async fn push` chains) — looks clean on paper, until you check the numbers: measured on `rustc 1.100.1 -O`, a 4-stage pipeline balloons to 200 bytes of nested `Future` state, growing `O(N)` the deeper you go.

`xform` says *"why choose?"* It compiles one declarative DSL (`xform!` / `define_transducer!`, plus `bt!` / `define_btree!` for behavior trees) into a single, flat `Fused<Ops, State>` struct—just 88 bytes of async `Future` for that exact same 4-stage pipeline (and a 0-byte ZST if your stateless stages don't capture anything)—that drives all four quadrants out of the box:

```mermaid
flowchart TD
    DSL["Single Definition<br/><code>xform!</code> / <code>define_transducer!</code> / <code>bt!</code>"]
    Analyzer["Compile-Time Macro Compiler<br/>Type-Chain Witness + Flat <code>Fused&lt;Ops, State&gt;</code>"]

    subgraph Quadrants ["All Four Execution Quadrants (Zero Logic Duplication)"]
        SyncPull["<b>Sync Pull</b><br/><code>into_iter_sync</code> (Iterator)<br/><code>drive_sync</code> (SIMD-friendly loop)"]
        SyncPush["<b>Sync Push</b><br/><code>push_sync</code> + <code>flush_sync</code><br/>(Actors, Callbacks, Parsers)"]
        AsyncPull["<b>Async Pull</b><br/><code>into_stream</code> (<code>futures_core::Stream</code>)<br/>100% safe <code>YieldSlot</code>, 0 per-item allocs"]
        AsyncPush["<b>Async Push</b><br/><code>push_async</code> + <code>flush_async</code><br/><code>run_channel</code> (Tokio mpsc + <code>CancellationToken</code>)"]
    end

    Meta["<b>Compile-Time Introspection</b><br/><code>Describe</code> + <code>PipelineDescriptor</code> + <code>to_mermaid()</code>"]

    DSL --> Analyzer
    Analyzer --> SyncPull
    Analyzer --> SyncPush
    Analyzer --> AsyncPull
    Analyzer --> AsyncPush
    Analyzer -.-> Meta
```

## Four-Quadrant Execution Model

| Quadrant | Driver | Control Flow | Effect Model |
|---|---|---|---|
| Sync Pull | `into_iter_sync`, `drive_sync`, `collect_sync` | Downstream pulls (`Iterator`) or fused internal loop | Pure / `Result<T, E>` + cascading flush |
| Sync Push | `push_sync` + `flush_sync` | Upstream pushes (callbacks, parsers, actors) | Pure / `Result<T, E>` + `StepFlow` |
| Async Pull (`futures`) | `into_stream` (`SafeAsyncStream`) | Downstream polls `futures_core::Stream` (zero `unsafe`, 1 alloc/stream) | `Future` + `Result<T, E>` + cascading flush |
| Async Push (`tokio`) | `push_async` + `flush_async`, `run_channel` | Bounded `mpsc` actor with `biased;` `CancellationToken` and `chunk_timeout` | `Future` + `Result<T, E>` + `StopReason` |

Pipelines without `*_async` or `chunk_timeout` stages automatically implement both `SyncTransducer` and `AsyncTransducer`.

## Quick Start

```rust
use xform::{SyncTransducer, xform};

let pipe = xform!(u32, &'static str {
    ["expand"] flat_map(|n| [n, n * 10]) =>
    ["even"]   filter(|x| *x % 2 == 0) =>
    ["check"]  try_map(|x| if x > 100 { Err("overflow") } else { Ok(x) }) =>
    ["window"] chunk(2) =>
    ["sum"]    map(|c| c.into_iter().sum::<u32>()) =>
});

assert_eq!(pipe.collect_sync([1, 2, 3]), Ok(vec![12, 50]));
```

## Benchmarks

Measured with Criterion on Apple Silicon (`rustc 1.100.1 --edition 2024 -O`). Full tables and analysis in [docs/benchmarks.md](docs/benchmarks.md).

| Workload | `xform!` | Baseline | Result |
|---|---|---|---|
| Stateless 3-stage struct size (`map => filter => map`) | `0 bytes` (ZST) | `0 bytes` (`std::iter`) | Zero-sized type |
| 4-stage async `push_async` future (`flat_map => filter => chunk => and_then_async`) | `<= 88 bytes` | `200 bytes` (RPITIT chain) | >2.2× smaller future state |
| Sync linear 100k (`map => filter => scan => take`) | `42.6 µs` (`drive_sync`) / `44.6 µs` (`into_iter_sync`) | `39.6 µs` (hand-written `for`) / `38.0 µs` (`std::iter`) | Within ~7% of hand-written loop |
| Async monadic fusion (`flat_map => filter => chunk(32) => and_then_async`) | `32.4 µs` (`push_async`) | `40.8 µs` (RPITIT combinators) / `36.1 µs` (`futures_util::stream`) | 26% faster than RPITIT; 12% faster than `futures_util` |
| `bt!` macro tree tick (ZST, 3-node sequence) | `0.66 ns/tick` | — | Compiler-inlined, zero indirection |
| `CompiledSyncBt` DSL VM tick (3-node sequence) | `26 ns/tick` | — | Runtime eval loop, zero allocs per tick |

## Operator Catalog

Every stage accepts an optional leading `["label"]` annotation for `Describe` and `tracing`.

| Category | Operator | Mode | Flush Behavior |
|---|---|---|---|
| Stateless | `map(f)`, `filter(p)`, `filter_map(f)`, `inspect(f)` / `tap(f)` | Sync & Async | Pass-through |
| Fallible | `try_map(f)` / `and_then(f)`, `try_filter(p)` | Sync & Async | Short-circuits on `Err(e)` |
| Async | `map_async(f)`, `and_then_async(f)`, `filter_map_async(f)`, `try_filter_map_async(f)` | Async only | Pass-through / short-circuits on `Err(e)` |
| 1-to-Many | `flat_map(f)`, `flatten()` | Sync & Async | Drained depth-first before flush |
| Slicing | `take(n)`, `skip(n)`, `take_while(p)`, `skip_while(p)` | Sync & Async | `take*` returns `StepFlow::SourceDone` and flushes downstream |
| Stateful | `enumerate()`, `dedup()`, `scan(init, f)` | Sync & Async | Pass-through |
| Windowing | `chunk(n)`, `batch(n)` | Sync & Async | `chunk` flushes partial remainder; `batch` drops partial remainder |
| Timed Window | `chunk_timeout(n, dur)` (`std`) | Async only | Flushes on `len == n`, idle timeout `dur`, or final flush |
| Reducing | `reduce(init, f)` / `fold(init, f)` | Sync & Async | Emits accumulated value once on flush |
| Composition | `pipe(sub)`, `pipe_async(sub)`, `.then(next)`, `.then_async(next)` | Matches sub | Cascades flush upstream-to-downstream |

## Tokio Integration (`feature = "tokio"`)

`AsyncTransducer::run_channel` connects bounded `tokio::sync::mpsc` channels with a `biased; tokio::select!` loop prioritizing `CancellationToken`, idle `chunk_timeout` deadlines, and incoming messages:

```rust,ignore
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use xform::{AsyncTransducer, StopReason, xform};

let pipe = xform!(u32, &'static str {
    ["batch"]   chunk_timeout(32, Duration::from_millis(50)) =>
    ["persist"] and_then_async(|batch| async move {
        Ok(batch.into_iter().sum::<u32>())
    }) =>
});

let (in_tx, in_rx) = mpsc::channel(256);
let (out_tx, out_rx) = mpsc::channel(256);
let cancel = CancellationToken::new();

let reason: StopReason = pipe.run_channel(in_rx, out_tx, cancel).await;
```

## Introspection and Mermaid Export

Every `xform!`, `define_transducer!`, `bt!`, `define_btree!`, and `Then` transducer implements `Describe`:

```rust
use xform::{Describe, define_transducer, xform};

define_transducer! {
    pub fn sensor_batcher(min: u32): u32 => Result<Vec<u32>, &'static str> {
        ["validate"] filter(move |x| *x >= min) =>
        ["decode"]   try_map(|x| Ok(x * 2)) =>
        ["window"]   chunk(4) =>
    }
}

let pipe = xform!(u32, &'static str {
    ["normalize"] map(|x| x.saturating_add(1)) =>
    ["ingest"]    pipe(sensor_batcher(10)) =>
});

let desc = pipe.describe();
println!("{}", desc.to_tree_string());
println!("{}", desc.to_mermaid());
```

`desc.to_mermaid()` emits a `flowchart LR` diagram with distinct shapes per `StageKind` and nested `subgraph` blocks for composed sub-pipelines:

```mermaid
flowchart LR
    in(["in: u32"])
    s0("normalize: map")
    in --> s0
    subgraph sg_1 ["ingest: pipe (sensor_batcher)"]
        direction LR
        s2("validate: filter")
        s0 --> s2
        s3{"decode: try_map"}
        s2 --> s3
        s4[["window: chunk (n = 4)"]]
        s3 --> s4
    end
    out(["out: alloc::vec::Vec<u32>"])
    s4 --> out
```

## Behavior Trees (`feature = "bt"`)

`bt!` and `define_btree!` compile behavior trees over a typed blackboard `B` into flat transducers outputting `Tick<B>`. Stateless trees are zero-sized, synchronous trees implement both `SyncTransducer` and `AsyncTransducer`, and Tokio trees add `delay_async`, snapshot-rolling `timeout`, `parallel_race`, and lock-free `parallel_join`:

```rust,ignore
use xform::bt::{BtStatus, Tick};
use xform::{SyncTransducer, bt, xform};

struct Drone { battery: u8, armed: bool }

let mission = bt!(Drone {
    ["root"] sequence [
        ["power"] condition(|d| d.battery > 20),
        ["arm"]   action(|d| { d.armed = true; BtStatus::Success }),
    ]
});

let controller = xform!(u8 {
    filter(|b| *b > 0) =>
    map(|battery| Drone { battery, armed: false }) =>
    ["bt"] pipe(mission) =>
});

let ticks: Vec<Tick<Drone>> = controller.collect_sync([80, 10]).unwrap();
```

Full primitive reference: [Behavior Trees Guide](docs/guides/08-behavior-trees.md). For runtime-loaded YAML/JSON behavior trees, `BtRegistry`, and `CompileLimits` (`bt-dsl`, `bt-dsl-json`, `bt-dsl-yaml`), see [External Behavior Tree DSL](docs/guides/09-bt-external-dsl.md).

## Feature Flags and `#![no_std]`

| Feature | Default | Implies | Description |
|---|---|---|---|
| `std` | on | `alloc` | Standard library support (`chunk_timeout`, `cooldown`, `Instant` deadlines) |
| `alloc` | via `std` | — | Core `#![no_std]` + `alloc` support (zero external dependencies) |
| `bt` | off | `alloc` | Compile-time fused behavior trees (`bt!`, `define_btree!`, `BtStatus`, `Tick`) |
| `bt-dsl` | off | `bt`, `serde` | External Behavior Tree DSL (`BtSpec`, `ParamValue`, `CompileLimits`, `BtRegistry`, `CompiledSyncBt`, `CompiledAsyncBt`) |
| `bt-dsl-json` | off | `bt-dsl`, `serde_json` | JSON loader (`BtSpec::from_json_str`, `from_json_slice`), `#![no_std]` + `alloc` compatible |
| `bt-dsl-yaml` | off | `bt-dsl`, `serde-saphyr` | YAML loader (`BtSpec::from_yaml_str`) |
| `futures` | off | `std` | Zero-`unsafe` `SafeAsyncStream` (`futures_core::Stream` adapter via `into_stream`) |
| `tokio` | off | `std`, `futures` | Bounded `run_channel`, `StopReason`, biased `CancellationToken`, Tokio clock alignment, and async BT timers/parallel composites |
| `serde` | off | `alloc` | `Serialize` / `Deserialize` for `PipelineDescriptor`, `StageDescriptor`, `StageKind`, `StepFlow`, `StopReason`, `BtStatus`, `Tick` |
| `tracing` | off | `alloc` | `tracing::trace!` on explicitly `["labeled"]` stages/nodes and `tracing::debug!` on fallible errors |
| `all` | off | all above | Convenience feature enabling every optional feature (prefer granular features in downstream libraries) |

For `#![no_std]` + `alloc` builds:

```toml
[dependencies]
xform = { version = "0.2", default-features = false, features = ["alloc"] }
```

## Documentation

- [User Guides](docs/guides/README.md) — Getting started, execution modes, operators, async pipelines, composition, error handling, `no_std`, and behavior trees.
- [Macro Compiler Internals](docs/macros/README.md) — Stage IR architecture, codegen engines, `macro_rules!` patterns, adding operators, and the behavior tree compiler.
- [Benchmarks](docs/benchmarks.md) — Transducer and behavior tree throughput, memory sizes, and DSL VM cost analysis.

## Examples

| Example | Features | Demonstrates |
|---|---|---|
| [`01_sync_push_pull`](examples/01_sync_push_pull.rs) | *(default)* | Same pipeline driven via `into_iter_sync`, `drive_sync`, and `push_sync` + `flush_sync` |
| [`02_cascading_windows`](examples/02_cascading_windows.rs) | *(default)* | Multi-stage `flat_map => filter => chunk => scan => reduce` and `take(N)` short-circuit flush |
| [`03_tokio_channel_actor`](examples/03_tokio_channel_actor.rs) | `tokio` | Bounded `mpsc` actor, idle `chunk_timeout` flushing, and graceful vs. preemptive cancellation |
| [`04_introspection_mermaid`](examples/04_introspection_mermaid.rs) | `serde` | `define_transducer!`, `pipe(...)`, `.then(...)`, `Describe`, JSON export, ASCII tree, and Mermaid |
| [`05_bt_sync_agent`](examples/05_bt_sync_agent.rs) | `bt` | `bt!`, `define_btree!`, `sequence_mem`, `switch`, `run_once`, `xform!` `pipe(...)`, and ASCII tree |
| [`06_bt_tokio_mission`](examples/06_bt_tokio_mission.rs) | `bt`, `tokio` | Snapshot `timeout` rollback, `parallel_race`, lock-free `parallel_join`, and `run_channel` preemption |
| [`07_futures_stream`](examples/07_futures_stream.rs) | `futures` | Executor-agnostic `SafeAsyncStream` pull streaming with `and_then_async` and `chunk` |
| [`08_bt_dsl_yaml`](examples/08_bt_dsl_yaml.rs) | `bt-dsl-yaml`, `tokio` | Runtime YAML mission loading, Mermaid export, `xform!` `run_channel` splicing, and policy hot-swap |
| [`09_bt_dsl_error_hook`](examples/09_bt_dsl_error_hook.rs) | `bt-dsl`, `tokio` | Inline `BtSpec` mission with `on_error` hook capturing `ErrorContext` and fallback labels |
| [`10_bt_retry_fallback`](examples/10_bt_retry_fallback.rs) | `bt` | `fallback` priority chain, `guard`, `decision`, `retry`, `repeat_n`, `retry_ticks`, and `cooldown` |
| [`11_bt_dsl_sync`](examples/11_bt_dsl_sync.rs) | `bt-dsl-json` | `CompiledSyncBt` standalone: `repeat_while`, `do_while`, `fallback_mem`, `retry`, `CompileLimits`, and Mermaid export |
| [`12_bt_dsl_async`](examples/12_bt_dsl_async.rs) | `bt-dsl-json`, `tokio` | `CompiledAsyncBt` standalone: `action_async`, `try_action_async`, `timeout` snapshot rollback, `parallel_race`, and `on_error` hook |
| [`13_bt_tokio_dsl_channel`](examples/13_bt_tokio_dsl_channel.rs) | `bt-dsl-json`, `tokio` | `CompiledAsyncBt` spliced into `xform!` via `pipe_async`, driven by `run_channel`, with hot JSON policy swap against the same `BtRegistry` |

```bash
cargo run --example 01_sync_push_pull
cargo run --example 02_cascading_windows
cargo run --example 03_tokio_channel_actor --features tokio
cargo run --example 04_introspection_mermaid --features serde
cargo run --example 05_bt_sync_agent --features bt
cargo run --example 06_bt_tokio_mission --features "bt tokio"
cargo run --example 07_futures_stream --features futures
cargo run --example 08_bt_dsl_yaml --features "bt-dsl-yaml tokio"
cargo run --example 09_bt_dsl_error_hook --features "bt-dsl tokio"
cargo run --example 10_bt_retry_fallback --features bt
cargo run --example 11_bt_dsl_sync --features bt-dsl-json
cargo run --example 12_bt_dsl_async --features "bt-dsl-json tokio"
cargo run --example 13_bt_tokio_dsl_channel --features "bt-dsl-json tokio"
```

An experimental agent skill for implementing transducers and behavior trees with the macro API is available at [`docs/skills/xform-macros/SKILL.md`](docs/skills/xform-macros/SKILL.md).

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).

## Development Workflow & Acknowledgments

The architecture, declarative macro compiler, and test suite of `xform` were built in close collaboration with **Google Antigravity**, utilizing the **Carbon**, **Neon**, and **Hydrogen** models. Treating Antigravity as an active engineering co-worker accelerated iterating on zero-cost state machine fusion, verifying `#![forbid(unsafe_code)]` invariants across all four execution quadrants, and refining the behavior tree compiler.
