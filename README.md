# xform

[![CI](https://github.com/geronimo-iia/xform/actions/workflows/ci.yml/badge.svg)](https://github.com/geronimo-iia/xform/actions/workflows/ci.yml)
[![docs.rs](https://docs.rs/xform/badge.svg)](https://docs.rs/xform)
[![Crates.io](https://img.shields.io/crates/v/xform.svg)](https://crates.io/crates/xform)
[![MSRV](https://img.shields.io/badge/rustc-1.100+-blue.svg)](https://www.rust-lang.org)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE)

**Compile-time loop-fused monadic transducers for push and pull pipelines in pure safe Rust.**

- **Zero `unsafe` (`#![forbid(unsafe_code)]`)** and **`#![no_std]` + `alloc` core** with zero default external dependencies and zero proc-macro compile bloat
- **Single pipeline, four execution quadrants:** write a pipeline once with `xform!` or `define_transducer!` and drive it as a synchronous `Iterator`, a fused internal loop, an incremental push sink, an executor-agnostic `futures_core::Stream`, or a bounded Tokio `mpsc` actor
- **Flat loop fusion:** compiles down to a single flat state machine (`0 bytes` ZST for non-capturing stateless pipelines; `<= 88 bytes` `push_async` future on a 4-stage async pipeline vs. `200 bytes` for nested RPITIT combinators)
- **Built-in introspection:** every pipeline automatically implements `Describe` with zero per-item overhead, exporting ASCII trees, Mermaid flowcharts, and optional `serde` JSON

---

## Four-Quadrant Execution Model

| Quadrant | Driver | Control Flow | Effect Model |
|---|---|---|---|
| **Sync Pull** | `into_iter_sync`, `drive_sync`, `collect_sync` | Downstream pulls (`Iterator`) or fused internal loop | Pure / `Result<T, E>` + cascading flush |
| **Sync Push** | `push_sync` + `flush_sync` | Upstream pushes (callbacks, parsers, actors) | Pure / `Result<T, E>` + `StepFlow` |
| **Async Pull** (`futures`) | `into_stream` (`SafeAsyncStream`) | Downstream polls `futures_core::Stream` (zero `unsafe`, 1 alloc/stream) | `Future` + `Result<T, E>` + cascading flush |
| **Async Push** (`tokio`) | `push_async` + `flush_async`, `run_channel` | Bounded `mpsc` actor with `biased;` `CancellationToken` & `chunk_timeout` | `Future` + `Result<T, E>` + `StopReason` |

Pipelines without `*_async` or `chunk_timeout` stages automatically implement **both** `SyncTransducer` and `AsyncTransducer`.

---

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

// Pull as a standard Iterator, or drive in a fused internal loop:
assert_eq!(pipe.collect_sync([1, 2, 3]), Ok(vec![12, 50]));
```

---

## Memory & Fusion Benchmarks

Measured with Criterion (`cargo bench --all-features --bench fusion_bench -- --quick`) on Apple Silicon (`rustc 1.100.1 --edition 2024 -O`):

| Workload | `xform!` | Baseline | Result |
|---|---|---|---|
| **Stateless 3-stage struct size** (`map => filter => map`) | **`0 bytes` (ZST)** | `0 bytes` (`std::iter`) | Zero-sized type |
| **4-stage async `push_async` future** (`flat_map => filter => chunk => and_then_async`) | **`<= 88 bytes`** | `200 bytes` (RPITIT chain) | **>2.2× smaller** future state |
| **Sync linear 100k** (`map => filter => scan => take`) | **`42.6 µs`** (`drive_sync`) / `44.6 µs` (`into_iter_sync`) | `39.6 µs` (hand-written `for`) / `38.0 µs` (`std::iter`) | Within ~7% of raw hand-written loop |
| **Sync windowed expansion** (`flat_map => filter => chunk(64) => reduce`) | **`50.1 µs`** (`drive_sync`) | `50.4 µs` (hand-written nested loops) | **Parity** with hand-written nested loops |
| **Async monadic fusion** (`flat_map => filter => chunk(32) => and_then_async`) | **`32.4 µs`** (`push_async`) | `40.8 µs` (RPITIT combinators) / `36.1 µs` (`futures_util::stream`) | **26% faster** than RPITIT; **12% faster** than `futures_util` |
| **Tokio `run_channel`** (50k items, bounded `mpsc::channel(256)`) | **`8.31 ms`** (**6.0 Melem/s**) | — | Full backpressure + cancellation loop |

---

## Operator Catalog

Every stage accepts an optional leading `["label"]` annotation for `Describe` and `tracing`.

| Category | Operator | Mode | Flush Behavior |
|---|---|---|---|
| **Stateless** | `map(f)`, `filter(p)`, `filter_map(f)`, `inspect(f)` / `tap(f)` | Sync & Async | Pass-through |
| **Fallible** | `try_map(f)` / `and_then(f)`, `try_filter(p)` | Sync & Async | Short-circuits on `Err(e)` |
| **Async** | `map_async(f)`, `and_then_async(f)`, `filter_map_async(f)`, `try_filter_map_async(f)` | Async only | Pass-through / short-circuits on `Err(e)` |
| **1-to-Many** | `flat_map(f)`, `flatten()` | Sync & Async | Drained depth-first before flush |
| **Slicing** | `take(n)`, `skip(n)`, `take_while(p)`, `skip_while(p)` | Sync & Async | `take*` returns `StepFlow::SourceDone` and flushes downstream accumulators |
| **Stateful** | `enumerate()`, `dedup()`, `scan(init, f)` | Sync & Async | Pass-through |
| **Windowing** | `chunk(n)`, `batch(n)` | Sync & Async | `chunk` flushes partial remainder; `batch` drops partial remainder |
| **Timed Window** | `chunk_timeout(n, dur)` (`std`) | Async only | Flushes on `len == n`, idle timeout `dur`, or final flush |
| **Reducing** | `reduce(init, f)` / `fold(init, f)` | Sync & Async | Emits accumulated value once on flush |
| **Composition** | `pipe(sub)`, `pipe_async(sub)`, `.then(next)`, `.then_async(next)` | Matches sub | Cascades flush upstream-to-downstream |

---

## Tokio Integration (`feature = "tokio"`)

`AsyncTransducer::run_channel` connects bounded `tokio::sync::mpsc` channels with a `biased; tokio::select!` loop prioritizing `CancellationToken`, idle `chunk_timeout` deadlines, and incoming messages:

```rust,ignore
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use xform::{AsyncTransducer, StopReason, xform};

let pipe = xform!(u32, &'static str {
    ["batch"]  chunk_timeout(32, Duration::from_millis(50)) =>
    ["persist"] and_then_async(|batch| async move {
        Ok(batch.into_iter().sum::<u32>())
    }) =>
});

let (in_tx, in_rx) = mpsc::channel(256);
let (out_tx, out_rx) = mpsc::channel(256);
let cancel = CancellationToken::new();

let reason: StopReason = pipe.run_channel(in_rx, out_tx, cancel).await;
```

---

## Compile-Time Introspection & Mermaid Export

Every `xform!`, `define_transducer!`, and `Then` pipeline implements `Describe`:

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

`desc.to_mermaid()` emits a valid, escaped `flowchart LR` diagram with distinct shapes per `StageKind` and nested `subgraph` blocks for composed sub-pipelines:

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

---

## Feature Flags & `#![no_std]`

| Feature | Default | Implies | Description |
|---|---|---|---|
| `std` | **on** | `alloc` | Standard library support (`chunk_timeout`, `Instant` deadlines) |
| `alloc` | via `std` | — | Core `#![no_std]` + `alloc` support (zero external dependencies) |
| `futures` | off | `std` | Zero-`unsafe` `SafeAsyncStream` (`futures_core::Stream` adapter via `into_stream`) |
| `tokio` | off | `std`, `futures` | Bounded `run_channel`, `StopReason`, biased `CancellationToken`, and Tokio clock alignment |
| `serde` | off | `alloc` | `Serialize` / `Deserialize` for `PipelineDescriptor`, `StageDescriptor`, `StageKind`, `StepFlow`, `StopReason` |
| `tracing` | off | `alloc` | Lightweight `tracing::trace!` on explicitly `["labeled"]` stages and `tracing::debug!` on fallible errors |

For `#![no_std]` + `alloc` environments:

```toml
[dependencies]
xform = { version = "0.2", default-features = false, features = ["alloc"] }
```

---

## Examples

| Example | Features | Demonstrates |
|---|---|---|
| [`01_sync_push_pull`](examples/01_sync_push_pull.rs) | *(default)* | Same pipeline driven via `into_iter_sync`, `drive_sync`, and `push_sync` + `flush_sync` |
| [`02_cascading_windows`](examples/02_cascading_windows.rs) | *(default)* | Multi-stage `flat_map => filter => chunk => scan => reduce` and `take(N)` short-circuit flush |
| [`03_tokio_channel_actor`](examples/03_tokio_channel_actor.rs) | `tokio` | Bounded `mpsc` actor, idle `chunk_timeout` flushing, and graceful vs. preemptive cancellation |
| [`04_introspection_mermaid`](examples/04_introspection_mermaid.rs) | `serde` | `define_transducer!`, `pipe(...)`, `.then(...)`, `Describe`, JSON export, ASCII tree, and Mermaid |

```bash
cargo run --example 01_sync_push_pull
cargo run --example 02_cascading_windows
cargo run --example 03_tokio_channel_actor --features tokio
cargo run --example 04_introspection_mermaid --features serde
```

---

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).
