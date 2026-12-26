# xform

[![CI](https://github.com/geronimo-iia/xform/actions/workflows/ci.yml/badge.svg)](https://github.com/geronimo-iia/xform/actions/workflows/ci.yml)
[![docs.rs](https://docs.rs/xform/badge.svg)](https://docs.rs/xform)
[![Crates.io](https://img.shields.io/crates/v/xform.svg)](https://crates.io/crates/xform)
[![MSRV](https://img.shields.io/badge/rustc-1.100+-blue.svg)](https://www.rust-lang.org)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE)

Composable transformation primitives for Rust: transducers, behavior trees, and reactive streams unified under a single owned-state step model.

- **Transducers** — zero-dispatch GAT-based step transformations (`Map`, `Filter`, `Scan`, `Chunk`, `Dedupe`, `Window`, `Take`, `FlatMap`, `Compose` / `.then()`) decoupled from collection and runtime
- **Monadic step results** — concrete `UnitResult<S, O, E = UnitError>` with `and_then` / `map` / `or_else` / `or_else_err`, bridged directly into `Transducer`, `Node`, and `ReactiveStep` via `UnitStep`
- **Behavior trees** — owned-state `Node<Stimulus>` with `Outcome<S>` (`Running` / `Success` / `Failure` / `Interrupted`), reactive preemption (`ReactiveSequence`, `ReactiveSelector`), `Switch`, `IfThenElse`, `Retry`, `Cooldown`, and native RPITIT `AsyncNode` parity
- **Reactive streams & drivers** — `TransducerReactive`, pure logical-time `TimedInput<A>` (`Debounce` / `Throttle`), `IterDriver`, `BatchDriver`, `MulticastDriver`, `ChannelDriver`, `BoundedTokioChannelDriver`, `StreamDriver`, and hierarchical `CancellationToken`
- **Embedded & inspectable** — `#![no_std]` + `alloc` core with zero default external dependencies, plus optional `Describe` introspection (ASCII tree, Mermaid, `serde`, `schemars`, `#[derive(Describe)]`) and `tracing`

## Positioning & Scope

Connecting stream transducers, reactive streams, and behavior trees has well-established roots in **Mealy coalgebras** and **Arrowized FRP / Monadic Stream Functions** (e.g., Haskell's `dunai` / `bearriver`). `xform` brings that Mealy-style unification to **Rust's move-semantic owned-state model** — with GAT static fusion, native RPITIT async parity, `#![no_std]` + `alloc` support, and zero blackboard or ECS coupling.

- **Where `xform` should shines:** deterministic **10–30 node control & robotics loops**, embedded state machines, and **typed async AI/tool agent loops** where raw stream conditioning (`Filter`/`Scan`/`Dedupe`/`Debounce`) fuses directly into a behavior tree (`BtReducer`) with checkpointable owned state and guard preemption.
- **When another tool fits better:** for **100+ node designer-edited game AI trees** with live visual editors and runtime XML/RON reloading, dynamic-blackboard engines such as `BehaviorTree.CPP` or `bonsai-bt` are more ergonomic than threading a single typed `State` struct across deep heterogeneous subtrees.

## Status

API is pre-1.0 (`0.1.0`) and still evolving. Not yet published to crates.io.

## Installation

```toml
[dependencies]
xform = { git = "https://github.com/geronimo-iia/xform" }
```

### `#![no_std]` + `alloc` Usage

`xform` defaults to `std`, which implies `alloc`. For embedded or `no_std` targets with an allocator, disable default features and enable `alloc` (optionally adding `describe` or `async-nodes`, both of which work in `no_std + alloc`):

```toml
[dependencies]
xform = { git = "https://github.com/geronimo-iia/xform", default-features = false, features = ["alloc"] }
```

## Quick Start

### Transducers & Built-in Sinks

```rust
use xform::prelude::*;

// Left-to-right zero-dispatch composition via `.then()`
let pipeline = Filter(|x: &i32| x % 2 == 0)
    .then(Map(|x: i32| x * 10))
    .then(Take(3));

let result = transduce(pipeline.apply(Collect::new()), 1..=10);
assert_eq!(result, vec![20, 40, 60]);
```

### Behavior Trees with Owned State & Macros

```rust
use xform::prelude::*;

let mut tree: ReactiveSequence<i32, i32> = reactive_sequence![
    condition(|x: &i32| *x > 5),
    action(|acc: i32, x: i32| Outcome::Success(acc + x)),
];

assert_eq!(tree.step(tree.init(), 10), Outcome::Success(10));
assert_eq!(tree.step(tree.init(), 3), Outcome::Failure(0));
```

### Zero-Glue Unification (`Transducer` + `BtReducer` + `TransducerReactive`)

```rust
use xform::prelude::*;

let high = Filter(|v: &i32| *v > 300);
let alarm_tree: Selector<i32, Vec<String>> = selector![
    sequence![
        high.into_condition::<Vec<String>>(),
        action(|mut log: Vec<String>, v: i32| {
            log.push(format!("ALARM:{v}"));
            Outcome::Success(log)
        }),
    ],
    action(|mut log: Vec<String>, v: i32| {
        log.push(format!("ok:{v}"));
        Outcome::Success(log)
    }),
];

let fused = Map(|raw: i32| raw * 10)
    .then(Filter(|v: &i32| *v <= 500))
    .apply(BtReducer::continuous(alarm_tree));

let log = reactive_transduce(
    TransducerReactive::new(fused),
    [Ok(60), Ok(20), Ok(40), Err("CRC"), Ok(10)],
);
assert_eq!(log, vec!["ok:200", "ALARM:400"]);
```

### Native RPITIT Async Nodes (features `async-nodes`, `async`)

```rust
use std::time::Duration;
use xform::prelude::*;

struct FastNode;

impl AsyncNode<u32> for FastNode {
    type State = u32;
    async fn init(&self) -> u32 { 0 }
    async fn step(&mut self, state: u32, input: u32) -> Outcome<u32> {
        Outcome::Success(state + input)
    }
}

# #[tokio::main(flavor = "current_thread")]
# async fn main() {
let mut seq = AsyncSequence::<u32, u32>::new(vec![
    Box::new(SyncToAsync::new(condition(|x: &u32| *x > 0))),
    Box::new(AsyncTimeout::new(FastNode, Duration::from_secs(1))),
]);
assert_eq!(seq.step(seq.init().await, 7).await, Outcome::Success(7));
# }
```

## Feature Flags

| Feature | Default | Implies | Description |
|---------|---------|---------|-------------|
| `std` | **on** | `alloc` | Standard library support (`StdClock`, `Cooldown::new`) |
| `alloc` | via `std` | — | Core `#![no_std]` + `alloc` support (zero external dependencies) |
| `channel` | off | `std` | `ChannelDriver<A>` and `BoundedChannelDriver<A>` (`std::sync::mpsc`) |
| `async` | off | `std` | `TokioChannelDriver`, `BoundedTokioChannelDriver`, `StreamDriver`, `async_reactive_transduce`, async-notifying `CancellationToken::cancelled()` |
| `async-nodes` | off | `alloc` | Native RPITIT `AsyncNode`, async composites (`AsyncSequence`, `AsyncSelector`, `AsyncParallel`, `ConcurrentAsyncParallel`, `ConcurrentAsyncRace`), and async decorators (`SyncToAsync`, `AsyncRetry`, etc.; `AsyncTimeout` also requires `async`). Works in `#![no_std]` + `alloc`. |
| `describe` | off | `alloc` | `Describe`, `Descriptor`, `NodeKind`, `Named<T>`, `.named("...")`, `to_tree_string()`, `to_mermaid()` |
| `serde` | off | `describe` | `Serialize` / `Deserialize` on `Descriptor` and `NodeKind` |
| `schema` | off | `serde` | `Descriptor::params_schema` via `schemars` + `serde_json` |
| `derive` | off | `describe` | `#[derive(Describe)]` proc-macro (`xform-derive`) |
| `tracing` | off | — | `Traced<N>`, `TracedReducer<R>`, and `AsyncTraced<N>` (with `async-nodes`) |

## Examples

| Example | Required features | What it shows |
|---------|-------------------|---------------|
| [`01_transducers`](examples/01_transducers.rs) | *(default)* | `.then()` composition, built-in sinks (`Collect`, `Fold`, `Count`), `Chunk`, `Dedupe`, `PartitionReducer` |
| [`02_behavior_tree`](examples/02_behavior_tree.rs) | *(default)* | `prelude::*`, `Condition`/`Action`, `sequence!`/`selector!`, `IfThenElse`, `Retry`, `ReactiveSequence` preemption |
| [`03_reactive`](examples/03_reactive.rs) | *(default)* | `TransducerReactive`, pure `TimedInput` (`Debounce` / `Throttle`), custom error recovery |
| [`04_drivers`](examples/04_drivers.rs) | *(optional `channel`, `async`)* | `IterDriver`, hierarchical `CancellationToken::child()`, `MulticastPolicy::FirstDone`, `BoundedTokioChannelDriver::run_batched`, `StreamDriver` |
| [`05_unified`](examples/05_unified.rs) | *(default)* | Zero-glue single-pass pipeline: `Map.then(Filter).then(UnitStep).apply(BtReducer::continuous(...))`, `Filter::into_condition`, `TransducerReactive` |
| [`06_async_nodes`](examples/06_async_nodes.rs) | `async-nodes`, `async` | Native RPITIT `AsyncNode`, `SyncToAsync`, `AsyncTimeout`, `ConcurrentAsyncRace` |
| [`07_introspection`](examples/07_introspection.rs) | `describe`, `schema` | `Describe`, `.named("...")`, `to_tree_string()`, `to_mermaid()`, `schemars` JSON schema export |
| [`08_reactive_bt_agent`](examples/08_reactive_bt_agent.rs) | `async-nodes`, `async` | Robotics/agent control loop: stream conditioning, `ReactiveSequence` safety preemption, `AsyncRetry` + `AsyncTimeout` |

```bash
cargo run --example 05_unified
cargo run --example 04_drivers --all-features
cargo run --example 07_introspection --features "describe,schema"
cargo run --example 08_reactive_bt_agent --features "async-nodes,async"
```

## API Overview

Most applications can import `use xform::prelude::*;`. All public items are also re-exported from the crate root:

```rust
use xform::{
    // Core & Errors
    Reducer, Step, transduce, XformError,
    // Transducers & Composition
    Transducer, TransducerExt, Compose, compose,
    Map, Filter, FilterMap, Inspect, FlatMap,
    Scan, Chunk, Window, Dedupe, DedupeBy, Skip, SkipWhile, Enumerate,
    Take, TakeWhile, ZipReducer, PartitionReducer,
    // Built-in Sinks
    Collect, Fold, Count, First, Last, ForEach,
    // Monadic & Cross-Paradigm Bridges
    UnitResult, UnitError, UnitStep, BtReducer, BtDrivePolicy, BtReactive,
    SimpleScheduler, YieldToken, SchedulerHandle,
    // Behavior Trees (Sync)
    Node, DynNode, Outcome, ParallelPolicy,
    Condition, Action, AlwaysSucceed, AlwaysFail, Wait, condition, action,
    Sequence, ReactiveSequence, Selector, ReactiveSelector, Parallel, Switch,
    Inverter, ForceSuccess, ForceFailure, Repeat, Retry, RepeatWhile, RepeatUntil,
    IfThenElse, Guard, NodeMapState, Clock, Cooldown,
    // Reactive
    Reaction, ReactiveStep, reactive_transduce, TransducerReactive,
    TimedInput, Debounce, Throttle,
    // Drivers (module)
    driver::{Driver, DriverExt, IterDriver, BatchDriver, MulticastDriver, MulticastPolicy,
             CancellationToken, CancellationHandle},
};
```

## Design Documents

- [Transducer design](docs/transducer.md) — core protocol, `Compose`/`.then()`, transducers, sinks, `PartitionReducer`
- [Monadic structure](docs/monadic-structure.md) — `UnitResult<S, O, E>`, exact monad-law scope, `UnitStep` bridges, `SimpleScheduler`
- [Behavior tree unification](docs/behavior-tree.md) — `Outcome`, state-polymorphic leaves, reactive composites, `Switch`, `BtReducer`, RPITIT `AsyncNode`
- [Observable unification](docs/observable.md) — `TransducerReactive`, `TimedInput` (`Debounce`/`Throttle`), bounded/batched async drivers, `StreamDriver`, hierarchical cancellation
- [Introspection & observability](docs/introspection.md) — `Describe`, `Descriptor`, `Named`, ASCII/Mermaid rendering, `schemars`, `#[derive(Describe)]`, `tracing`

## Development

```bash
cargo fmt --check
cargo check --no-default-features --features alloc
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
cargo test --all-features
cargo test --doc --all-features
```

## License

MIT OR Apache-2.0
