# xform

[![CI](https://github.com/geronimo-iia/xform/actions/workflows/ci.yml/badge.svg)](https://github.com/geronimo-iia/xform/actions/workflows/ci.yml)
[![docs.rs](https://docs.rs/xform/badge.svg)](https://docs.rs/xform)
[![Crates.io](https://img.shields.io/crates/v/xform.svg)](https://crates.io/crates/xform)
[![MSRV](https://img.shields.io/badge/rustc-1.85+-blue.svg)](https://blog.rust-lang.org/2025/02/20/Rust-1.85.0.html)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE)

Composable transformation primitives for Rust.

Three paradigms, one protocol:

- **Transducer** — composable step functions independent of collection type or runtime (Rich Hickey, 2014, lifted to Rust ownership model)
- **Monadic composition** — `UnitResult<S, O>` with `and_then` / `map` / `or_else` — full monad stack without HKT
- **Observable unification** — Rx operators expressed as transducers; `Driver` abstraction separates push/pull/async from transformation logic
- **Behavior tree unification** — BT tick protocol as transducer step; Sequence/Selector/Parallel composite nodes as meta-transducers

## Status

Implementation complete. API is unstable. Not yet published to crates.io.

## Installation

```toml
[dependencies]
xform = { git = "https://github.com/geronimo-iia/xform" }

# Optional features
[features]
channel = ["xform/channel"]   # std::sync::mpsc driver
async   = ["xform/async"]     # tokio::sync::mpsc driver (requires tokio)
```

## Quick Start

```rust
use xform::{transduce, Filter, Map, Transducer};

// Minimal sink: collects into Vec
use xform::{Reducer, Step};
struct Collect<T>(std::marker::PhantomData<T>);
impl<T> Reducer<T> for Collect<T> {
    type Result = Vec<T>;
    fn init(&self) -> Vec<T> { vec![] }
    fn step(&mut self, mut acc: Vec<T>, x: T) -> Step<Vec<T>> { acc.push(x); Step::Continue(acc) }
    fn complete(&mut self, acc: Vec<T>) -> Vec<T> { acc }
}

// filter(even) → map(×2) — nesting is inside-out: data flows left-to-right
let result = transduce(
    Filter(|x: &i32| x % 2 == 0).apply(Map(|x: i32| x * 2).apply(Collect::new())),
    [1, 2, 3, 4, 5],
);
assert_eq!(result, vec![4, 8]);
```

### Behavior Tree

```rust
use xform::{Node, Outcome, Sequence, Selector};

// Sequence: all children must succeed
let mut tree: Sequence<i32, i32> = Sequence::new(vec![
    Box::new(ThresholdGuard(5)),  // condition: input > 5
    Box::new(AddToState(99)),     // action: runs only if guard passes
]);
assert!(tree.step(tree.init(), 10).is_success());
assert!(tree.step(tree.init(), 3).is_failure());
```

### Reactive Step

```rust
use xform::reactive::{ReactiveStep, Reaction, reactive_transduce};

struct Collector;
impl ReactiveStep<i32, String> for Collector {
    type State = Vec<i32>;
    fn init(&self) -> Vec<i32> { vec![] }
    fn step(&mut self, mut acc: Vec<i32>, x: i32) -> Reaction<Vec<i32>, String> {
        acc.push(x);
        Reaction::Continue(acc)
    }
    fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> { acc }
    fn on_error(&mut self, acc: Vec<i32>, _err: String) -> Vec<i32> { acc }
}

// stops at first Err; items before it are preserved
let result = reactive_transduce(Collector, vec![Ok(1), Ok(2), Err("boom".into()), Ok(3)]);
assert_eq!(result, vec![1, 2]);
```

### Unified (transducer + BT + reactive)

See [`examples/05_unified.rs`](examples/05_unified.rs) — sensor stream → transducer pipeline → BT alarm decision → reactive error recovery.

### Async Nodes (feature `async-nodes`)

```rust
use xform::{async_node::AsyncNode, ConcurrentAsyncParallel, Outcome, ParallelPolicy};

struct Sensor { threshold: u32 }

#[async_trait::async_trait]
impl AsyncNode<u32> for Sensor {
    type State = u32;
    async fn init(&self) -> u32 { 0 }
    async fn step(&mut self, state: u32, input: u32) -> Outcome<u32> {
        let next = state + input;
        if next >= self.threshold { Outcome::Success(next) } else { Outcome::Running(next) }
    }
}

// Two sensors polled concurrently each tick via join_all
let mut par = ConcurrentAsyncParallel::<u32, u32>::new(
    vec![Box::new(Sensor { threshold: 10 }), Box::new(Sensor { threshold: 10 })],
    ParallelPolicy::RequireAll,
);
let states = par.init().await;           // [0, 0]
let states = par.step(states, 6).await;  // Running([6, 6])
let done   = par.step(states.take_state(), 5).await;  // Success([11, 11])
assert!(done.is_success());
```

## Feature Flags

| Feature | Default | Description |
|---------|---------|-------------|
| `channel` | off | `ChannelDriver<A>` backed by `std::sync::mpsc` |
| `async` | off | `TokioChannelDriver<A>` backed by `tokio::sync::mpsc` |
| `async-nodes` | off | `AsyncNode` trait + async composites (`AsyncSequence`, `AsyncSelector`, `AsyncParallel`, `ConcurrentAsyncParallel`) |

## Examples

Run any example with `cargo run --example <name>`:

| Example | What it shows |
|---------|---------------|
| [`01_transducers`](examples/01_transducers.rs) | All six primitives (Map/Filter/Scan/Take/TakeWhile/FlatMap) + nested composition |
| [`02_behavior_tree`](examples/02_behavior_tree.rs) | `Node` trait, Sequence, Selector, Parallel with condition guard |
| [`03_reactive`](examples/03_reactive.rs) | `Reaction`, `ReactiveStep`, `reactive_transduce` with error and early Done |
| [`04_drivers`](examples/04_drivers.rs) | `Driver` trait, `IterDriver`; `ChannelDriver` and `TokioChannelDriver` when feature-enabled |
| [`05_unified`](examples/05_unified.rs) | All three paradigms composing — transducer pipeline + BT decision + reactive error recovery |
| [`06_async_nodes`](examples/06_async_nodes.rs) | `AsyncNode`, `AsyncSequence`, `ConcurrentAsyncParallel` — requires `async-nodes` feature |

```bash
cargo run --example 05_unified
cargo run --example 04_drivers --all-features
cargo run --example 06_async_nodes --features async-nodes
```

## API Overview

All public types re-exported from the crate root:

```rust
use xform::{
    // Core
    Reducer, Step, transduce,
    // Transducers
    Transducer, Map, Filter, Scan, Take, TakeWhile, FlatMap,
    // Monadic
    UnitResult, UnitError,
    // Behavior tree
    Node, DynNode, Outcome, ParallelPolicy,
    Sequence, Selector, Parallel,
    // Reactive (module)
    reactive::{Reaction, ReactiveStep, reactive_transduce},
    // Driver (module)
    driver::{Driver, IterDriver},
    // Feature-gated drivers
    driver::ChannelDriver,       // feature = "channel"
    driver::TokioChannelDriver,  // feature = "async"
    // Async BT nodes (feature = "async-nodes")
    async_node::AsyncNode,
    AsyncSequence, AsyncSelector, AsyncParallel, ConcurrentAsyncParallel,
    // Fan-out reducer
    ZipReducer,
};
```

## Design Documents

- [Transducer design](docs/transducer.md) — core primitive, taxonomy, Rust GAT trait design
- [Monadic structure](docs/monadic-structure.md) — `UnitResult<S, O>` monad, combinators, monad laws
- [Observable unification](docs/observable.md) — Rx operator mapping, `ReactiveStep`, driver abstraction
- [Behavior tree unification](docs/behavior-tree.md) — BT tick protocol, composite meta-transducers

## Development

```bash
cargo test
cargo test --all-features
cargo clippy --all-targets --all-features
cargo fmt --check
cargo doc --no-deps --open
```

## License

MIT OR Apache-2.0
