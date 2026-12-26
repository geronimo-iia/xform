# AGENTS.md — Working on xform

## Working Rules

- **Verify empirically:** Never assume library, macro, or runtime behavior — test with minimal code first or inspect the installed crate source before recommending or designing around it. Say *"I don't know, let me test"* instead of guessing.
- **Escalate blockers:** When hitting a test failure, design conflict, unexpected dependency, or architectural ambiguity, **stop and escalate** instead of silently picking a workaround or changing a public interface. Report:
  1. **Context** — what happened and what failed
  2. **Impact** — what this blocks and which components are affected
  3. **Alternatives** — 2–3 options with pros, cons, and risks
  4. **Recommendation** — suggested option, clearly marked as a suggestion

## Project & Architecture

`xform` is a composable transformation primitives library in pure Rust (`#![no_std]` + `alloc` core, zero default external dependencies). It brings a Mealy / Monadic-Stream-Function unification of three paradigms to Rust's move-semantic owned-state model:

- **Transducer** — composable GAT-based step functions (`Compose`/`.then()`) independent of collection type or runtime
- **Monadic composition** — concrete `UnitResult<S, O, E = UnitError>` with `and_then` / `map` / `or_else` / `or_else_err`, bridged to all protocols via `UnitStep`
- **Observable unification** — Rx operators as transducers (`TransducerReactive`, `TimedInput`, `Debounce`, `Throttle`); `Driver` separates pull/channel/async/`Stream`/multicast/cancellation from transformation logic
- **Behavior tree unification** — owned-state `Node<Stimulus>` with `Outcome<S>` (`Running`/`Success`/`Failure`/`Interrupted`), reactive preemption, `BtReducer`, and native RPITIT `AsyncNode` parity

### Design Principles

- **Protocol Unification:** `Outcome<S>` extends `Step<S>` with `Failure` and `Interrupted`. `BtReducer`, `BtReactive`, `Filter::into_condition`, `TransducerReactive`, and `UnitStep` connect all protocols mechanically at the Rust type level.
- **Owned State Threading:** Every node receives its state as an owned value and returns a new owned state. No blackboard, no `HashMap`, no string keys.
- **Zero-Cost Composition:** GAT-based typed composition (`Transducer`, `Compose`, decorators) with monomorphisation by default. Dynamic dispatch (`DynNode`, `DynAsyncNode`) is opt-in for heterogeneous composites.
- **No Framework Coupling:** ECS-agnostic, runtime-agnostic, `#![no_std]` + `alloc` core.

## Module Structure

| Module / Crate | Role |
|---|---|
| `reducer` | Core `Reducer` trait, `Step` enum, `transduce` function |
| `transducer` | `Transducer` / `TransducerExt`, `Compose`, plus `stateless`, `stateful`, `terminating`, and `fanout` submodules (`Map`, `Filter`, `FilterMap`, `Inspect`, `FlatMap`, `Scan`, `Chunk`, `Window`, `Dedupe`, `DedupeBy`, `Skip`, `SkipWhile`, `Enumerate`, `Take`, `TakeWhile`, `ZipReducer`, `PartitionReducer`; all re-exported at `transducer::*`) |
| `sink` | Built-in terminal reducers: `Collect`, `Fold`, `Count`, `First`, `Last`, `ForEach` |
| `unit_result` | `UnitResult<S, O, E = UnitError>` and `UnitError` |
| `bridge` | Cross-paradigm bridges: `BtReducer`, `BtDrivePolicy`, `BtReactive`, `Filter::into_condition`/`Condition::into_filter`, `UnitStep` |
| `node` | `Node`, `NodeExt`, `Outcome`, `ParallelPolicy`, `DynNode`, state-polymorphic leaves (`Condition`, `Action`, `AlwaysSucceed`, `AlwaysFail`, `Wait`) |
| `composite` | `sequence`, `selector`, `parallel`, and `switch` submodules (`Sequence`, `ReactiveSequence`, `Selector`, `ReactiveSelector`, `Parallel`, `BTreeMap`-backed `Switch`; all re-exported at `composite::*`) |
| `decorator` | `outcome`, `loops`, `branching`, and `cooldown` submodules (`Inverter`, `ForceSuccess`, `ForceFailure`, `Repeat`, `Retry`, `RepeatWhile`, `RepeatUntil`, `IfThenElse`, `Guard`, `NodeMapState`, `Clock`, `StdClock`, `Cooldown`; all re-exported at `decorator::*`) |
| `reactive` | `Reaction`, `ReactiveStep`, `reactive_transduce`, `async_reactive_transduce`, `TransducerReactive`, `TimedInput`, `Debounce`, `Throttle` |
| `driver` | `Driver`, `DriverExt`, `IterDriver`, `BatchDriver`, `MulticastDriver`/`MulticastPolicy`, hierarchical `CancellationToken`, `ChannelDriver`/`BoundedChannelDriver`, `TokioChannelDriver`/`BoundedTokioChannelDriver`, `StreamDriver` |
| `async_node` | Native RPITIT `AsyncNode` trait and object-safe `DynAsyncNode` (`async-nodes`) |
| `async_composite` | `sequence`, `selector`, and `parallel` submodules (`AsyncSequence`, `AsyncSelector`, `AsyncParallel`, `ConcurrentAsyncParallel`, `ConcurrentAsyncRace`; all re-exported at `async_composite::*`, feature `async-nodes`) |
| `async_decorator` | `SyncToAsync` plus `outcome`, `loops`, and `control` submodules (`AsyncInverter`, `AsyncForceSuccess`, `AsyncForceFailure`, `AsyncRepeat`, `AsyncRetry`, `AsyncNodeMapState`, `AsyncIfThenElse`, `AsyncTimeout`; all re-exported at `async_decorator::*`, features `async-nodes` + `async`) |
| `describe` | Unified `Describe`, `Descriptor`, `NodeKind`, `Named<T>`, `to_tree_string()`, `to_mermaid()` (`describe`, `serde`, `schema`) |
| `trace` | `Traced<N>`, `AsyncTraced<N>`, `TracedReducer<R>` (`tracing`) |
| `scheduler` | `SimpleScheduler`, `YieldToken`, `SchedulerHandle` |
| `error` | `#![no_std]` `XformError` (`core::error::Error`) |
| `macros` | `sequence!`, `reactive_sequence!`, `selector!`, `reactive_selector!`, `parallel!` |
| `prelude` | Convenience re-export module |
| `xform-derive` | Workspace proc-macro crate providing `#[derive(Describe)]` (`derive`) |

## Feature Flags

| Feature | Default | Description |
|---------|---------|-------------|
| `std` | on | Standard library support (`StdClock`, `Cooldown::new`), implies `alloc` |
| `alloc` | via `std` | `#![no_std]` + `alloc` core support |
| `channel` | off | `ChannelDriver<A>` and `BoundedChannelDriver<A>` (`std::sync::mpsc`) |
| `async` | off | `TokioChannelDriver`, `BoundedTokioChannelDriver`, `StreamDriver`, `async_reactive_transduce`, async-notifying `CancellationToken` |
| `async-nodes` | off | RPITIT `AsyncNode`, async composites & decorators (`AsyncTimeout` also requires `async`) |
| `describe` | off | `Describe`, `Descriptor`, `NodeKind`, `Named<T>`, tree & Mermaid renderers |
| `serde` | off | `Serialize`/`Deserialize` on `Descriptor` & `NodeKind` (implies `describe`) |
| `schema` | off | `Descriptor::params_schema` via `schemars` + `serde_json` (implies `serde`) |
| `derive` | off | `#[derive(Describe)]` from `xform-derive` (implies `describe`) |
| `tracing` | off | `Traced<N>`, `AsyncTraced<N>`, `TracedReducer<R>` |

## Build, Test & Lint

```bash
cargo fmt --check
cargo check --no-default-features --features alloc
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
cargo test
cargo test --all-features
cargo test --doc --all-features
```

## Code Style & Commits

- **Rust:** 2024 edition, MSRV `1.100`.
- **Linting:** `clippy::pedantic` — resolve all warnings.
- **Errors:** `#![no_std]` `core::error::Error` enums (`XformError`, `UnitError`).
- **Comments:** Keep comments minimal — explain *why*, not *what*.
- **Commits:** Conventional commits, single line, no body (`type(scope): short description`).

## Documentation

- **[docs/transducer.md](docs/transducer.md)** — Core primitive, `Compose`/`.then()`, transducers, sinks, `PartitionReducer`.
- **[docs/monadic-structure.md](docs/monadic-structure.md)** — `UnitResult<S, O, E>`, exact monad-law scope, `UnitStep` bridges, `SimpleScheduler`.
- **[docs/observable.md](docs/observable.md)** — `TransducerReactive`, `TimedInput` (`Debounce`/`Throttle`), async drivers, `StreamDriver`, hierarchical cancellation.
- **[docs/behavior-tree.md](docs/behavior-tree.md)** — BT tick protocol, reactive composites, decorators, `Switch`, `BtReducer`, RPITIT `AsyncNode`.
- **[docs/introspection.md](docs/introspection.md)** — `Describe`, `Descriptor`, `Named`, ASCII/Mermaid rendering, `schemars`, `#[derive(Describe)]`, `tracing`.
- **[docs/brainstorm/sota-comparison.md](docs/brainstorm/sota-comparison.md)** — SOTA comparison and positioning notes.
- **[docs/brainstorm/improvements.md](docs/brainstorm/improvements.md)** — Evaluated improvement roadmap.
