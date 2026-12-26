# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **Core & Composition:**
  - `Reducer` trait (`init` / `step` / `complete`), `Step<R>`, and `transduce`
  - `Transducer` trait with GAT `Reducer<R>`, first-class `Compose<F, G, M>`, `compose()`, and `TransducerExt::then()` for left-to-right static fusion
  - Transducers: `Map`, `Filter`, `FilterMap`, `Inspect`, `FlatMap`, `Scan`, `Chunk`, `Window`, `Dedupe`, `DedupeBy`, `Skip`, `SkipWhile`, `Enumerate`, `Take`, `TakeWhile`
  - Fan-out & splitting reducers: `ZipReducer` and zero-clone `PartitionReducer`
  - Built-in sinks (`sink` module): `Collect`, `Fold`, `Count`, `First`, `Last`, `ForEach`
  - `#![no_std]` + `alloc` core support (`default = ["std"]`, `std = ["alloc"]`) and zero-dependency `XformError` (`core::error::Error`) with `BatchDriver::try_new`, `Chunk::try_new`, `Window::try_new`, and `Parallel::try_new`
- **Monadic Composition & Bridges:**
  - `UnitResult<S, O, E = UnitError>` with `map`, `map_state`, `map_err`, `and_then`, `or_else`, `or_else_err`, and `flat_map_emit`
  - `SimpleScheduler`, `YieldToken`, and `SchedulerHandle` for cooperative `UnitResult::Yield` suspension
  - Cross-paradigm bridges (`bridge` module): `BtReducer<N>` (`BtDrivePolicy::{Continuous, UntilTerminal}`), `BtReactive<N, F>`, `Filter::into_condition` / `Condition::into_filter`, and `UnitStep` lifting `UnitResult` closures into `Transducer`, `Node`, and `ReactiveStep`
- **Behavior Trees (Sync & Async):**
  - `Node<Stimulus>`, `DynNode<Stimulus, S>`, `Outcome<S>` (`Running`/`Success`/`Failure`/`Interrupted`), and `ParallelPolicy` (`RequireAll`/`RequireOne`/`RequireN`)
  - State-polymorphic leaf primitives: `Condition`, `Action`, `AlwaysSucceed`, `AlwaysFail`, `Wait` (plus `condition()` / `action()` helpers)
  - Sync composites: `Sequence`, `ReactiveSequence`, `Selector`, `ReactiveSelector`, `Parallel`, and `BTreeMap`-backed `Switch`
  - Sync decorators: `Inverter`, `ForceSuccess`, `ForceFailure`, `Repeat` (`times`/`forever`), `Retry` (`times`/`until_success`), `RepeatWhile`, `RepeatUntil`, `IfThenElse`, `Guard`, `NodeMapState`, and injectable-clock `Cooldown<N, C>` (`Clock` / `StdClock`)
  - Native RPITIT `AsyncNode` and object-safe `DynAsyncNode` (`async-nodes` feature, `#![no_std]` + `alloc` compatible)
  - Async composites & decorators: `AsyncSequence`, `AsyncSelector`, `AsyncParallel`, `ConcurrentAsyncParallel`, `ConcurrentAsyncRace`, `SyncToAsync`, `AsyncInverter`, `AsyncForceSuccess`, `AsyncForceFailure`, `AsyncRepeat`, `AsyncRetry`, `AsyncNodeMapState`, `AsyncIfThenElse`, and `AsyncTimeout` (`async-nodes` + `async`)
- **Reactive & Drivers:**
  - `reactive` module: `Reaction<S, E>`, `ReactiveStep<A, E>`, `reactive_transduce`, `async_reactive_transduce` (`async`), `TransducerReactive` (`DefaultErrorHandler`, `OnError`), and pure logical-time `TimedInput<A>` with `Debounce` and `Throttle`
  - `driver` module: `Driver`, `DriverExt`, `IterDriver`, `BatchDriver`, `MulticastDriver` with `MulticastPolicy::{All, FirstDone}`, hierarchical `CancellationToken::child()` (with zero-polling `tokio::sync::Notify` `cancelled().await` under `async`), `ChannelDriver`/`BoundedChannelDriver` (`channel`), `TokioChannelDriver`/`BoundedTokioChannelDriver` (`run_batched` via `recv_many`, `run_cancellable`), and stack-pinned `StreamDriver` (`async`)
- **Introspection, Observability & Ergonomics:**
  - Unified `Describe`, `Descriptor`, `NodeKind`, `Named<T>` (`.named("...")`), `Descriptor::to_tree_string()`, and `Descriptor::to_mermaid()` (`describe` feature)
  - Optional `serde` serialization, `schemars` JSON Schema generation (`schema` feature), and `#[derive(Describe)]` workspace proc-macro crate `xform-derive` (`derive` feature)
  - Optional `tracing` instrumentation (`tracing` feature): `Traced<N>`, `AsyncTraced<N>`, and `TracedReducer<R>`
  - `prelude` module and ergonomic composite macros (`sequence!`, `reactive_sequence!`, `selector!`, `reactive_selector!`, `parallel!`)
  - Runnable examples `01_transducers` through `08_reactive_bt_agent`, full `#![deny(missing_docs)]` rustdoc coverage, and design documentation (`docs/{transducer,monadic-structure,behavior-tree,observable,introspection}.md`)

### Changed

- Migrated `AsyncNode` from `#[async_trait]` to native RPITIT (`-> impl Future<Output = ...> + Send`), confining dynamic boxing to `DynAsyncNode`
- Generalized `UnitResult<S, O>` to `UnitResult<S, O, E = UnitError>` with backward-compatible default error type
- Relaxed transducer closure bounds from `Fn` to `FnMut` across `Map`, `Filter`, `Scan`, `TakeWhile`, and `FlatMap`

### Fixed

- Fixed `CancelReducer::step` calling `inner.complete()` twice on mid-stream cancellation and upgraded `CancellationToken` atomic ordering to `Acquire`/`Release`
- Fixed `ParallelPolicy::RequireN(k)` underflow when `k > n`, asserted `states.len() == children.len()` in parallel composites, and unified `Outcome::Interrupted` reset/propagation semantics across sync and async composites
- Eliminated per-item dummy `init()` allocations in `MulticastDriver::run_all`

[Unreleased]: https://github.com/geronimo-iia/xform/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/geronimo-iia/xform/releases/tag/v0.1.0
