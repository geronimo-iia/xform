# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-08-17

### Added

- `Reducer` trait with three-phase protocol (`init` / `step` / `complete`) and `Step<R>` enum
- `transduce` driver: runs a reducer over any iterator
- `Transducer` trait with GAT `Reducer<R>` for zero-dispatch monomorphized composition
- Primitive transducers: `Map`, `Filter`, `Scan`, `Take`, `TakeWhile`, `FlatMap`, `ZipReducer`
- `UnitResult<S, O>` monad with `and_then` / `map` / `map_state` / `or_else` / `flat_map_emit` combinators
- `Node<Stimulus>` trait for behavior tree nodes with `Outcome<S>` (`Running`/`Success`/`Failure`/`Interrupted`)
- `DynNode<Stimulus, S>` object-safe companion trait for dynamic dispatch in composite nodes
- `ParallelPolicy` enum (`RequireAll` / `RequireOne` / `RequireN`)
- Composite nodes: `Sequence`, `Selector`, `Parallel` (sync); `AsyncSequence`, `AsyncSelector`, `AsyncParallel`, `ConcurrentAsyncParallel` (feature `async-nodes`)
- Decorator nodes: `Inverter`, `Repeat`, `NodeMapState`
- `SimpleScheduler` cooperative round-robin scheduler for `UnitResult::Yield` suspension; `YieldToken` / `SchedulerHandle` pair
- `reactive` module: `Reaction<S, E>` enum, `ReactiveStep<A, E>` trait, `reactive_transduce` driver
- `driver` module: `Driver<A>` / `DriverExt<A>` traits, `IterDriver<I>`, `BatchDriver<A>`, `MulticastDriver<A>`, `CancellationToken` / `CancellationHandle`
- `driver` module (feature `channel`): `ChannelDriver<A>` and `BoundedChannelDriver<A>` backed by `std::sync::mpsc`
- `driver` module (feature `async`): `TokioChannelDriver<A>` backed by `tokio::sync::mpsc`
- Cargo features: `channel`, `async`, `async-nodes`
- Runnable examples: `01_transducers`, `02_behavior_tree`, `03_reactive`, `04_drivers`, `05_unified`, `06_async_nodes`
- `#![deny(missing_docs)]` — full public API documented
- GitHub Actions CI: fmt, clippy, `--all-targets`, `--all-features`, cargo-deny
- Design documents: `docs/transducer.md`, `docs/monadic-structure.md`, `docs/observable.md`, `docs/behavior-tree.md`

[Unreleased]: https://github.com/geronimo-iia/xform/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/geronimo-iia/xform/releases/tag/v0.1.0
