# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `Reducer` trait with three-phase protocol (`init` / `step` / `complete`) and `Step<R>` enum
- `transduce` driver: runs a reducer over any iterator
- `Transducer` trait with GAT `Reducer<R>` for zero-dispatch monomorphized composition
- Primitive transducers: `Map`, `Filter`, `Scan`, `Take`, `TakeWhile`, `FlatMap`
- `UnitResult<S, O>` monad with `and_then` / `map` / `map_state` / `or_else` combinators
- `Node<Stimulus>` trait for behavior tree nodes with `Outcome<S>` (`Running`/`Success`/`Failure`)
- `DynNode<Stimulus, S>` object-safe companion trait for dynamic dispatch in composite nodes
- `ParallelPolicy` enum (`RequireAll` / `RequireOne` / `RequireN`)
- Composite nodes: `Sequence` (AND — all children must succeed), `Selector` (OR — first success wins)
- `Parallel<Stim, S>` composite node with `State = Vec<S>` (one slot per child) and `ParallelPolicy` (RequireAll / RequireOne / RequireN)
- `reactive` module: `Reaction<S, E>` enum, `ReactiveStep<A, E>` trait, `reactive_transduce` driver
- `driver` module: `Driver<A>` trait, `IterDriver<I>`
- `driver` module (feature `channel`): `ChannelDriver<A>` backed by `std::sync::mpsc`
- `driver` module (feature `async`): `TokioChannelDriver<A>` backed by `tokio::sync::mpsc`
- Cargo features: `channel` (no extra deps), `async` (tokio 1.x optional)
- Runnable examples: `01_transducers`, `02_behavior_tree`, `03_reactive`, `04_drivers`, `05_unified`
- GitHub Actions CI: fmt, clippy, test, cargo-deny
- GitHub Actions release: tag-triggered publish to crates.io
- Dependabot for Cargo and GitHub Actions dependencies
- Design documents: `docs/transducer.md`, `docs/monadic-structure.md`, `docs/observable.md`, `docs/behavior-tree.md`

[Unreleased]: https://github.com/geronimo-iia/xform/compare/HEAD...HEAD
