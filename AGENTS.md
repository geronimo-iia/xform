# AGENTS.md — Working on xform

## Working Rules

- **Verify empirically:** Never assume library, macro, or runtime behavior — test with minimal code first or inspect the installed crate source before recommending or designing around it. Say *"I don't know, let me test"* instead of guessing.
- **Escalate blockers:** When hitting a test failure, design conflict, unexpected dependency, or architectural ambiguity, **stop and escalate** instead of silently picking a workaround or changing a public interface. Report:
  1. **Context** — what happened and what failed
  2. **Impact** — what this blocks and which components are affected
  3. **Alternatives** — 2–3 options with pros, cons, and risks
  4. **Recommendation** — suggested option, clearly marked as a suggestion

## Project & Architecture

xform is a composable transformation primitives library in pure Rust. Three paradigms unified under one protocol:

- **Transducer** — composable step functions independent of collection type or runtime (Rich Hickey, 2014, lifted to Rust ownership model)
- **Monadic composition** — `UnitResult<S, O>` with `and_then` / `map` / `or_else` — full monad stack without HKT
- **Observable unification** — Rx operators expressed as transducers; `Driver` abstraction separates push/pull/async from transformation logic
- **Behavior tree unification** — BT tick protocol as transducer step; Sequence/Selector/Parallel composite nodes as meta-transducers

### Design Principles

- **Protocol Unification:** `Outcome<S>` is `Step<S>` with one added variant (`Failure`). BT tick protocol = transducer step protocol + failure branch.
- **Owned State Threading:** Every node receives its state as an owned value and returns a new owned state. No blackboard, no `HashMap`, no string keys.
- **Zero-Cost Composition:** GAT-based typed composition with monomorphisation by default. Dynamic dispatch (`DynNode`, `DynAsyncNode`) is opt-in.
- **No Framework Coupling:** ECS-agnostic, runtime-agnostic. Users wire their own tick loop.

## Module Structure

| Module | Role |
|---|---|
| `reducer` | Core `Reducer` trait, `Step` enum, `transduce` function |
| `transducer` | `Transducer` trait + primitives: `Map`, `Filter`, `Scan`, `Take`, `TakeWhile`, `FlatMap` |
| `unit_result` | `UnitResult<S, O>` monad with `and_then`, `map`, `or_else` |
| `node` | `Node` trait, `Outcome` enum, `DynNode` |
| `composite` | `Sequence`, `Selector`, `Parallel`, `ParallelPolicy` |
| `decorator` | BT decorator nodes |
| `reactive` | `Reaction`, `ReactiveStep`, `reactive_transduce` |
| `driver` | `Driver` trait, `IterDriver`, `ChannelDriver`, `TokioChannelDriver` |
| `async_node` | `AsyncNode` trait |
| `async_composite` | `AsyncSequence`, `AsyncSelector`, `AsyncParallel`, `ConcurrentAsyncParallel` |
| `scheduler` | Tick scheduling utilities |

## Feature Flags

| Feature | Default | Description |
|---------|---------|-------------|
| `channel` | off | `ChannelDriver<A>` backed by `std::sync::mpsc` |
| `async` | off | `TokioChannelDriver<A>` backed by `tokio::sync::mpsc` |
| `async-nodes` | off | `AsyncNode` trait + async composites |

## Build, Test & Lint

```bash
cargo build
cargo build --all-features
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
cargo test
cargo test --all-features
cargo fmt --check
cargo audit
```

## Code Style & Commits

- **Rust:** 2024 edition, MSRV `1.100`.
- **Linting:** `clippy::pedantic` — resolve all warnings.
- **Errors:** `thiserror` for library error enums where needed.
- **Comments:** Keep comments minimal — explain *why*, not *what*.
- **Commits:** Conventional commits, single line, no body (`type(scope): short description`).

## Documentation

- **[docs/transducer.md](docs/transducer.md)** — Core primitive, taxonomy, Rust GAT trait design.
- **[docs/monadic-structure.md](docs/monadic-structure.md)** — `UnitResult<S, O>` monad, combinators, monad laws.
- **[docs/observable.md](docs/observable.md)** — Rx operator mapping, `ReactiveStep`, driver abstraction.
- **[docs/behavior-tree.md](docs/behavior-tree.md)** — BT tick protocol, composite meta-transducers.
- **[.claude/ROADMAP.md](.claude/ROADMAP.md)** — Version roadmap and planned features.
- **[.claude/sota-comparison.md](.claude/sota-comparison.md)** — SOTA comparison with existing crates.
