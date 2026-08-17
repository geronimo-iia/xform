# xform — Execution Roadmap

Work through these tasks in order. Each plan is self-contained and produces a green `cargo test` before the next begins.

## Status key

- [x] Done
- [ ] Pending

## Tasks

### [x] 0 — Core library

Reducer, Transducer (Map/Filter/Scan/Take/TakeWhile/FlatMap), UnitResult, Node, Sequence, Selector.
No plan file — implementation complete. All 17 tests green.

### [x] 1 — Parallel composite node

Plan: `plans/2026-08-17-parallel-reactive-drivers.md` → **Task 1**

`Parallel<Stim, S>` with `State = Vec<S>`, `ParallelPolicy` (RequireAll/RequireOne/RequireN).
Modifies `src/composite.rs` and `src/lib.rs`.

```bash
cargo test parallel
```

Commit: `feat(composite): add Parallel node with RequireAll/One/N policy`

### [x] 2 — Reactive step layer

Plan: `plans/2026-08-17-parallel-reactive-drivers.md` → **Task 2**

`Reaction<S, E>` enum + `ReactiveStep<A, E>` trait + `reactive_transduce`.
Creates `src/reactive.rs`.

```bash
cargo test reactive
```

Commit: `feat(reactive): add Reaction enum and ReactiveStep trait`

### [x] 3 — Driver abstraction

Plan: `plans/2026-08-17-parallel-reactive-drivers.md` → **Task 3**

`Driver<A>` trait, `IterDriver`, `ChannelDriver` (feature=channel), `TokioChannelDriver` (feature=async).
Creates `src/driver/` module. Adds features + tokio optional dep to `Cargo.toml`.

```bash
cargo test --all-features
```

Commit: `feat(driver): add Driver trait with iter, channel, and tokio async drivers`

### [x] 4 — Examples

Plan: `plans/2026-08-17-examples.md`

Five runnable examples covering each paradigm, then their unification.
Creates `examples/` folder.

```bash
cargo run --example unified --all-features
```

Commit: `docs(examples): add runnable examples for all paradigms`

### [ ] 5 — Changelog + publish prep

Update `[Unreleased]` with all additions from tasks 1–4.
Run `cargo semver-checks` (if prior published version exists), `cargo doc --no-deps`.
Tag `v0.1.0`.

```bash
cargo test --all-features
cargo doc --no-deps
cargo publish --dry-run
```

## Post-v0.1 — Open Questions Roadmap

Plans: `plans/2026-08-17-v0.2.md` (7 tasks) · `plans/2026-08-17-v0.3.md` (3 tasks) · `plans/2026-08-17-v0.4.md` (4 tasks)



All 9 remaining open questions are in scope for xform. None block v0.1.
`zip` is the only one that might reveal a model limitation rather than an implementation gap.

| Question | Target | Notes |
|----------|--------|-------|
| Backpressure signaling | v0.2 | `BoundedChannelDriver`; docs update |
| Multicast driver | v0.2 | `Arc<T>` removes Clone requirement; fan-out loop |
| Cancellation token | v0.2 | Side-channel on driver, not in accumulator |
| Glitch-free propagation | v0.2 | `BatchDriver` — driver-level concern |
| Priority interruption | v0.2 | `Outcome::Interrupted` variant — breaking API change |
| Async-native transducer + async nodes | v0.2 | Behind `async` feature; needs RPITIT or `async-trait` |
| `Yield` resume token | v0.3 | Scheduler design required first |
| Multi-output `Emit` | v0.3 | `FlatMap` covers most cases; `Emit(Vec<O>)` is optional sugar |
| `zip` combinator | v0.3 | Divergent state problem — may reveal model limitation |

Formal compose `compose(f, g)` is a stable Rust GAT/HRTB limitation; not a roadmap item — manual nesting is the permanent idiom until the language evolves.
