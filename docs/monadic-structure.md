# Monadic Structure

`UnitResult<S, O, E = UnitError>` — a concrete monad-like step result for composing stateful transitions without higher-kinded types, plus `UnitStep` to bridge `UnitResult` closures directly into `Transducer`, `Node`, and `ReactiveStep`.

## Core Type

```rust
pub enum UnitResult<S, O, E = UnitError> {
    Emit(S, O),           // step produced one output; continue
    Silent(S),            // step consumed input without output; continue
    Done(S, Option<O>),   // step signals termination (optional final output)
    Fail(S, E),           // step failed with typed error E; recover via or_else / or_else_err
    Yield(S, YieldToken), // step suspends; SimpleScheduler resumes when signalled
    FlatEmit(S, Vec<O>),  // step produced multiple outputs; reduce via flat_map_emit
}
```

- `S` is the owned state threaded through every variant (Rust move semantics enforce a single writer).
- `O` is the output type, transformable across stages via `map` / `and_then`.
- `E` defaults to `UnitError` (a `#![no_std]`-compatible `core::error::Error` wrapping `String`), so existing `UnitResult<S, O>` call sites work unchanged while callers with typed domain errors can use `UnitResult<S, O, MyError>` directly.

## Combinators

```rust
impl<S, O, E> UnitResult<S, O, E> {
    // Functor — map takes FnMut to support FlatEmit's Vec<O>
    pub fn map<O2>(self, f: impl FnMut(O) -> O2) -> UnitResult<S, O2, E>;
    pub fn map_state<S2>(self, f: impl FnOnce(S) -> S2) -> UnitResult<S2, O, E>;
    pub fn map_err<E2>(self, f: impl FnOnce(E) -> E2) -> UnitResult<S, O, E2>;

    // Single-Emit bind
    pub fn and_then<O2>(self, f: impl FnOnce(S, O) -> UnitResult<S, O2, E>) -> UnitResult<S, O2, E>;

    // Error recovery (Selector semantics)
    pub fn or_else(self, f: impl FnOnce(S, E) -> UnitResult<S, O, E>) -> UnitResult<S, O, E>;
    pub fn or_else_err<E2>(self, f: impl FnOnce(S, E) -> UnitResult<S, O, E2>) -> UnitResult<S, O, E2>;

    // Multi-output bind (also accepts single Emit as vec![o])
    pub fn flat_map_emit<O2>(
        self,
        f: impl FnOnce(S, Vec<O>) -> UnitResult<S, O2, E>,
    ) -> UnitResult<S, O2, E>;

    // Utilities
    pub fn is_emit(&self) -> bool;
    pub fn is_flat_emit(&self) -> bool;
    pub fn is_terminal(&self) -> bool; // Done or Fail
    pub fn state(&self) -> &S;
    pub fn take_state(self) -> S;
}
```

### `or_else` vs `or_else_err`

- `or_else` preserves the error type `E`, so terminal recoveries like `.or_else(|s, _| UnitResult::Emit(s, default))` infer `E` without type annotations.
- `or_else_err` converts `E -> E2` when recovery changes or eliminates the error type (e.g., to `core::convert::Infallible`).

## Exact Monad-Law Scope

Because `UnitResult` carries six control-flow variants, it is important to state the monad laws accurately rather than overclaiming:

1. **Left identity:** `UnitResult::Emit(s, o).and_then(f) == f(s, o)` — holds unconditionally.
2. **Right identity:** `r.and_then(|s, o| UnitResult::Emit(s, o)) == r` — holds for `Emit`, `Silent`, `Fail`, `Yield`, and `Done(s, None)`.
3. **Associativity:** `r.and_then(f).and_then(g) == r.and_then(|s, o| f(s, o).and_then(g))` — holds for `Emit`, `Silent`, `Fail`, `Yield`, and `Done(s, None)`.

**Explicit boundary cases for `and_then`:**

- `Done(s, Some(o))` maps to `Done(s, None)` because `and_then` changes the output type `O -> O2` without invoking `f` on an already-terminated stream.
- `FlatEmit(s, items)` maps to `Silent(s)` because `and_then` is strictly a **single-`Emit` bind**. Use `flat_map_emit` when chaining over multi-output emissions.

## `UnitStep`: Cross-Paradigm Bridge

`UnitStep<S, F, Init>` lifts any closure `FnMut(S, I) -> UnitResult<S, O, E>` into all three `xform` execution protocols without wrapper boilerplate:

| Target Trait | `Emit(s, o)` | `FlatEmit(s, items)` | `Silent(s)` / `Yield(s, _)` | `Done(s, opt)` | `Fail(s, e)` |
|---|---|---|---|---|---|
| `Transducer<O, I>` | feeds 1 item downstream | feeds `items` in order (stops early on `Done`) | `Step::Continue(acc)` | optionally feeds `opt`, then `Step::Done` | `Step::Done(acc)` |
| `Node<I>` (`State = S`) | `Outcome::Success(s)` | `Outcome::Success(s)` | `Outcome::Running(s)` | `Outcome::Success(s)` | `Outcome::Failure(s)` |
| `ReactiveStep<I, E>` (`State = S`) | `Reaction::Continue(s)` | `Reaction::Continue(s)` | `Reaction::Continue(s)` | `Reaction::Done(s)` | `Reaction::Error(s, e)` |

### Example: Same `UnitStep` as a Transducer

```rust
use xform::prelude::*;

let dedupe_nonzero = UnitStep::with_default(|last: Option<i32>, x: i32| {
    if x == 0 {
        UnitResult::<_, _, UnitError>::Done(last, None)
    } else if last == Some(x) {
        UnitResult::Silent(last)
    } else {
        UnitResult::Emit(Some(x), x)
    }
});

let out = transduce(dedupe_nonzero.apply(Collect::new()), [1, 1, 2, 0, 3]);
assert_eq!(out, vec![1, 2]);
```

## Practical Patterns

### Sequential Chain (`Sequence` semantics)

```rust
let result = step_a(state, input)
    .and_then(|s, o| step_b(s, o))
    .and_then(|s, o| step_c(s, o));
```

### Error Fallback (`Selector` semantics)

```rust
let result = try_primary(state, input)
    .or_else(|s, _| try_fallback(s, input))
    .or_else(|s, _| UnitResult::Emit(s, default_output));
```

### State Transformation Across Stages

```rust
let result: UnitResult<StateB, Output> = step_a(state_a, input)
    .map_state(StateB::from)
    .and_then(|sb, o| step_b(sb, o));
```

## Cooperative Suspension: `YieldToken` & `SimpleScheduler`

`UnitResult::Yield(S, YieldToken)` suspends a step until an external event signals readiness:

- `let (token, handle) = YieldToken::new();` creates a linked pair backed by `Arc<AtomicBool>` (`Acquire`/`Release` ordering).
- `handle.resume()` marks all clones of `token` ready.
- `SimpleScheduler<S, O>` queues suspended `(state, token, resume_fn)` entries and advances all ready items on each `sched.tick()`, re-enqueueing any item that returns `Yield` again.

## Design Rationale

Why a concrete enum instead of a generic `Monad<M>` trait?

| Approach | Trade-off |
|----------|-----------|
| Generic `Monad<M>` trait | Requires HKT — not available in stable Rust |
| GAT-based trait | Poor type inference and ergonomic friction |
| Concrete `UnitResult<S, O, E>` + `UnitStep` | Zero indirection, clean type inference, full inlining, direct bridge to `Transducer`/`Node`/`ReactiveStep` |
