# Monadic Structure

`UnitResult<S, O>` — a concrete monad for composing step-function outputs without generic monad traits or higher-kinded types.

## What a Monad Is (for our purposes)

A monad is a pattern for chaining computations where each step may change the control flow — emit output, stay silent, terminate, fail, or suspend. The `and_then` combinator threads the chain: if the current step produced output, pass state and output to the next step; otherwise propagate the control signal unchanged.

This is equivalent to Haskell's `>>=` (bind) but concrete: no HKT, no trait objects, no runtime indirection.

## UnitResult: The Core Type

```rust
enum UnitResult<S, O> {
    Emit(S, O),         // step produced output; continue
    Silent(S),          // step consumed input, no output; continue
    Done(S, Option<O>), // step signals termination
    Fail(S, UnitError), // step failed; recovery available via or_else
    Yield(S, YieldToken), // step suspends; scheduler resumes when token is signalled
    FlatEmit(S, Vec<O>),  // step produced multiple outputs; reduce via flat_map_emit
}
```

`S` is the carried state (owned, not borrowed — Rust move semantics enforce single writer). `O` is the output type. Both may differ across chain stages via `map` / `map_state`.

## Combinators

```rust
impl<S, O> UnitResult<S, O> {
    // Functor — map takes Fn (not FnOnce) to support FlatEmit's Vec<O>
    fn map<O2>(self, f: impl Fn(O) -> O2) -> UnitResult<S, O2>;
    fn map_state<S2>(self, f: impl FnOnce(S) -> S2) -> UnitResult<S2, O>;

    // Monad
    fn and_then<O2>(self, f: impl FnOnce(S, O) -> UnitResult<S, O2>) -> UnitResult<S, O2>;

    // MonadError
    fn or_else(self, f: impl FnOnce(S, UnitError) -> UnitResult<S, O>) -> UnitResult<S, O>;

    // FlatEmit — reduce multi-output variant; also accepts single Emit as [o]
    fn flat_map_emit<O2>(self, f: impl FnOnce(S, Vec<O>) -> UnitResult<S, O2>) -> UnitResult<S, O2>;

    // Utilities
    fn is_emit(&self) -> bool;
    fn is_flat_emit(&self) -> bool;
    fn is_terminal(&self) -> bool;  // Done or Fail
    fn state(&self) -> &S;
    fn take_state(self) -> S;
}
```

### `and_then` semantics

```
Emit(s, o)        → f(s, o)          // chain continues
Silent(s)         → Silent(s)         // no output to chain; propagate
Done(s, _)        → Done(s, None)     // already terminated; propagate
Fail(s, e)        → Fail(s, e)        // error; propagate unless or_else intercepts
Yield(s, t)       → Yield(s, t)       // suspended; propagate
FlatEmit(s, _)    → Silent(s)         // multi-output: not a single Emit; use flat_map_emit first
```

### `or_else` semantics (Selector / fallback)

```
Fail(s, e)  → f(s, e)   // failure: try recovery
other       → other      // success/silent/done: pass through
```

This maps directly to the behavior tree Selector node: try the first child; if it fails (`Fail`), try the next child (`or_else`).

## Monad Laws

1. **Left identity**: `UnitResult::Emit(s, o).and_then(f) == f(s, o)`
2. **Right identity**: `r.and_then(|s, o| UnitResult::Emit(s, o)) == r`
3. **Associativity**: `r.and_then(f).and_then(g) == r.and_then(|s, o| f(s, o).and_then(g))`

Laws hold for `Emit`; other variants short-circuit (propagate unchanged), preserving the monad contract.

## Relationship to Other Monads

| Standard monad | xform equivalent |
|----------------|-----------------|
| `Option<T>` | `Silent` (no output) vs `Emit` |
| `Result<T, E>` | `Emit` vs `Fail` |
| `State<S, T>` | `S` threaded through every variant |
| `Either<L, R>` | `Fail` (left) vs `Emit` (right) |
| `StateT<ExceptT<...>>` | full `UnitResult<S, O>` stack |

`UnitResult` is roughly `StateT<ExceptT<WriterT<Identity>>>` — but concrete, so the compiler inlines everything and inference works without gymnastics.

## Transducer Composition as Monad Composition

Each transducer `step` call returns `Step<R>` where `R` is the accumulator. When the accumulator is `UnitResult<S, O>`, transducer composition and monadic chain composition coincide: composing two transducers is composing two functions `S × I → UnitResult<S, O>`.

## Practical Examples

### Pipeline with early termination

```rust
let result = step_a(state, input)
    .and_then(|s, o| step_b(s, o))
    .and_then(|s, o| step_c(s, o));
// If step_a returns Silent, step_b and step_c are never called.
```

### Pipeline with fallback (BT Selector)

```rust
let result = try_primary(state, input)
    .or_else(|s, _| try_fallback(s, input))
    .or_else(|s, _| UnitResult::Emit(s, default_output));
```

### State transformation across stages

```rust
let result: UnitResult<StateB, Output> = step_a(state_a, input)
    .map_state(|sa| StateB::from(sa))
    .and_then(|sb, o| step_b(sb, o));
```

## Rust Implementation Notes

No generic `Monad<M>` trait is needed. Reasons:

| Approach | Trade-off |
|----------|-----------|
| Generic `Monad<M>` trait | Needs HKT — not in stable Rust |
| GAT-based trait | Possible; ergonomics poor, inference struggles |
| Concrete enum + combinators | Full monadic power, zero abstraction cost, great inference |

The concrete approach is the right choice for a library crate: consumers get excellent IDE support, the compiler inlines everything, and the API is self-documenting.

## Relationship to Reactive Layer

`UnitResult::Fail` and `Reaction::Error` (see [observable.md](observable.md)) solve the same problem — error-in-band — at different abstraction levels:

- `UnitResult` is for step-function pipelines where state and output type may change across stages (`and_then` chains)
- `Reaction<S, E>` is for stream-processing loops driven by `reactive_transduce` where the state type is fixed across all steps

Both coexist; use `UnitResult` when composing heterogeneous stages, `ReactiveStep`/`Reaction` when building a uniform stream processor.

## Design Decisions

| Question | Decision |
|----------|----------|
| `Yield` resume token | `Yield(S, YieldToken)` — `YieldToken` wraps `Arc<AtomicBool>`; `SchedulerHandle::resume()` signals it; `SimpleScheduler` drives the queue |
| Multi-output variant | `FlatEmit(S, Vec<O>)` — separate variant, not `Emit(S, Vec<O>)`; `and_then` treats it as `Silent` (caller must reduce via `flat_map_emit` first) |
| `zip` combinator | Not implementable on `UnitResult<S,O>` — both arms carry independent owned `S`, merging requires discarding one (monad law violation). Correct abstraction is `ZipReducer<R1,R2>` at the transducer layer: fans a single `A: Clone` input to two independent reducers, returns `(R1::Result, R2::Result)`. `S = ()` is the only case where a `UnitResult::zip` is sound. |

## Scheduler: Cooperative Suspension

`UnitResult::Yield(S, YieldToken)` suspends a step until an external event signals readiness.
`SimpleScheduler<S, O>` is a minimal round-robin scheduler for managing suspended steps.

### Types

```rust
// Create a linked (token, handle) pair
let (token, handle) = YieldToken::new();

// YieldToken: held by the step; checked by the scheduler each tick
token.is_ready() -> bool

// SchedulerHandle: held by the caller (timer, I/O, network)
handle.resume()   // signals the paired token as ready
```

Cloning a `YieldToken` shares the readiness flag — both clones become ready on a single `handle.resume()` call.

### SimpleScheduler

```rust
let mut sched: SimpleScheduler<MyState, MyOutput> = SimpleScheduler::new();

// Enqueue a suspended step
sched.enqueue(state, token, |s| -> UnitResult<MyState, MyOutput> { ... });

// Drive one round: resumes all items whose token is ready
let results: Vec<UnitResult<MyState, MyOutput>> = sched.tick();

// Items that return Yield again are re-enqueued automatically.
// Items that return anything else are removed and returned in `results`.
```

### Tick loop

```rust
while !sched.is_empty() {
    let results = sched.tick();
    for r in results {
        // handle completed steps
    }
    // wait for next external event to call handle.resume()
}
```

### Relationship to UnitResult monad

`Yield` extends the monad with cooperative concurrency. `and_then` on a `Yield` variant
propagates the suspension — the continuation is not called until `tick()` resumes it.
`SimpleScheduler` is the runtime that drives that resumption loop.
