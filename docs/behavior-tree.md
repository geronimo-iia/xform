# Transducer × Behavior Tree Unification

Behavior tree tick protocol as a Mealy-style owned-state step function. Composite nodes as meta-transducers. `Filter` ≡ `Condition` with zero-cost conversion. Full async parity via native RPITIT `AsyncNode`.

## Premise & Positioning

Behavior trees and transducers share the same underlying state-transition shape: `(State, Input) -> (NextState, ControlSignal)`. Extending `Step<S>` (`Continue` / `Done`) with `Failure` and `Interrupted` yields the full BT tick protocol:

```rust
pub enum Outcome<S> {
    Running(S),     // ≡ Step::Continue — still executing
    Success(S),     // ≡ Step::Done — completed successfully
    Failure(S),     // failed; enables Selector / Retry recovery
    Interrupted(S), // preempted by higher-priority signal; composites reset & propagate
}

pub trait Node<Stimulus> {
    type State;
    fn init(&self) -> Self::State;
    fn step(&mut self, state: Self::State, input: Stimulus) -> Outcome<Self::State>;
    fn reset(&mut self) {}
    fn interrupt(&mut self) {}
    #[cfg(feature = "describe")]
    fn describe_node(&self) -> Descriptor { /* ... */ }
}
```

Every node receives owned `State` and returns owned `State` — no global blackboard, no `HashMap<String, Any>`, no ECS coupling.

**When to choose `xform` vs dynamic-blackboard BT engines:** `xform` excels at **10–30 node deterministic control loops, embedded robotics, and async AI agent behaviors** where compile-time state safety, fused stream conditioning, and checkpointable owned state matter. For **100+ node designer-edited game AI trees** with live XML/RON visual editors, dynamic-blackboard engines (`BehaviorTree.CPP`, `bonsai-bt`) are more ergonomic than threading a single typed `State` struct through deep heterogeneous subtrees.

## State-Polymorphic Leaf Primitives

All built-in leaves are generic over `S = ()` via `PhantomData<fn() -> S>` so they drop directly into any `Sequence<Stim, MyState>` without `NodeMapState`:

| Primitive | Constructor | Behavior |
|-----------|-------------|----------|
| `Condition<F, S>` | `condition(pred)` / `Condition::new(pred)` | `Success(s)` if `pred(&input)`, else `Failure(s)` |
| `Action<F, S>` | `action(f)` / `Action::new(f)` | Invokes `f(state, input) -> Outcome<S>` |
| `AlwaysSucceed<S>` | `AlwaysSucceed::new()` | Always `Success(s)` |
| `AlwaysFail<S>` | `AlwaysFail::new()` | Always `Failure(s)` |
| `Wait<S>` | `Wait::new(ticks)` | `Running(s)` for `ticks` calls, then `Success(s)` (resets automatically) |

### `Filter` ↔ `Condition` Duality

A `Filter` transducer and a BT `Condition` wrap the exact same predicate `FnMut(&Stim) -> bool` and convert zero-cost in both directions:

```rust
use xform::prelude::*;

let above_limit = Filter(|x: &i32| *x > 100);
let guard: Condition<_, Vec<String>> = above_limit.into_condition();
let back_to_filter = guard.into_filter();
```

## Composites & Ergonomic Macros

Composites use `DynNode<Stimulus, S>` (blanket-implemented for all `N: Node<Stimulus>`) so heterogeneous child types live in one `Vec<Box<dyn DynNode<Stim, S>>>`. Macros hide the boxing boilerplate:

| Composite | Macro | Semantics |
|-----------|-------|-----------|
| `Sequence<Stim, S>` | `sequence![a, b, ...]` | Memory-based AND: resumes at `current` while `Running`; aborts on `Failure` |
| `ReactiveSequence<Stim, S>` | `reactive_sequence![a, b, ...]` | Re-evaluates from child `0` every tick; if an earlier guard fails or starts `Running`, calls `interrupt()` + `reset()` on the previously running later child |
| `Selector<Stim, S>` | `selector![a, b, ...]` | Memory-based OR: tries children left-to-right until `Success` |
| `ReactiveSelector<Stim, S>` | `reactive_selector![a, b, ...]` | Re-evaluates higher-priority branches every tick; preempts a lower-priority `Running` child |
| `Parallel<Stim, S>` | `parallel![policy; a, b, ...]` | Ticks all children (`State = Vec<S>`); merges via `ParallelPolicy::{RequireAll, RequireOne, RequireN(k)}`; `Parallel::try_new` validates `k <= n` |
| `Switch<K, F, Stim, S>` | `Switch::new(select).case(k, n).with_default(d)` | `BTreeMap`-backed (`#![no_std]` + `alloc`) multi-way branch; interrupts + resets the active branch when `select(&state, &input)` switches keys |

All sync and async composites handle `Outcome::Interrupted` uniformly: reset all children and internal cursor state, then propagate `Outcome::Interrupted` upward.

## Decorators & Branching

| Decorator | Behavior |
|-----------|----------|
| `Inverter<N>` | Flips `Success` ↔ `Failure`; preserves `Running` and `Interrupted` |
| `ForceSuccess<N>` | Maps `Failure` → `Success`; preserves `Running` and `Interrupted` |
| `ForceFailure<N>` | Maps `Success` → `Failure`; preserves `Running` and `Interrupted` |
| `Repeat<N>` | `Repeat::times(n, k)` / `Repeat::forever(n)` — repeats on `Success` |
| `Retry<N>` | `Retry::times(n, k)` / `Retry::until_success(n)` — resets and returns `Running` between failed attempts |
| `RepeatWhile<C, N>` | Runs `N` while condition node `C` succeeds (tick-per-iteration) |
| `RepeatUntil<C, N>` | Runs `N` until condition node `C` succeeds (tick-per-iteration) |
| `IfThenElse<C, T, E>` | Stateful 3-way branch; distinguishes `C` failing from `T` failing and resumes active `Running` branch |
| `Guard<C, T>` | Reactive guard: re-checks `C` every tick and interrupts+resets `T` if `C` flips to `Failure` |
| `NodeMapState<N, S, To, From>` | Lenses outer state `S` into inner node's `N::State` |
| `Cooldown<N, C = StdClock>` | Enforces minimum elapsed time between successful executions; injectable `Clock` trait enables deterministic mock-clock tests (implements both `Node` and `AsyncNode`) |

## Cross-Paradigm Unification: `BtReducer` & `BtReactive`

`BtReducer<N>` adapts any `Node<A>` into a `Reducer<A>`, fusing transducer conditioning directly into a behavior tree in a single monomorphized loop:

```rust
use xform::prelude::*;

let tree: Sequence<i32, i32> = sequence![
    condition(|x: &i32| *x > 0),
    action(|acc: i32, x: i32| Outcome::Success(acc + x)),
];

let total = transduce(
    Map(|x: i32| x * 2).apply(BtReducer::continuous(tree)),
    [-1, 2, 3],
);
assert_eq!(total, 10);
```

- `BtDrivePolicy::Continuous`: resets the tree on `Success` / `Failure` / `Interrupted` and keeps processing the stream.
- `BtDrivePolicy::UntilTerminal`: returns `Step::Done(state)` on the first terminal outcome.
- `BtReactive<N, F>`: adapts `Node<A>` into `ReactiveStep<A, E>`, optionally mapping `Outcome::Failure` to `Reaction::Error(s, e)`.

Because `BtReducer<N>` implements `Reducer<A>`, every driver (`IterDriver`, `ChannelDriver`, `BoundedTokioChannelDriver`, `StreamDriver`, `BatchDriver`, `MulticastDriver`, `CancellationToken`) drives behavior trees automatically.

## Async Behavior Trees (feature `async-nodes`)

`AsyncNode<Stimulus>` uses **native RPITIT** (`-> impl Future<Output = ...> + Send`) — user implementations require no `#[async_trait]` macro and incur zero heap boxing on static composition. Dynamic boxing is confined strictly to `DynAsyncNode<Stimulus, S>` inside composites.

```rust
use xform::prelude::*;

struct RemoteCheck;

impl AsyncNode<u32> for RemoteCheck {
    type State = u32;

    async fn init(&self) -> u32 { 0 }

    async fn step(&mut self, state: u32, input: u32) -> Outcome<u32> {
        Outcome::Success(state + input)
    }
}
```

### Async Composites & Decorators

| Type | Feature | Description |
|------|---------|-------------|
| `AsyncSequence`, `AsyncSelector` | `async-nodes` | Sequential async composites (nestable; `#![no_std]` + `alloc`) |
| `AsyncParallel` | `async-nodes` | Awaits children sequentially within each tick |
| `ConcurrentAsyncParallel` | `async-nodes` | Polls all children concurrently via `futures_util::future::join_all` |
| `ConcurrentAsyncRace` | `async-nodes` | Races all children via `select_all`; snapshots `S: Clone`, interrupts & resets losing siblings on terminal outcome |
| `SyncToAsync<N>` | `async-nodes` | Lifts any sync `Node` (`Send`) into `AsyncNode` |
| `AsyncInverter`, `AsyncForceSuccess`, `AsyncForceFailure` | `async-nodes` | Outcome-transforming async decorators |
| `AsyncRepeat`, `AsyncRetry`, `AsyncIfThenElse`, `AsyncNodeMapState` | `async-nodes` | Loop, retry, branching, and state-lens async decorators |
| `AsyncTimeout<N>` | `async-nodes` + `async` | Bounds each `step` with `tokio::time::timeout`; snapshots `N::State: Clone` so owned state is preserved if the timed-out future is dropped, then calls `interrupt().await` + `reset().await` and returns `Outcome::Failure(snapshot)` |
