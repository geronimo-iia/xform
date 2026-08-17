# Transducer × Behavior Tree Unification

BT tick protocol as transducer step. Composite nodes (Sequence, Selector, Parallel) as meta-transducers. Filter ≡ Condition node — same construct, same semantics.

## Premise

Behavior trees and transducers both describe how to process a stream of inputs and produce a result. The difference:

- Transducer: `Step::Continue` / `Step::Done` — two outcomes
- Behavior tree: `Running` / `Success` / `Failure` — three outcomes

The extension is minimal: add `Failure` to the step result. Everything else follows.

## Side-by-Side Comparison

### Transducer Step

```rust
enum Step<R> {
    Continue(R),
    Done(R),
}
```

### Behavior Tree Tick

```
Running   → still processing this subtree
Success   → subtree completed successfully
Failure   → subtree failed; parent decides what to do
```

### Unified Model

```rust
pub enum Outcome<S> {
    Running(S),   // ≡ Step::Continue
    Success(S),   // ≡ Step::Done (completed)
    Failure(S),   // new: failure branch; enables Selector recovery
}

pub trait Node<Stimulus> {
    type State;
    fn init(&self) -> Self::State;
    fn step(&mut self, state: Self::State, input: Stimulus) -> Outcome<Self::State>;
    fn reset(&mut self);  // re-arm for next evaluation cycle
}
```

`Stimulus` replaces the BT "blackboard" read — inputs are explicit rather than global mutable state. `State` is owned (move semantics; no shared mutable blackboard).

## Dynamic Dispatch Companion

`DynNode<Stimulus, S>` is an object-safe companion trait for use in composite nodes (`Vec<Box<dyn DynNode<...>>>`). A blanket `impl` covers all `N: Node<Stimulus>` automatically — no manual wrapping needed.

```rust
pub trait DynNode<Stimulus, S> {
    fn dyn_init(&self) -> S;
    fn dyn_step(&mut self, state: S, input: Stimulus) -> Outcome<S>;
    fn dyn_reset(&mut self);
}
// impl<N: Node<Stimulus>> DynNode<Stimulus, N::State> for N { ... }
```

## Concept Mapping

| BT concept | Transducer equivalent |
|---|---|
| Tick | `step` call |
| Running | `Outcome::Running` ≡ `Step::Continue` |
| Success | `Outcome::Success` ≡ `Step::Done` |
| Failure | `Outcome::Failure` (no direct transducer equivalent) |
| Leaf node | Primitive transducer |
| Composite node | Meta-transducer (transforms inner nodes) |
| Condition node | `Filter` transducer |
| Action node | Stateful transducer with side effects |
| Blackboard | Owned `State` threaded through each step |
| Decorator | Higher-order transducer (wraps one node) |

## Key Insight: Filter ≡ Condition Node

A `Filter` transducer drops inputs that fail a predicate. A BT Condition node returns `Failure` when its predicate fails. Both express the same decision point:

```rust
// As transducer
fn step(&mut self, acc, input) -> Step<_> {
    if predicate(&input) { self.inner.step(acc, input) }
    else { Step::Continue(acc) }  // drop
}

// As BT condition
fn step(&mut self, state, input) -> Outcome<_> {
    if predicate(&input) { Outcome::Success(state) }
    else { Outcome::Failure(state) }
}
```

In a Sequence node, `Failure` from a Condition has the same effect as `Continue` (drop) from a Filter: the sequence aborts.

## Composite Nodes as Meta-Transducers

### Sequence (all children must succeed, left-to-right)

Analogous to `and_then` chain: each child runs only if the previous succeeded.

```rust
pub struct Sequence<Stim, S> {
    children: Vec<Box<dyn DynNode<Stim, S>>>,
    current: usize,
}

// step: run children left-to-right; abort on first Failure
fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
    let mut s = state;
    while self.current < self.children.len() {
        match self.children[self.current].dyn_step(s, input.clone()) {
            Outcome::Running(s2) => return Outcome::Running(s2),
            Outcome::Success(s2) => { s = s2; self.current += 1; }
            Outcome::Failure(s2) => { self.current = 0; return Outcome::Failure(s2); }
        }
    }
    self.current = 0;
    Outcome::Success(s)
}
```

### Selector (first child to succeed wins)

Analogous to `or_else` chain: each child is tried only if the previous failed.

```rust
pub struct Selector<Stim, S> {
    children: Vec<Box<dyn DynNode<Stim, S>>>,
    current: usize,
}

// step: run children left-to-right; stop on first Success
fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
    let mut s = state;
    while self.current < self.children.len() {
        match self.children[self.current].dyn_step(s, input.clone()) {
            Outcome::Running(s2) => return Outcome::Running(s2),
            Outcome::Success(s2) => { self.current = 0; return Outcome::Success(s2); }
            Outcome::Failure(s2) => { s = s2; self.current += 1; }
        }
    }
    self.current = 0;
    Outcome::Failure(s)
}
```

### Parallel (tick all children simultaneously)

Analogous to a fork transducer: fan input to N children, merge outcomes via policy.

Each child owns its own state slot: `Parallel::State = Vec<S>`. One entry per child, ordered by index.

```rust
pub enum ParallelPolicy {
    RequireAll,      // all must succeed
    RequireOne,      // first success wins
    RequireN(usize), // N must succeed
}

pub struct Parallel<Stim, S> {
    children: Vec<Box<dyn DynNode<Stim, S>>>,
    policy: ParallelPolicy,
}

// State = Vec<S>: one slot per child
impl<Stim: Clone, S> Node<Stim> for Parallel<Stim, S> {
    type State = Vec<S>;

    fn step(&mut self, states: Vec<S>, input: Stim) -> Outcome<Vec<S>> {
        let outcomes: Vec<Outcome<S>> = states.into_iter()
            .zip(self.children.iter_mut())
            .map(|(s, child)| child.dyn_step(s, input.clone()))
            .collect();

        let n = self.children.len();
        let successes = outcomes.iter().filter(|o| o.is_success()).count();
        let failures  = outcomes.iter().filter(|o| o.is_failure()).count();
        let new_states = outcomes.into_iter().map(|o| o.take_state()).collect();

        match self.policy {
            ParallelPolicy::RequireAll =>
                if failures > 0 { Outcome::Failure(new_states) }
                else if successes == n { Outcome::Success(new_states) }
                else { Outcome::Running(new_states) },
            ParallelPolicy::RequireOne =>
                if successes > 0 { Outcome::Success(new_states) }
                else if failures == n { Outcome::Failure(new_states) }
                else { Outcome::Running(new_states) },
            ParallelPolicy::RequireN(k) =>
                if successes >= k { Outcome::Success(new_states) }
                else if failures > n - k { Outcome::Failure(new_states) }
                else { Outcome::Running(new_states) },
        }
    }
}
```

**Note on nesting Parallel inside Sequence:** `Sequence<Stim, S>` requires `State = S`, but `Parallel::State = Vec<S>`. `NodeMapState<N, S, ToInner, FromInner>` handles the single-child adapter case; a full ergonomic solution for deep heterogeneous nesting is a v0.3 target.

## Leaf Node Primitives

| Primitive | Outcome |
|-----------|---------|
| `AlwaysSucceed` | `Success` |
| `AlwaysFail` | `Failure` |
| `Condition(pred)` | `Success` if pred, else `Failure` |
| `Action(f)` | calls `f(state, input)`; returns its outcome |
| `Wait(n)` | `Running` for n ticks, then `Success` |

## Execution Models

### Frame-Driven (classic BT)

```rust
loop {
    let input = world.read_state();
    state = match root.step(state, input) {
        Outcome::Running(s) => s,
        Outcome::Success(s) | Outcome::Failure(s) => { root.reset(); s }
    };
    frame_timer.wait_next();
}
```

### Event-Driven (transducer style)

```rust
while let Some(event) = events.next() {
    state = match root.step(state, event) {
        Outcome::Running(s) => s,
        Outcome::Success(s) | Outcome::Failure(s) => { root.reset(); s }
    };
}
```

### Reactive-Driven (via `ReactiveStep`)

```rust
// ReactiveStep wraps a Node; reactive_transduce drives it over Result<Stim, E>
// on_error triggers graceful recovery (see docs/observable.md)
```

### Async-Driven (via `AsyncNode`)

Leaf nodes that perform async I/O implement `AsyncNode<Stimulus>` (feature `async-nodes`):

```rust
#[async_trait::async_trait]
pub trait AsyncNode<Stimulus: Send>: Send {
    type State: Send;
    async fn init(&self) -> Self::State;
    async fn step(&mut self, state: Self::State, input: Stimulus) -> Outcome<Self::State>;
    async fn reset(&mut self) {}
    async fn interrupt(&mut self) {}
}
```

`AsyncSequence`, `AsyncSelector`, `AsyncParallel`, and `ConcurrentAsyncParallel` compose `AsyncNode` children.
Each composite implements `AsyncNode` itself — async trees are fully nestable.

`AsyncParallel` awaits children sequentially within each tick (one at a time).
`ConcurrentAsyncParallel` uses `join_all` — all children make progress simultaneously
within a single task (cooperative async concurrency, correct for IO-bound nodes).
True multi-threaded task spawning via `tokio::task::JoinSet` is deferred to v0.6.

`DynAsyncNode<Stimulus, S>` is the object-safe companion; the blanket impl covers all
`N: AsyncNode<Stimulus> + Sync` automatically — same pattern as `DynNode` for sync composites.
Requires `Sync` so that composites holding `&self` across await points remain `Send`.

## Composition Example

```rust
// Sensor pipeline: guard input → take action → log result
let pipeline: Sequence<Event, State> = Sequence::new(vec![
    Box::new(Condition::new(|e| e.is_valid())),       // condition ≡ filter
    Box::new(Selector::new(vec![                       // try each action
        Box::new(PrimaryAction::new()),
        Box::new(FallbackAction::new()),
    ])),
    Box::new(Logger::new()),
]);
```

## Design Tensions

| Tension | Notes |
|---------|-------|
| Shared blackboard vs owned state | Classic BT uses global blackboard; unified model threads owned state — more Rust-idiomatic, forces explicit data flow |
| Re-evaluation vs stateful Running | Some BT engines re-evaluate the whole tree each frame; stateful Running requires resuming the right child |
| Priority interruption | `Outcome::Interrupted(S)` variant + `Node::interrupt()` default method; driver calls `interrupt()` on root, then delivers the high-priority input; composites reset children and propagate upward |
| Decorator nodes | `Inverter<N>`, `Repeat<N>`, `NodeMapState<N,S,ToInner,FromInner>` in `src/decorator.rs`; each wraps a `Node<Stim>` and delegates `step`/`interrupt` |
| Async leaf nodes | `AsyncNode<Stimulus>` (feature `async-nodes`); `AsyncSequence`, `AsyncSelector`, `AsyncParallel` (sequential), `ConcurrentAsyncParallel` (`join_all`, IO-concurrent); multi-threaded task spawn deferred to v0.6 |
| Parallel state homogeneity | All children share the same `S` type; `NodeMapState` handles single-child adapters; deep heterogeneous nesting is a v0.3 target |
