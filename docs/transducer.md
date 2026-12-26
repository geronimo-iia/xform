# Transducer Design

Composable transformation primitives for Rust — independent of collection, push/pull model, or runtime.

Originated in Clojure (Rich Hickey, 2014). This design adapts the concept to Rust's move-semantic ownership model: GAT-based monomorphized composition, `#![no_std]` + `alloc` core support, and zero dynamic dispatch in transducer chains.

## Definition

A **transducer** is a function that transforms one reducing function into another. The transformation logic is defined once and applied to any driver (iterator, blocking channel, bounded async channel, `futures_core::Stream`, multicast fan-out, or reactive stream).

## Core Principles

### Separation of Concerns

- **Transducer** — describes *what* to do with each element
- **Driver** — describes *how* to iterate (pull, push, async, batched, multicast, cancellable)
- **Sink (`Reducer`)** — describes *where* to put results (or a behavior tree via `BtReducer`)

The same transducer works unchanged across all contexts.

### Three-Phase Protocol

Every reducer implements three phases:

| Phase | Purpose |
|-------|---------|
| `init` | Create the initial accumulator |
| `step` | Process one input; return `Step::Continue(acc)` or `Step::Done(acc)` |
| `complete` | Flush buffered state (e.g., `Chunk`, `Debounce`); finalize |

This handles stateless (`Map`, `Filter`, `FilterMap`, `Inspect`, `FlatMap`), stateful (`Scan`, `Chunk`, `Dedupe`, `Window`, `Skip`, `Enumerate`), and terminating (`Take`, `TakeWhile`) transducers uniformly.

## Rust Trait Design

```rust
pub enum Step<R> {
    Continue(R),
    Done(R),
}

pub trait Reducer<A> {
    type Result;
    fn init(&self) -> Self::Result;
    fn step(&mut self, acc: Self::Result, input: A) -> Step<Self::Result>;
    fn complete(&mut self, acc: Self::Result) -> Self::Result;
}

/// Parameter order: `Transducer<Out, In>` wraps a `Reducer<Out>` into a `Reducer<In>`
/// (data flows `In -> Out`).
pub trait Transducer<A, B> {
    type Reducer<R: Reducer<A>>: Reducer<B>;
    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R>;
}

pub fn transduce<A, R: Reducer<A>>(mut reducer: R, input: impl IntoIterator<Item = A>) -> R::Result;
```

`Transducer` uses a Generic Associated Type (GAT) so the constructed reducer type is known at compile time — no boxing, no dynamic dispatch. Closures use `FnMut` bounds (`Reducer::step` takes `&mut self`), allowing stateful closures without interior mutability.

## Composition: `Compose<F, G, M>` and `.then()`

Transducers compose in left-to-right data-flow order via `Compose<F, G, M>`, `compose(first, second)`, and `TransducerExt::then`:

```rust
pub struct Compose<F, G, M> {
    pub first: F,
    pub second: G,
    _mid: PhantomData<fn(M) -> M>,
}

impl<Out, Mid, In, F, G> Transducer<Out, In> for Compose<F, G, Mid>
where
    F: Transducer<Mid, In>,
    G: Transducer<Out, Mid>,
{
    type Reducer<R: Reducer<Out>> = F::Reducer<G::Reducer<R>>;

    fn apply<R: Reducer<Out>>(self, inner: R) -> Self::Reducer<R> {
        self.first.apply(self.second.apply(inner))
    }
}
```

Because `first` (`In -> Mid`) wraps `second` (`Mid -> Out`) which wraps `inner` (`Reducer<Out>`), data flows `In -> Mid -> Out -> inner` with zero dynamic dispatch and zero intermediate allocations:

```rust
use xform::prelude::*;

let pipeline = Filter(|x: &i32| x % 2 == 0)
    .then(Map(|x: i32| x * 10))
    .then(Take(3));

let out = transduce(pipeline.apply(Collect::new()), 1..=10);
assert_eq!(out, vec![20, 40, 60]);
```

Manual nesting (`f.apply(g.apply(sink))`) remains equivalent and equally zero-cost.

## Implemented Transducers

| Primitive | Category | Description |
|-----------|----------|-------------|
| `Map<F>` | stateless 1:1 | Transform each element (`FnMut(B) -> A`) |
| `Filter<F>` | stateless 1:0/1 | Pass elements matching `FnMut(&A) -> bool`; converts to BT `Condition` via `into_condition::<S>()` |
| `FilterMap<F>` | stateless 1:0/1 | Map and filter in one step (`FnMut(B) -> Option<A>`) |
| `Inspect<F>` | stateless 1:1 | Observe `&A` for side effects without altering the stream |
| `FlatMap<F>` | stateless 1:N | Expand each element into an `IntoIterator` |
| `Scan<S, F>` | stateful | Running aggregate emitting each intermediate state |
| `Chunk` | stateful N:1 | Buffer `n` elements into `Vec<A>`; flushes non-empty remainder in `complete()`; `Chunk::try_new` validates `n > 0` |
| `Window` | stateful | Sliding window of size `n` emitting `Vec<A>` (`A: Clone`); `Window::try_new` validates `n > 0` |
| `Dedupe` / `DedupeBy<F, K>` | stateful | Drop consecutive duplicate items (by `PartialEq` or extracted key `K`) |
| `Skip(n)` / `SkipWhile<F>` | stateful | Drop the first `n` items, or drop items while predicate holds |
| `Enumerate` | stateful | Attach 0-based `usize` index: emits `(usize, A)` |
| `Take(n)` | terminating | Forward at most `n` items, then emit `Step::Done` |
| `TakeWhile<F>` | terminating | Forward items while predicate holds, then emit `Step::Done` |
| `Compose<F, G, M>` | combinator | Static left-to-right fusion via `compose` / `.then()` |
| `Debounce` / `Throttle` | temporal | Pure logical-time operators over `TimedInput<A>` (see [observable.md](observable.md)) |
| `UnitStep` | bridge | Lifts `UnitResult<S, O, E>` closures into `Transducer` (see [monadic-structure.md](monadic-structure.md)) |

## Built-in Terminal Reducers (Sinks)

| Sink | `Result` | Description |
|------|----------|-------------|
| `Collect<T>` | `Vec<T>` | Collect all elements into a `Vec` |
| `Fold<S, F>` | `S` | Fold elements from initial `S: Clone` with `FnMut(S, A) -> S` |
| `Count` | `usize` | Count items passing through the pipeline |
| `First<T>` | `Option<T>` | Capture first item and terminate immediately (`Step::Done`) |
| `Last<T>` | `Option<T>` | Retain only the final item seen |
| `ForEach<F>` | `()` | Invoke `FnMut(A)` for each item |
| `BtReducer<N>` | `N::State` | Feed conditioned items directly into a behavior tree `Node<A>` |

## Fan-Out & Splitting: `ZipReducer` vs `PartitionReducer`

### `ZipReducer<R1, R2>`

Fans every input item (`A: Clone`) to both `r1` and `r2`, returning `(R1::Result, R2::Result)`:

```rust
use xform::prelude::*;

let (evens, odds) = transduce(
    ZipReducer {
        r1: Filter(|x: &i32| x % 2 == 0).apply(Collect::new()),
        r2: Filter(|x: &i32| x % 2 != 0).apply(Collect::new()),
    },
    1..=6,
);
assert_eq!(evens, vec![2, 4, 6]);
assert_eq!(odds, vec![1, 3, 5]);
```

### `PartitionReducer<P, R1, R2>`

Routes each input by value to `r1` when `pred(&item)` is `true` or `r2` when `false` — **no `A: Clone` bound required**. Stops only when both branches have returned `Step::Done`:

```rust
use xform::prelude::*;

let (high, low_sum) = transduce(
    PartitionReducer::new(
        |x: &i32| *x >= 50,
        Collect::new(),
        Fold::new(0, |acc, x| acc + x),
    ),
    [10, 60, 25, 80],
);
assert_eq!(high, vec![60, 80]);
assert_eq!(low_sum, 35);
```

## Relationship to Iterators

| Feature | Iterator | Transducer |
|---------|----------|------------|
| Composition | `iter.map(...).filter(...)` | `Filter(...).then(Map(...))` |
| Intermediate allocation | no (lazy chains) | no (monomorphized GAT) |
| Context | pull only | pull, blocking channel, bounded async channel, `Stream`, reactive, multicast |
| Stateful ops | yes | yes (with explicit `complete()` flush) |
| Early termination | yes (`take`) | yes (`Step::Done`) |
| Reusable across drivers | no | yes |

## Design Considerations

- **Fallible construction:** `Chunk::try_new`, `Window::try_new`, `BatchDriver::try_new`, and `Parallel::try_new` return `Result<_, XformError>` (`core::error::Error`, `#![no_std]`-compatible).
- **Error handling:** `TransducerReactive` adapts any `Reducer` into `ReactiveStep` for in-band error recovery (see [observable.md](observable.md)).
- **Async leaf nodes:** Transducers stay synchronous and pure. Async I/O leaf nodes implement native RPITIT `AsyncNode<Stimulus>` (feature `async-nodes`; see [behavior-tree.md](behavior-tree.md)).
- **Introspection:** Under `feature = "describe"`, every built-in transducer, sink, and `Compose` chain implements `Describe` (see [introspection.md](introspection.md)).
