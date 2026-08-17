# Transducer Design

Composable transformation primitives for Rust — independent of collection, push/pull model, or runtime.

Originated in Clojure (Rich Hickey, 2014). This design lifts the concept to Rust's ownership model: monomorphized composition, move semantics, no trait objects.

## Definition

A **transducer** is a function that transforms one reducing function into another. The transformation logic is defined once and applied to any driver (iterator, ring buffer, channel, async stream).

## Core Principles

### Separation of Concerns

- **Transducer** — describes *what* to do with each element
- **Driver** — describes *how* to iterate (pull, push, async, ring buffer)
- **Accumulator** — describes *where* to put results

The same transducer works unchanged across all three contexts.

### Composition

Transducers compose left-to-right at the type level. No intermediate allocations. Each step calls the inner reducer directly.

The `apply` chain is inside-out: `f.apply(g.apply(sink))` means data flows through `f` first, then `g`, then `sink`.

```rust
// filter(even) → map(double): filter runs first in data flow
let reducer = Filter(is_even).apply(Map(double).apply(Collect::new()));
```

### Three-Phase Protocol

Every reducer implements three phases:

| Phase | Purpose |
|-------|---------|
| `init` | Create the initial accumulator |
| `step` | Process one input; signal continue or done |
| `complete` | Flush buffered state; finalize |

This handles stateless (map, filter), stateful (scan, chunk), and terminating (take) transducers uniformly.

## Taxonomy

### Stateless (1:1 or 1:0 mapping)

Each input produces exactly one output (map) or zero outputs (filter). No state between inputs.

```rust
// Map: every input transformed to output
fn step(&mut self, acc: R, input: A) -> Step<R> {
    self.inner.step(acc, (self.f)(input))
}

// Filter: pass through or drop
fn step(&mut self, acc: R, input: A) -> Step<R> {
    if (self.pred)(&input) { self.inner.step(acc, input) }
    else { Step::Continue(acc) }
}
```

### Stateless (1:N mapping)

Each input may produce multiple outputs (flatmap, expand). Inner reducer called N times per input.

### Stateful (N:1 or N:M mapping)

Accumulates across inputs before emitting: scan (running total), chunk (group N into 1), dedupe (suppress repeats).

```rust
// Scan: running total
fn step(&mut self, acc: R, input: i32) -> Step<R> {
    self.running += input;
    self.inner.step(acc, self.running)
}

// Chunk: buffer until N inputs received
fn step(&mut self, acc: R, input: A) -> Step<R> {
    self.buffer.push(input);
    if self.buffer.len() == self.n {
        let chunk = mem::take(&mut self.buffer);
        self.inner.step(acc, chunk)
    } else {
        Step::Continue(acc)
    }
}
```

Stateful transducers must flush in `complete` if the buffer is non-empty.

### Terminating

Emits `Step::Done` to stop the driver before input is exhausted: take (first N), take-while.

```rust
fn step(&mut self, acc: R, input: A) -> Step<R> {
    self.count += 1;
    let result = self.inner.step(acc, input);
    if self.count >= self.limit { Step::Done(result.into_inner()) }
    else { result }
}
```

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

pub trait Transducer<A, B> {
    type Reducer<R: Reducer<A>>: Reducer<B>;
    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R>;
}

pub fn transduce<A, R: Reducer<A>>(mut reducer: R, input: impl IntoIterator<Item = A>) -> R::Result;
```

`Transducer` uses a Generic Associated Type (GAT) so the constructed reducer type is known at compile time — no boxing, no dynamic dispatch.

## Composition Pattern

Composition is nesting: `f.apply(g.apply(inner))` applies `f` first (outer), then `g` (inner). This is right-to-left at the `apply` call site, left-to-right in data flow.

Formal generic composition (`compose(f, g): Transducer<A, B>`) requires expressing `G::Reducer<F::Reducer<R>>` in the GAT. Rust cannot infer this without an explicit where clause linking the associated types (HRTB `for<T: Reducer<A>>` not supported on stable). Manual nesting is the current idiom.

## Implemented Primitives

| Primitive | Category | Description |
|-----------|----------|-------------|
| `Map<F>` | stateless | 1:1 transform |
| `Filter<F>` | stateless | pass or drop |
| `Scan<S, F>` | stateful | running aggregate |
| `Take(n)` | terminating | first N elements |
| `TakeWhile<F>` | terminating | elements while predicate holds |
| `FlatMap<F>` | stateless 1:N | expand each element |
| `ZipReducer<R1, R2>` | fan-out | fan one input to two reducers; result is `(R1::Result, R2::Result)` |

## Relationship to Iterators

| Feature | Iterator | Transducer |
|---------|----------|------------|
| Composition | `iter.map(...).filter(...)` | nesting `apply` calls |
| Intermediate allocation | yes (lazy chains) | no |
| Context | pull only | pull, push, async, ring buffer |
| Stateful ops | yes | yes |
| Early termination | yes (take) | yes (`Step::Done`) |
| Reusable across drivers | no | yes |

## Performance Characteristics

- Zero dynamic dispatch — GAT is monomorphized
- No intermediate allocation — each `step` calls directly into the inner reducer
- Early termination propagates without exception: `Step::Done` bubbles through composed chain
- State owned by value (Rust move semantics; single writer enforced by `&mut self`)

## The Driver Abstraction

Drivers own the loop that feeds values into the reducer. The transducer is unaware of the driver.

```rust
pub trait Driver<A> {
    fn run<R: Reducer<A>>(&self, reducer: R) -> R::Result;
}

// Pull driver — wraps transduce()
pub struct IterDriver<I>(pub I);

// Blocking channel driver (feature = "channel")
pub struct ChannelDriver<A> { rx: std::sync::mpsc::Receiver<A> }

// Async channel driver (feature = "async")
pub struct TokioChannelDriver<A> { rx: tokio::sync::mpsc::UnboundedReceiver<A> }
// provides async fn run(...) — does not implement Driver (sync trait)
```

Same transformation, different drivers:

```rust
let xform = Filter(is_even).apply(Map(double).apply(Collect::new()));

// Pull
let result = IterDriver(vec![1, 2, 3, 4, 5]).run(xform);

// Blocking channel
let result = ChannelDriver::new(rx).run(xform);

// Async channel
let result = TokioChannelDriver::new(rx).run(xform).await;
```

## Design Considerations

- **Error handling**: `Reaction::Error` (see [observable.md](observable.md)) keeps error in-band without changing the driver interface.
- **Backpressure**: `Step::Done` is the in-band signal (consumer saturated). For push sources, `BoundedChannelDriver` (feature `channel`) blocks the sender when the channel is full — no changes to transducer logic needed.
- **No global state**: transducers are values; closures capture immutable context or owned state.
- **Async leaf nodes**: transducers remain synchronous. Leaf nodes with async internals implement `AsyncNode<Stimulus>` (feature `async-nodes`); uses `async-trait` until RPITIT stabilizes for trait methods.

## Fan-Out: ZipReducer

`ZipReducer<R1, R2>` fans a single input stream to two independent reducers simultaneously and returns both results as a tuple:

```rust
pub struct ZipReducer<R1, R2> { pub r1: R1, pub r2: R2 }

impl<A: Clone, R1: Reducer<A>, R2: Reducer<A>> Reducer<A> for ZipReducer<R1, R2> {
    type Result = (R1::Result, R2::Result);
    // each item cloned and fed to r1 and r2 independently
    // either Done terminates both
}
```

`A: Clone` is required — each item is fed to both reducers independently.

```rust
let (evens, odds): (Vec<i32>, Vec<i32>) = transduce(
    ZipReducer {
        r1: Filter(|x: &i32| x % 2 == 0).apply(Collect::new()),
        r2: Filter(|x: &i32| x % 2 != 0).apply(Collect::new()),
    },
    1..=6,
);
assert_eq!(evens, vec![2, 4, 6]);
assert_eq!(odds,  vec![1, 3, 5]);
```

**Why not `UnitResult::zip`?** A sync `Node` or `UnitResult` step holds owned state per arm. After divergent transforms both arms carry different state types — there is no shared `S` to zip at the `UnitResult` layer. `ZipReducer` is the correct solution: fan-out happens at the reducer layer before state diverges, so both sub-reducers manage their own state independently.

## Known Limitations

**Formal composition helper**: `compose(f, g)` cannot be expressed in stable Rust today.
Expressing `G::Reducer<F::Reducer<R>>` requires HRTB `for<T: Reducer<A>>` on the GAT,
which is not supported. Manual nesting (`f.apply(g.apply(sink))`) is the permanent idiom.
