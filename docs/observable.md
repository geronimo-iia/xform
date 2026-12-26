# Transducer × Observable (Reactive) Unification

Rx operators expressed as pure transducers. `ReactiveStep` adds in-band error terminals. The `Driver` abstraction separates pull, blocking channel, bounded async channel, `Stream`, multicast, and cancellation mechanics from transformation logic.

## Premise

Reactive streams (Rx) and transducers compose transformations over sequences of values, including stateful operations and early termination. Rx bakes push scheduling into operators; `xform` keeps transformations pure and delegates scheduling, backpressure, and cancellation to drivers.

## Reactive Protocol

```rust
pub enum Reaction<S, E> {
    Continue(S),   // ≡ on_next; keep going
    Error(S, E),   // ≡ on_error; terminal, carries error value
    Done(S),       // ≡ on_complete; terminal, clean shutdown
}

pub trait ReactiveStep<A, E> {
    type State;
    fn init(&self) -> Self::State;
    fn step(&mut self, state: Self::State, input: A) -> Reaction<Self::State, E>;
    fn complete(&mut self, state: Self::State) -> Self::State;
    fn on_error(&mut self, state: Self::State, err: E) -> Self::State;
}
```

Two built-in drivers execute any `ReactiveStep<A, E>`:

- `reactive_transduce(r, iter)` — synchronous over `IntoIterator<Item = Result<A, E>>`.
- `async_reactive_transduce(r, stream)` *(feature `async`)* — asynchronous over `futures_core::Stream<Item = Result<A, E>>` using stack pinning (`core::pin::pin!`, zero heap allocation).

## Bridging Transducers into Reactive Streams: `TransducerReactive`

`TransducerReactive<R, E, F = DefaultErrorHandler>` adapts any `Reducer<A>` (including composed `.then()` transducer pipelines and `BtReducer<N>`) into `ReactiveStep<A, E>`:

- `TransducerReactive::new(reducer)` preserves accumulated state unchanged on `Err(e)` via `DefaultErrorHandler`.
- `TransducerReactive::with_on_error(reducer, |state, err| ...)` runs a custom `OnError<S, E>` handler on stream errors.

```rust
use xform::prelude::*;

let pipeline = Filter(|x: &i32| *x > 0).apply(Collect::new());
let out = reactive_transduce(
    TransducerReactive::new(pipeline),
    [Ok(1), Ok(-2), Ok(3), Err("fault"), Ok(4)],
);
assert_eq!(out, vec![1, 3]);
```

## Pure Temporal Operators: `TimedInput<A>`, `Debounce`, and `Throttle`

Time is injected as an explicit stream variant rather than hidden inside wall-clock timers, keeping temporal transducers pure, `#![no_std]`-compatible, and deterministically testable:

```rust
pub enum TimedInput<A> {
    Value(A), // data arrival
    Tick,     // one logical clock tick elapsed
}
```

- **`Debounce::new(ticks)`** — buffers the most recent `Value` and emits it once `ticks` consecutive `Tick`s arrive without a new value; flushes any remaining buffered value in `complete()`.
- **`Throttle::new(ticks)`** — emits the first `Value` immediately, then suppresses subsequent `Value`s until `ticks` `Tick`s have elapsed.

## Concept Mapping

| Rx concept | `xform` equivalent |
|------------|-------------------|
| `Observable` | Input source / `Driver` |
| `Observer` | `Reducer` / `ReactiveStep` |
| `Operator` | `Transducer` (`Compose` / `.then()`) |
| `Subject` | `MulticastDriver` |
| `on_next` / `on_error` / `on_complete` | `Reaction::Continue` / `Reaction::Error` / `Reaction::Done` |
| `Subscription::unsubscribe` | `CancellationToken` / `CancellationHandle` |
| Backpressure | `Step::Done` + bounded channels (`BoundedChannelDriver`, `BoundedTokioChannelDriver`) |

## Drivers

| Driver | Feature | Description |
|--------|---------|-------------|
| `IterDriver<I>` | default (`alloc`) | Pull driver over any `IntoIterator + Clone` |
| `BatchDriver<A>` | default (`alloc`) | Epoch-batched pull driver (`complete` + `init` per batch); `try_new` validates `batch_size > 0` |
| `MulticastDriver<A>` | default (`alloc`) | Fans `A: Clone` to N independent reducer clones with `MulticastPolicy::All` or `MulticastPolicy::FirstDone` |
| `ChannelDriver<A>` | `channel` | Blocking driver over `std::sync::mpsc::Receiver<A>` |
| `BoundedChannelDriver<A>` | `channel` | Blocking driver over `std::sync::mpsc::sync_channel` (sender blocks when full) |
| `TokioChannelDriver<A>` | `async` | Async driver over `tokio::sync::mpsc::UnboundedReceiver<A>` (`run`, `run_batched`, `run_cancellable`) |
| `BoundedTokioChannelDriver<A>` | `async` | Backpressure-aware async driver over bounded `tokio::sync::mpsc::Receiver<A>` (`run`, `run_batched`, `run_cancellable`) |
| `StreamDriver<S>` | `async` | Generic async driver over any `futures_core::Stream` with stack pinning (`run`, `run_cancellable`) |

### Transport Batching vs Epoch Batching

- **`BoundedTokioChannelDriver::run_batched` / `TokioChannelDriver::run_batched`** use `recv_many(&mut buf, batch_size)` to amortize async task wakeups while keeping a **single** `init` → `step*` → `complete` reduction pass.
- **`BatchDriver`** calls `complete` + `init` between every chunk, giving each batch an isolated epoch.

## Hierarchical Cancellation (`CancellationToken`)

`CancellationToken` / `CancellationHandle` support parent-child cancellation trees:

```rust
use xform::prelude::*;

let (root_token, root_handle) = CancellationToken::new();
let (child_token, _child_handle) = root_token.child();

root_handle.cancel();
assert!(child_token.is_cancelled());
```

- **Sync (`is_cancelled`)**: lock-free `Acquire`/`Release` walk up parent pointers; `CancelReducer` stops cleanly by returning `Step::Done(acc)` so `complete()` is invoked **exactly once**.
- **Async (`token.cancelled().await`, feature `async`)**: backed by `tokio::sync::Notify` with `Weak` child propagation so `tokio::select!` wakes immediately on direct or ancestor cancellation with **zero polling**.
