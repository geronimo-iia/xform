# Transducer × Observable (Reactive) Unification

Rx operators (map, filter, scan, debounce, switchMap) expressed as transducers. The driver abstraction separates push/pull/async scheduling from transformation logic.

## Premise

Reactive streams (Rx/RxJS) and transducers solve overlapping problems:

- Both compose transformations over sequences of values
- Both support stateless (map, filter) and stateful (scan, buffer) operations
- Both support early termination

The difference is architectural: Rx bakes push semantics into the operator API. Transducers keep the transformation pure and defer push vs pull to the driver.

Unification: express all Rx operators as transducers; replace the Rx subscription machinery with a driver abstraction.

## Side-by-Side Comparison

### Transducer Protocol

```rust
enum Step<R> { Continue(R), Done(R) }

trait Reducer<A> {
    type Result;
    fn init(&self) -> Self::Result;
    fn step(&mut self, acc: Self::Result, input: A) -> Step<Self::Result>;
    fn complete(&mut self, acc: Self::Result) -> Self::Result;
}
```

### Observable Protocol (Rx)

```
subscriber.on_next(value)     // deliver item
subscriber.on_error(err)      // terminal error
subscriber.on_complete()      // terminal success
```

### Unified Protocol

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

pub fn reactive_transduce<A, E, R: ReactiveStep<A, E>>(
    r: R,
    input: impl IntoIterator<Item = Result<A, E>>,
) -> R::State;
```

`Reaction` extends `Step` with an `Error` variant. `reactive_transduce` drives over `Result<A, E>` items: `Ok(a)` → `step`, `Err(e)` → `on_error` + stop.

## Concept Mapping

| Rx concept | Transducer equivalent |
|------------|----------------------|
| `Observable` | Input sequence (any driver) |
| `Observer` | `Reducer` / `ReactiveStep` |
| `Subscription` | Driver loop handle |
| `Operator` (map, filter) | `Transducer` |
| `Subject` | Multicast driver |
| `Scheduler` | Driver configuration |
| `on_next` | `ReactiveStep::step` → `Continue` |
| `on_error` | `ReactiveStep::on_error` |
| `on_complete` | `ReactiveStep::complete` |
| Backpressure | `Done` / bounded accumulator |

## Observable Operators as Transducers

### Stateless

```rust
// map: 1:1
fn step(&mut self, acc, input) -> Step<_> {
    self.inner.step(acc, (self.f)(input))
}

// filter: 1:0 or 1:1
fn step(&mut self, acc, input) -> Step<_> {
    if (self.pred)(&input) { self.inner.step(acc, input) }
    else { Step::Continue(acc) }
}
```

### Stateful

```rust
// scan: running aggregate
fn step(&mut self, acc, input) -> Step<_> {
    self.running = (self.f)(self.running.clone(), input);
    self.inner.step(acc, self.running.clone())
}

// buffer(n): emit chunk every N inputs
fn step(&mut self, acc, input) -> Step<_> {
    self.buf.push(input);
    if self.buf.len() == self.n {
        let chunk = mem::take(&mut self.buf);
        self.inner.step(acc, chunk)
    } else {
        Step::Continue(acc)
    }
}
// must flush in complete() if buf non-empty
```

### Time-Dependent

```rust
// Time is injected as a signal variant, not built into the transducer.
// Keeps the transducer pure; the driver injects tick events.
enum TimedInput<A> { Value(A), Tick }

fn step(&mut self, acc, input: TimedInput<A>) -> Step<_> {
    match input {
        TimedInput::Value(v) => { self.last = Some(v); self.ticks = 0; Step::Continue(acc) }
        TimedInput::Tick => {
            self.ticks += 1;
            if self.ticks >= self.threshold {
                if let Some(v) = self.last.take() {
                    return self.inner.step(acc, v);
                }
            }
            Step::Continue(acc)
        }
    }
}
```

Time as an input signal (not a built-in clock) keeps the transducer testable and runtime-agnostic.

## The Driver Abstraction

The driver owns the subscription machinery. The transducer does not know about it.

```rust
pub trait Driver<A> {
    fn run<R: Reducer<A>>(&self, reducer: R) -> R::Result;
}
```

### Implemented Drivers

| Driver | Feature | Description |
|--------|---------|-------------|
| `IterDriver<I>` | default | Pull driver over any `IntoIterator + Clone` |
| `ChannelDriver<A>` | `channel` | Blocking driver over `std::sync::mpsc::Receiver` |
| `TokioChannelDriver<A>` | `async` | Async driver over `tokio::sync::mpsc::UnboundedReceiver`; provides `async fn run` |

```rust
// Same transformation, three drivers:
let xform = Filter(is_even).apply(Map(double).apply(Collect::new()));

// Pull (iterator)
let result = IterDriver(vec![1, 2, 3, 4]).run(xform);

// Blocking channel
let result = ChannelDriver::new(rx).run(xform);

// Async channel
let result = TokioChannelDriver::new(rx).run(xform).await;
```

### Architecture: Layered Model

```
┌─────────────────────────────────────────────┐
│              Application Logic               │
│   (compose transducers, define pipelines)    │
├─────────────────────────────────────────────┤
│           Transducer Composition             │
│   map → filter → scan → buffer → ...        │
├─────────────────────────────────────────────┤
│              Driver Layer                    │
│   pull | push | async | frame-tick | signal │
├─────────────────────────────────────────────┤
│            Source / Sink Layer               │
│   iter | channel | observable | ringbuf      │
└─────────────────────────────────────────────┘
```

## Backpressure

| Strategy | Rx | xform equivalent |
|----------|-----|-----------------|
| Drop | `onBackpressureDrop` | `filter` checking capacity |
| Buffer | `onBackpressureBuffer` | `chunk` / `buffer` transducer |
| Latest | `onBackpressureLatest` | stateful: keep last, emit on pull |
| Error | MissingBackpressure | `Reaction::Error` |
| Slow producer | (not in Rx) | `Step::Continue` with bounded accumulator |

Backpressure in the unified model: `Reaction::Done` (consumer saturated) or a bounded accumulator that signals back through the driver.

## Multicasting and Hot Observables

A `Subject` in Rx is a push source with multiple subscribers. In the unified model:

- **Cold (pull) driver**: creates a fresh reducer chain per subscriber
- **Hot (push) driver / Subject**: fans out to a list of reducer chains

The transducer is the same in both cases; multicasting is a property of the driver, not the transformation.

## Schedulers as Driver Configuration

Rx schedulers control *where* and *when* operators execute:

| Rx Scheduler | Driver equivalent |
|---|---|
| immediate | Inline step call |
| currentThread | Single-threaded driver loop |
| newThread | Spawn thread per subscription |
| computation | Thread pool (Rayon) |
| io | Async runtime (Tokio) |
| trampoline | Queue-based recursive-safe driver |

The transducer is unaffected. Only the driver loop changes.

## Design Tensions

| Tension | Notes |
|---------|-------|
| Operator fusion | Compose at build time (transducer nesting) vs fuse at runtime — transducer approach is static fusion |
| Cancellation | Token propagation through the chain vs cooperative `Done` from inner reducer |
| Glitch freedom | Driver must sort subscribers topologically; transducer itself is unaware |

## Open Questions

1. ~~Backpressure signaling through composed chains~~ — **Resolved (v0.2).**
   `Step::Done` is the in-band signal; transducer logic is unchanged.
   `BoundedChannelDriver` (feature `channel`) blocks the sender when the channel is full,
   applying driver-level backpressure without touching the transducer or accumulator.

2. ~~Glitch-free propagation~~ — **Resolved (v0.2).**
   Step-by-step semantics alone are not sufficient when derived values must be consistent.
   `BatchDriver` is the driver-level answer: it calls `complete`+`init` between batches,
   ensuring each batch is a coherent epoch before the next begins.

3. ~~Cancellation token~~ — **Resolved (v0.2).**
   Side-channel chosen: `CancellationToken` wraps `Arc<AtomicBool>`; `CancellationHandle`
   is the write end. `DriverExt::run_cancellable` wraps any reducer in `CancelReducer`,
   which checks the flag on each `step`. The accumulator type is unchanged.

4. ~~Multicast driver~~ — **Resolved (v0.2).**
   `MulticastDriver<A: Clone>` drives N independent reducer chains.
   Items are cloned once per reducer. For non-`Clone` types, use `A = Arc<T>`
   (cheap pointer clone, shared ownership).
