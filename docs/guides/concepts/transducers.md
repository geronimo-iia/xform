# Transducers

A transducer separates what you do to each item from how items arrive and leave. It takes no input collection and allocates no output collection of its own.

## The transport problem

Standard Rust transformation traits couple logic to one delivery model:

- `Iterator` pulls items synchronously.
- `Stream` polls items asynchronously.
- Hand-rolled `tokio::sync::mpsc` loops bury domain logic inside `while let Some(msg) = rx.recv().await`.

When you write a pipeline against `Iterator` and later move it into an async actor, you have to rewrite the transformation logic.

## Decoupling logic from transport

A transducer describes how to transform one item at a time and forward outputs downstream:

```text
  Data Source                  Transducer                  Output Sink
┌─────────────┐       ┌──────────────────────────┐       ┌─────────────┐
│ Vec / Slice │       │                          │       │ Vec         │
│ Callback    │ ────► │  filter ─► map ─► chunk  │ ────► │ Channel     │
│ AsyncStream │       │  (pure transformation)   │       │ File / Sink │
│ mpsc Actor  │       │                          │       │             │
└─────────────┘       └──────────────────────────┘       └─────────────┘
```

In `xform`, one `xform!` definition compiles into a state machine that drives four execution models:

- Synchronous pull via `into_iter_sync`, `drive_sync`, or `collect_sync`.
- Synchronous push via `push_sync` and `flush_sync`.
- Asynchronous pull via `into_stream` (`futures_core::Stream`).
- Asynchronous push via `push_async`, `flush_async`, or `run_channel`.

Items pass through stages one by one without intermediate `Vec` allocations between `filter` and `map`. Stateful stages such as `chunk` and `reduce` drain remaining items on flush regardless of the driver.

## Example

```rust
use core::ops::ControlFlow;
use xform::{SyncTransducer, xform};

let pipeline = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
    map(|x| x * 10) =>
});

let pulled: Vec<u32> = pipeline.collect_sync([1, 2, 3, 4]).unwrap();
assert_eq!(pulled, vec![20, 40]);

let mut pipeline = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
    map(|x| x * 10) =>
});
let mut pushed = Vec::new();
pipeline
    .push_sync(2, |out| {
        pushed.push(out);
        Ok(ControlFlow::Continue(()))
    })
    .unwrap();
pipeline
    .push_sync(4, |out| {
        pushed.push(out);
        Ok(ControlFlow::Continue(()))
    })
    .unwrap();
assert_eq!(pushed, vec![20, 40]);
```

## Further reading

- [Transducers — Rich Hickey (Strange Loop 2014)](https://www.youtube.com/watch?v=6mTbuzafcII) — original talk introducing transducers.
- [Inside Transducers — Rich Hickey](https://www.youtube.com/watch?v=4KqUvG8HPYo) — step functions, state, and completion semantics.
- [Clojure Transducers Reference](https://clojure.org/reference/transducers) — canonical reference on composition, early termination, and stateful transducers.
- [What's a Transducer? (Raganwald)](https://raganwald.com/2017/04/30/transducers.html) — bottom-up walkthrough of composing reducing step functions.
