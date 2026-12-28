# Async Pipelines

`xform` supports async execution with Tokio integration.

## Feature Flags

```toml
[dependencies]
xform = { version = "0.2", features = ["tokio"] }
# Or for Stream support without full Tokio:
xform = { version = "0.2", features = ["futures"] }
```

## Async Operators

Adding any `*_async` operator makes the pipeline async-only:

```rust
use xform::{AsyncTransducer, xform};

let pipe = xform!(u32, &'static str {
    map(|x| x * 2) =>                    // Sync stage
    and_then_async(|x| async move {      // Async stage
        if x > 100 { Err("too big") } else { Ok(x) }
    }) =>
    chunk(2) =>
});

// Must use async methods
let result = pipe.collect_async([1, 2, 3]).await;
```

## Time-Windowed Batching

`chunk_timeout` flushes on count OR time:

```rust
use std::time::Duration;
use xform::{AsyncTransducer, xform};

let pipe = xform!(u32 {
    chunk_timeout(100, Duration::from_millis(50)) =>
});
```

Flushes when:
- 100 items accumulated
- 50ms elapsed since first buffered item
- Pipeline ends

## Tokio Channel Actor

`run_channel` drives a pipeline between bounded `mpsc` channels:

```rust
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use xform::{AsyncTransducer, StopReason, xform};

#[tokio::main]
async fn main() {
    let pipe = xform!(u32, &'static str {
        chunk_timeout(32, Duration::from_millis(50)) =>
        and_then_async(|batch| async move {
            // Persist batch to database
            Ok(batch.into_iter().sum::<u32>())
        }) =>
    });

    let (in_tx, in_rx) = mpsc::channel(256);
    let (out_tx, mut out_rx) = mpsc::channel(256);
    let cancel = CancellationToken::new();

    // Spawn the actor
    let handle = tokio::spawn(pipe.run_channel(in_rx, out_tx, cancel.clone()));

    // Send items
    for i in 0..100 {
        in_tx.send(i).await.unwrap();
    }
    drop(in_tx); // Close upstream

    // Collect results
    while let Some(result) = out_rx.recv().await {
        println!("batch sum: {:?}", result);
    }

    let reason = handle.await.unwrap();
    assert_eq!(reason, StopReason::UpstreamClosed);
}
```

## StopReason

`run_channel` returns why the actor stopped:

| Reason | Meaning |
|--------|---------|
| `UpstreamClosed` | Input channel closed, flushed cleanly |
| `ShortCircuited` | Internal stage (e.g., `take`) completed early |
| `Failed` | Error occurred, forwarded to output |
| `DownstreamClosed` | Output receiver dropped |
| `Cancelled` | `CancellationToken` fired |

## Graceful vs Preemptive Cancellation

```rust
// Graceful: close input, let pipeline flush
drop(in_tx);

// Preemptive: cancel immediately
cancel.cancel();
```

Cancellation is prioritized via `biased; tokio::select!`, ensuring immediate abort even under backpressure.

## Stream Adapter

Convert to `futures_core::Stream`:

```rust
use futures_util::StreamExt;
use xform::{AsyncTransducer, xform};

let pipe = xform!(u32 {
    map_async(|x| async move { x * 2 }) =>
    chunk(2) =>
});

let upstream = futures_util::stream::iter([1, 2, 3]);
let mut stream = pipe.into_stream(upstream);

while let Some(result) = stream.next().await {
    println!("{:?}", result);
}
```

## Cancel Safety

- **Task-level cancellation** (dropping the future) is always safe
- **Reusable `&mut self`** callers should not cancel mid-`.await` if reusing the same transducer — items in flight may be lost

For per-item timeouts, wrap inside `and_then_async`:

```rust
and_then_async(|x| async move {
    tokio::time::timeout(Duration::from_secs(5), fetch(x))
        .await
        .map_err(|_| "timeout")?
})
```
