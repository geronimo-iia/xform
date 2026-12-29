# Async Pipelines

Enable `futures` for executor-agnostic `Stream` support, or `tokio` for bounded `mpsc` channel actors and timer integration:

```toml
[dependencies]
xform = { version = "0.2", features = ["tokio"] }
# Stream adapter without Tokio:
xform = { version = "0.2", features = ["futures"] }
```

## Async Operators and `chunk_timeout`

Including any `*_async` operator or `chunk_timeout` compiles the pipeline as `AsyncTransducer`-only:

```rust
use std::time::Duration;
use xform::{AsyncTransducer, xform};

let pipe = xform!(u32, &'static str {
    map(|x| x * 2) =>
    and_then_async(|x| async move {
        if x > 100 { Err("too big") } else { Ok(x) }
    }) =>
    chunk_timeout(32, Duration::from_millis(50)) =>
});

let result = pipe.collect_async([1, 2, 3]).await;
```

`chunk_timeout(n, dur)` flushes its buffer when `n` items accumulate, when `dur` elapses since the first buffered item, or when the pipeline flushes at end-of-stream.

## Tokio Channel Actor (`run_channel`)

`run_channel` drives a pipeline between bounded `tokio::sync::mpsc` channels under a `biased; tokio::select!` loop that prioritizes `CancellationToken`, idle `chunk_timeout` deadlines, and incoming messages:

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
            Ok(batch.into_iter().sum::<u32>())
        }) =>
    });

    let (in_tx, in_rx) = mpsc::channel(256);
    let (out_tx, mut out_rx) = mpsc::channel(256);
    let cancel = CancellationToken::new();

    let handle = tokio::spawn(pipe.run_channel(in_rx, out_tx, cancel.clone()));

    for i in 0..100 {
        in_tx.send(i).await.unwrap();
    }
    drop(in_tx);

    while let Some(result) = out_rx.recv().await {
        println!("batch sum: {result:?}");
    }

    assert_eq!(handle.await.unwrap(), StopReason::UpstreamClosed);
}
```

`run_channel` returns a `StopReason`:

| Reason | Meaning |
|---|---|
| `UpstreamClosed` | Upstream sender dropped; buffered stages flushed cleanly |
| `ShortCircuited` | An internal stage (`take`, `take_while`) completed early and flushed downstream |
| `Failed` | A fallible stage returned `Err(e)`, forwarded best-effort to `out_tx` |
| `DownstreamClosed` | Output receiver dropped |
| `Cancelled` | `CancellationToken` fired; in-flight futures preempted immediately |

Close `in_tx` for graceful shutdown with final flushing; call `cancel.cancel()` for immediate preemption even under backpressure.

## Stream Adapter (`into_stream`)

`into_stream` wraps any `AsyncTransducer` and upstream `futures_core::Stream` into a zero-`unsafe` `SafeAsyncStream`:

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
    println!("{result:?}");
}
```

## Cancel Safety

Task-level cancellation (dropping the driving future) is safe. Callers holding `&mut transducer` across `push_async` should not drop a pending `push_async` future and reuse the same transducer, because items inside in-flight stages can be lost. For per-item deadlines without cancelling the pipeline, wrap the inner future inside `and_then_async`:

```rust
and_then_async(|x| async move {
    tokio::time::timeout(Duration::from_secs(5), fetch(x))
        .await
        .map_err(|_| "timeout")?
})
```
