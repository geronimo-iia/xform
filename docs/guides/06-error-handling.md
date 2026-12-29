# Error Handling

Specify an error type as the second argument to `xform!` to enable fallible stages. Omitting it sets `Err = core::convert::Infallible`.

```rust
use xform::{SyncTransducer, xform};

let pipe = xform!(u32, &'static str {
    ["validate"] try_map(|x| if x == 0 { Err("zero!") } else { Ok(x * 2) }) =>
    ["batch"]    chunk(3) => // Never reached after Err
});

assert_eq!(pipe.collect_sync([1, 2, 3]), Ok(vec![vec![2, 4, 6]]));
assert_eq!(pipe.collect_sync([1, 0, 3]), Err("zero!"));
```

Any `Err(e)` short-circuits immediately: downstream stages do not run and remaining upstream items are not pulled.

## Fallible Operators

| Operator | Signature |
|---|---|
| `try_map(f)` / `and_then(f)` | `FnMut(T) -> Result<U, E>` |
| `try_filter(p)` | `FnMut(&T) -> Result<bool, E>` |
| `and_then_async(f)` | `FnMut(T) -> impl Future<Output = Result<U, E>> + Send` |
| `try_filter_map_async(f)` | `FnMut(T) -> impl Future<Output = Result<Option<U>, E>> + Send` |

## Recovery Patterns

Drop failing items with `filter_map`, substitute defaults with `map`, or inspect inputs before a fallible stage:

```rust
// Drop parse failures
let drop_err = xform!(u32 {
    filter_map(|x| parse(x).ok()) =>
});

// Substitute a fallback value
let fallback = xform!(u32 {
    map(|x| risky_operation(x).unwrap_or(0)) =>
});

// Log before parsing
let logged = xform!(String, core::num::ParseIntError {
    inspect(|s| println!("parsing: {s}")) =>
    try_map(|s| s.parse::<u32>()) =>
});
```

## Async and Channel Errors

`and_then_async` supports standard `?` propagation inside its async block, and `run_channel` forwards the `Err(e)` to `out_tx` (best-effort) before exiting with `StopReason::Failed`:

```rust
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use xform::{AsyncTransducer, StopReason, xform};

let pipe = xform!(u32, &'static str {
    try_map(|x| if x == 0 { Err("zero") } else { Ok(x) }) =>
});

let (in_tx, in_rx) = mpsc::channel(8);
let (out_tx, mut out_rx) = mpsc::channel(8);

tokio::spawn(async move {
    in_tx.send(1).await.unwrap();
    in_tx.send(0).await.unwrap();
    in_tx.send(2).await.unwrap();
});

let reason = pipe.run_channel(in_rx, out_tx, CancellationToken::new()).await;
assert_eq!(reason, StopReason::Failed);
// out_rx receives Ok(1), then Err("zero")
```

With `feature = "tracing"`, fallible stages emit `tracing::debug!(stage = ..., operator = ..., "stage error")` on error regardless of whether the stage has an explicit `["label"]`.
