# Error Handling

`xform` provides structured error propagation with short-circuit semantics.

## Fallible Pipelines

Specify an error type as the second macro argument:

```rust
use xform::{SyncTransducer, xform};

let pipe = xform!(u32, &'static str {
    try_map(|x| if x == 0 { Err("zero!") } else { Ok(x * 2) }) =>
});

assert_eq!(pipe.collect_sync([1, 2, 3]), Ok(vec![2, 4, 6]));
assert_eq!(pipe.collect_sync([1, 0, 3]), Err("zero!"));
```

## Short-Circuit Behavior

Errors immediately halt processing:

```rust
let pipe = xform!(u32, String {
    ["validate"] try_map(|x| {
        if x > 100 { Err(format!("too big: {x}")) }
        else { Ok(x) }
    }) =>
    ["process"] map(|x| x * 2) =>  // Never reached on error
    ["batch"]   chunk(3) =>        // Never reached on error
});
```

## Fallible Operators

| Operator | Signature |
|----------|-----------|
| `try_map(f)` | `FnMut(T) -> Result<U, E>` |
| `try_filter(p)` | `FnMut(&T) -> Result<bool, E>` |
| `and_then_async(f)` | `FnMut(T) -> Future<Output = Result<U, E>>` |
| `try_filter_map_async(f)` | `FnMut(T) -> Future<Output = Result<Option<U>, E>>` |

## Error Recovery Patterns

### Filtering Errors

Convert errors to `None` with `filter_map`:

```rust
let pipe = xform!(u32 {
    filter_map(|x| parse(x).ok()) =>  // Silently drop parse failures
});
```

### Logging Errors

Use `inspect` before fallible stages:

```rust
let pipe = xform!(String, ParseError {
    inspect(|s| log::debug!("parsing: {s}")) =>
    try_map(|s| s.parse::<u32>()) =>
});
```

### Default on Error

```rust
let pipe = xform!(u32 {
    map(|x| risky_operation(x).unwrap_or(0)) =>
});
```

## Async Error Handling

```rust
use xform::{AsyncTransducer, xform};

let pipe = xform!(u32, MyError {
    and_then_async(|x| async move {
        let result = fetch(x).await?;
        validate(result)?;
        Ok(result)
    }) =>
});
```

## Channel Actor Errors

With `run_channel`, errors are forwarded to the output channel:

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
    in_tx.send(0).await.unwrap();  // Will cause error
    in_tx.send(2).await.unwrap();  // Never processed
});

let reason = pipe.run_channel(in_rx, out_tx, CancellationToken::new()).await;
assert_eq!(reason, StopReason::Failed);

// Output channel received: Ok(1), Err("zero")
```

## Infallible Pipelines

Omit the error type for infallible pipelines:

```rust
let pipe = xform!(u32 {
    map(|x| x + 1) =>
    filter(|x| *x > 5) =>
});
// Error type is core::convert::Infallible
```

## Tracing Errors

With `tracing` feature, errors emit debug spans:

```toml
[dependencies]
xform = { version = "0.2", features = ["tracing"] }
```

```rust
let pipe = xform!(u32, &'static str {
    ["validate"] try_map(|x| if x == 0 { Err("zero") } else { Ok(x) }) =>
});
// Emits: tracing::debug!(stage = "validate", operator = "try_map", "stage error")
```
