# Getting Started with xform

Add `xform` to `Cargo.toml`:

```toml
[dependencies]
xform = "0.2"
# For Tokio actors and timers:
xform = { version = "0.2", features = ["tokio"] }
```

## Your First Pipeline

```rust
use xform::{SyncTransducer, xform};

let pipe = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
    map(|x| x * 10) =>
    chunk(2) =>
});

let result = pipe.collect_sync([1, 2, 3, 4, 5, 6]).unwrap();
assert_eq!(result, vec![vec![20, 40], vec![60]]);
```

`filter` retains `[2, 4, 6]`, `map` scales each value to `[20, 40, 60]`, and `chunk(2)` groups them into `[20, 40]` plus the flushed remainder `[60]`.

## Pipeline Syntax and Labels

`xform!` takes an input type, an optional error type (defaulting to `core::convert::Infallible`), and a `=>`-delimited chain of stages. Any stage accepts an optional leading `["label"]` for `Describe` output and `tracing` events:

```rust
let pipe = xform!(u32, &'static str {
    ["keep_even"] filter(|x| *x % 2 == 0) =>
    ["scale"]     try_map(|x| if x == 0 { Err("zero!") } else { Ok(x * 10) }) =>
    ["batch"]     chunk(2) =>
});

assert_eq!(pipe.collect_sync([2, 4, 6]), Ok(vec![vec![20, 40], vec![60]]));
assert_eq!(pipe.collect_sync([2, 0, 6]), Err("zero!"));
```

Continue with [Execution Modes](02-execution-modes.md) to drive the same pipeline across pull, push, and async contexts.
