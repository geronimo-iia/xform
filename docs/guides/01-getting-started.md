# Getting Started with xform

This guide walks you through your first `xform` pipeline.

## Installation

Add to your `Cargo.toml`:

```toml
[dependencies]
xform = "0.2"
```

For async features:

```toml
[dependencies]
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

**What happened:**
1. `filter` kept only even numbers: `[2, 4, 6]`
2. `map` multiplied each by 10: `[20, 40, 60]`
3. `chunk(2)` grouped into batches of 2, flushing the partial remainder

## Pipeline Syntax

The `xform!` macro takes an input type and a chain of operators:

```rust
xform!(InputType, ErrorType {
    operator1(...) =>
    operator2(...) =>
    operator3(...) =>
})
```

If your pipeline is infallible, omit the error type:

```rust
xform!(u32 {
    map(|x| x + 1) =>
})
```

## Adding Labels

Labels help with debugging and introspection:

```rust
let pipe = xform!(u32 {
    ["keep_even"] filter(|x| *x % 2 == 0) =>
    ["scale"]     map(|x| x * 10) =>
    ["batch"]     chunk(2) =>
});
```

## Fallible Pipelines

Use `try_map` for operations that can fail:

```rust
let pipe = xform!(u32, &'static str {
    try_map(|x| if x == 0 { Err("zero!") } else { Ok(x * 2) }) =>
});

assert_eq!(pipe.collect_sync([1, 2, 3]), Ok(vec![2, 4, 6]));
assert_eq!(pipe.collect_sync([1, 0, 3]), Err("zero!"));
```

## Next Steps

- [Execution Modes](02-execution-modes.md) — Learn push vs pull patterns
- [Operators Reference](03-operators.md) — Full operator catalog
- [Async Pipelines](04-async-pipelines.md) — Tokio integration
