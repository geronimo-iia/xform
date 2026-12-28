# xform User Guides

Human-friendly guides for the `xform` transducer library.

## Guides

1. [Getting Started](01-getting-started.md) — Your first pipeline
2. [Execution Modes](02-execution-modes.md) — Push vs pull, sync vs async
3. [Operators Reference](03-operators.md) — Complete operator catalog
4. [Async Pipelines](04-async-pipelines.md) — Tokio integration
5. [Pipeline Composition](05-composition.md) — Modular, reusable pipelines
6. [Error Handling](06-error-handling.md) — Fallible pipelines
7. [no_std Support](07-no-std.md) — Embedded and constrained environments

## Quick Reference

### Basic Pipeline

```rust
use xform::{SyncTransducer, xform};

let pipe = xform!(u32 {
    filter(|x| *x > 0) =>
    map(|x| x * 2) =>
    chunk(3) =>
});

let result = pipe.collect_sync([1, 2, 3, 4, 5]).unwrap();
```

### Fallible Pipeline

```rust
let pipe = xform!(u32, &'static str {
    try_map(|x| if x == 0 { Err("zero") } else { Ok(x) }) =>
});
```

### Async Pipeline

```rust
let pipe = xform!(u32 {
    and_then_async(|x| async move { Ok(x * 2) }) =>
});
```

### Reusable Factory

```rust
use xform::define_transducer;

define_transducer! {
    pub fn my_processor(threshold: u32): u32 => u32 {
        filter(move |x| *x >= threshold) =>
        chunk(4) =>
    }
}
```

## Execution Modes

| Mode | Method | Use Case |
|------|--------|----------|
| Sync Pull (Iterator) | `into_iter_sync` | Lazy composition |
| Sync Pull (Fused) | `collect_sync`, `drive_sync` | Maximum throughput |
| Sync Push | `push_sync` + `flush_sync` | Event callbacks |
| Async Pull | `into_stream` | Stream composition |
| Async Push | `push_async` + `flush_async` | Async callbacks |
| Tokio Actor | `run_channel` | Bounded channel processing |

## Feature Flags

```toml
# Full Tokio support
xform = { version = "0.2", features = ["tokio"] }

# Stream adapter only
xform = { version = "0.2", features = ["futures"] }

# no_std + alloc
xform = { version = "0.2", default-features = false, features = ["alloc"] }

# With serde + tracing
xform = { version = "0.2", features = ["serde", "tracing"] }
```
