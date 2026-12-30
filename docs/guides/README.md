# xform User Guides

1. [Getting Started](01-getting-started.md) — First pipeline, syntax, labels, and fallible stages
2. [Execution Modes](02-execution-modes.md) — Pull iterators, fused loops, and incremental push
3. [Operators Reference](03-operators.md) — Complete stream operator catalog and flush behavior
4. [Async Pipelines](04-async-pipelines.md) — `futures` streams, Tokio channels, `chunk_timeout`, and cancellation
5. [Pipeline Composition](05-composition.md) — `define_transducer!`, `pipe`, `.then`, and `Describe`
6. [Error Handling](06-error-handling.md) — Short-circuiting, recovery patterns, and channel errors
7. [no_std Support](07-no-std.md) — Feature flags and `alloc`-only builds
8. [Behavior Trees](08-behavior-trees.md) — Compile-time fused `bt!` and `define_btree!` trees
9. [External Behavior Tree DSL](09-bt-external-dsl.md) — Runtime YAML/JSON/serde trees, `BtRegistry`, `CompileLimits`, and `build.rs` codegen

## Concepts

- [Transducers](concepts/transducers.md) — Decoupling transformation logic from sync/async transport
- [Zero-Cost ZST Fusion](concepts/zero-cost-zst-fusion.md) — Loop fusion and zero-sized stateless pipelines
- [Flat Async Futures](concepts/flat-async-futures.md) — Keeping `push_async` future sizes bounded without nested combinators

## Quick Reference

```rust
use xform::{SyncTransducer, xform};

let pipe = xform!(u32 {
    filter(|x| *x > 0) =>
    map(|x| x * 2) =>
    chunk(3) =>
});

let result = pipe.collect_sync([1, 2, 3, 4, 5]).unwrap();
```

Fallible pipeline:

```rust
let pipe = xform!(u32, &'static str {
    try_map(|x| if x == 0 { Err("zero") } else { Ok(x) }) =>
});
```

Async pipeline:

```rust
let pipe = xform!(u32 {
    and_then_async(|x| async move { Ok(x * 2) }) =>
});
```

Reusable factory:

```rust
use xform::define_transducer;

define_transducer! {
    pub fn my_processor(threshold: u32): u32 => Vec<u32> {
        filter(move |x| *x >= threshold) =>
        chunk(4) =>
    }
}
```

Behavior tree (`feature = "bt"`):

```rust
use xform::bt::BtStatus;
use xform::{SyncTransducer, bt};

let tree = bt!(u32 {
    sequence [
        condition(|x| *x > 0),
        action(|x| { *x *= 2; BtStatus::Success }),
    ]
});

let ticks = tree.collect_sync([0, 3]).unwrap();
```

## Feature Flags

```toml
# Tokio channel actor and async BT timers/parallel composites
xform = { version = "0.2", features = ["tokio"] }

# Behavior trees (sync + async) or with Tokio
xform = { version = "0.2", features = ["bt"] }
xform = { version = "0.2", features = ["bt", "tokio"] }

# External Behavior Tree DSL (serde core, JSON, or YAML)
xform = { version = "0.2", features = ["bt-dsl"] }
xform = { version = "0.2", features = ["bt-dsl-json"] }
xform = { version = "0.2", features = ["bt-dsl-yaml", "tokio"] }

# Stream adapter only
xform = { version = "0.2", features = ["futures"] }

# no_std + alloc (optionally with "bt")
xform = { version = "0.2", default-features = false, features = ["alloc"] }

# With serde + tracing
xform = { version = "0.2", features = ["serde", "tracing"] }

# Everything enabled (for applications; prefer granular features in libraries)
xform = { version = "0.2", features = ["all"] }
```

Want to see how the macro compiler generates this state machine? Read [Macro Compiler Internals](../macros/README.md).
