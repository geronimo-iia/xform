# Pipeline Composition

`define_transducer!`, `pipe`, and `.then` compose pipelines statically without trait-object boxing.

## Named Factories and Structs (`define_transducer!`)

Declare reusable factory functions (`fn` / `async fn`) or nominal wrapper structs (`struct` / `async struct`):

```rust
use xform::{SyncTransducer, define_transducer};

define_transducer! {
    pub fn sensor_processor(min_value: u32, batch_size: usize): u32 => Result<Vec<u32>, &'static str> {
        ["validate"] filter(move |x| *x >= min_value) =>
        ["decode"]   try_map(|x| if x == 999 { Err("fault") } else { Ok(x * 2) }) =>
        ["batch"]    chunk(batch_size) =>
    }
}

define_transducer! {
    pub struct Validator(threshold: u32): u32 => Result<u32, &'static str> {
        filter(move |x| *x >= threshold) =>
        try_map(|x| Ok(x * 2)) =>
    }
}

let result = sensor_processor(10, 4).collect_sync([5, 15, 20, 999, 30]);
assert_eq!(result, Err("fault"));

let validator = Validator::new(10);
assert_eq!(validator.collect_sync([5, 12]), Ok(vec![24]));
```

## Inline Splicing (`pipe` / `pipe_async`) and Chaining (`.then` / `.then_async`)

Embed a sub-pipeline inline inside `xform!` with `pipe(...)` (or `pipe_async(...)` for async sub-pipelines):

```rust
use xform::{SyncTransducer, define_transducer, xform};

define_transducer! {
    pub fn normalizer(): u32 => u32 {
        map(|x| x.saturating_add(1)) =>
    }
}

let pipe = xform!(u32 {
    ["pre"]    pipe(normalizer()) =>
    ["filter"] filter(|x| *x > 5) =>
});
```

Chain independent pipelines end-to-end with `.then(...)` (sync + async) or `.then_async(...)` (async):

```rust
use xform::{AsyncTransducer, SyncTransducer, xform};

let first = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
    chunk(2) =>
});

let second = xform!(Vec<u32> {
    map(|batch| batch.into_iter().sum::<u32>()) =>
});

let combined = first.then(second);
assert_eq!(combined.collect_sync([1, 2, 3, 4, 5, 6]).unwrap(), vec![6, 6]);

let async_combined = xform!(u32 { filter(|x| *x > 0) => })
    .then_async(xform!(u32 { map_async(|x| async move { x * 2 }) => }));
```

Both `pipe` and `Then` cascade end-of-stream flushes from upstream to downstream.

## Introspection (`Describe`)

Every `xform!`, `define_transducer!`, and `Then` pipeline implements `Describe`:

```rust
use xform::{Describe, xform};

let pipe = xform!(u32 {
    ["a"] filter(|x| *x > 0) =>
    ["b"] chunk(4) =>
});

let desc = pipe.describe();
println!("{}", desc.to_tree_string());
println!("{}", desc.to_mermaid());
```

`to_tree_string()` output:

```text
pipeline <anonymous> [sync] (u32 -> alloc::vec::Vec<u32>, err: core::convert::Infallible)
├── [a] filter (Stateless)
└── [b] chunk (Windowing, n = 4)
```

`to_mermaid()` output:

```mermaid
flowchart LR
    in(["in: u32"])
    s0("a: filter")
    in --> s0
    s1[["b: chunk (n = 4)"]]
    s0 --> s1
    out(["out: alloc::vec::Vec<u32>"])
    s1 --> out
```

With `feature = "serde"`, `PipelineDescriptor` serializes directly via `serde_json::to_string_pretty(&pipe.describe())`.
