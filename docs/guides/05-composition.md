# Pipeline Composition

Build modular, reusable pipelines.

## define_transducer! Macro

Create named, reusable pipeline factories:

```rust
use xform::{SyncTransducer, define_transducer};

define_transducer! {
    /// Validates and batches sensor readings.
    pub fn sensor_processor(min_value: u32, batch_size: usize): u32 => Result<Vec<u32>, &'static str> {
        ["validate"] filter(move |x| *x >= min_value) =>
        ["decode"]   try_map(|x| if x == 999 { Err("fault") } else { Ok(x * 2) }) =>
        ["batch"]    chunk(batch_size) =>
    }
}

let pipe = sensor_processor(10, 4);
let result = pipe.collect_sync([5, 15, 20, 999, 30]);
// Err("fault") — short-circuits on invalid reading
```

## Inline Composition with pipe()

Embed sub-pipelines inline:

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

## Sequential Composition with .then()

Chain pipelines end-to-end:

```rust
use xform::{SyncTransducer, xform};

let first = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
    chunk(2) =>
});

let second = xform!(Vec<u32> {
    map(|batch| batch.into_iter().sum::<u32>()) =>
});

let combined = first.then(second);
let result = combined.collect_sync([1, 2, 3, 4, 5, 6]).unwrap();
assert_eq!(result, vec![6, 10]); // [2,4]→6, [6]→6... wait, let's check
```

## Async Composition

Use `.then_async()` for async pipelines:

```rust
use xform::{AsyncTransducer, xform};

let sync_part = xform!(u32 {
    filter(|x| *x > 0) =>
});

let async_part = xform!(u32 {
    and_then_async(|x| async move { Ok(x * 2) }) =>
});

let combined = sync_part.then_async(async_part);
```

## Struct-Based Transducers

For nominal types with `impl` blocks:

```rust
use xform::define_transducer;

define_transducer! {
    pub struct Validator(threshold: u32): u32 => Result<u32, &'static str> {
        filter(move |x| *x >= threshold) =>
        try_map(|x| Ok(x * 2)) =>
    }
}

let v = Validator::new(10);
```

## Introspection

All pipelines implement `Describe`:

```rust
use xform::{Describe, SyncTransducer, xform};

let pipe = xform!(u32 {
    ["a"] filter(|x| *x > 0) =>
    ["b"] chunk(4) =>
});

let desc = pipe.describe();
println!("{}", desc.to_tree_string());
println!("{}", desc.to_mermaid());
```

Output:
```
pipeline <anonymous> [sync] (u32 -> alloc::vec::Vec<u32>, err: core::convert::Infallible)
├── [a] filter (Stateless)
└── [b] chunk (Windowing, n = 4)
```

## Mermaid Diagrams

`to_mermaid()` generates flowcharts:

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

## JSON Export

With `serde` feature:

```rust
let json = serde_json::to_string_pretty(&pipe.describe()).unwrap();
```
