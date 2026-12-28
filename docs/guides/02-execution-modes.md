# Execution Modes

`xform` pipelines support four execution quadrants. Write once, run anywhere.

## Sync Pull: Iterator

Use `into_iter_sync` for lazy, on-demand processing:

```rust
use xform::{SyncTransducer, xform};

let pipe = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
    map(|x| x * 10) =>
});

// Lazy iteration
for item in pipe.into_iter_sync([1, 2, 3, 4]) {
    println!("{:?}", item); // Ok(20), Ok(40)
}
```

## Sync Pull: Fused Loop

Use `drive_sync` or `collect_sync` for maximum performance:

```rust
use core::ops::ControlFlow;
use xform::{SyncTransducer, xform};

let mut pipe = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
    chunk(2) =>
});

// Fused internal loop (fastest)
let mut results = Vec::new();
pipe.drive_sync([1, 2, 3, 4, 5, 6], |batch| {
    results.push(batch);
    Ok(ControlFlow::Continue(()))
}).unwrap();

// Or simply collect
let collected = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
}).collect_sync([1, 2, 3, 4]).unwrap();
```

## Sync Push: Incremental

Use `push_sync` + `flush_sync` for event-driven scenarios:

```rust
use core::ops::ControlFlow;
use xform::{StepFlow, SyncTransducer, xform};

let mut pipe = xform!(u32 {
    filter(|x| *x >= 10) =>
    chunk(2) =>
});

let mut output = Vec::new();

// Push items one at a time (e.g., from callbacks)
for item in [5, 15, 8, 20, 30] {
    let flow = pipe.push_sync(item, |batch| {
        output.push(batch);
        Ok(ControlFlow::Continue(()))
    }).unwrap();
    
    if flow == StepFlow::SourceDone {
        break; // Pipeline exhausted (e.g., take(N))
    }
}

// Flush remaining buffered state
pipe.flush_sync(|batch| {
    output.push(batch);
    Ok(ControlFlow::Continue(()))
}).unwrap();

assert_eq!(output, vec![vec![15, 20], vec![30]]);
```

## StepFlow Control

`push_sync` returns `StepFlow` indicating pipeline state:

| Value | Meaning |
|-------|---------|
| `Continue` | Ready for more items |
| `SourceDone` | Internal stage exhausted (e.g., `take`); flush downstream |
| `SinkClosed` | Consumer closed; stop immediately |

## When to Use Each Mode

| Mode | Use Case |
|------|----------|
| `into_iter_sync` | Composing with other iterators |
| `drive_sync` / `collect_sync` | Batch processing, maximum throughput |
| `push_sync` + `flush_sync` | Event callbacks, streaming parsers, actors |

## Next Steps

- [Operators Reference](03-operators.md)
- [Async Pipelines](04-async-pipelines.md)
