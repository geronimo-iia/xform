# Execution Modes

Every synchronous `xform!` pipeline runs under pull iteration, fused internal loops, and incremental push without changing its definition.

## Sync Pull: Iterator

`into_iter_sync` returns a lazy `Iterator<Item = Result<Out, Err>>` for composing with standard iterator adapters:

```rust
use xform::{SyncTransducer, xform};

let pipe = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
    map(|x| x * 10) =>
});

for item in pipe.into_iter_sync([1, 2, 3, 4]) {
    println!("{item:?}"); // Ok(20), Ok(40)
}
```

## Sync Pull: Fused Loop

`drive_sync` and `collect_sync` run a fused internal loop without per-item iterator state switching:

```rust
use core::ops::ControlFlow;
use xform::{SyncTransducer, xform};

let pipe = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
    chunk(2) =>
});

let mut results = Vec::new();
pipe.drive_sync([1, 2, 3, 4, 5, 6], |batch| {
    results.push(batch);
    Ok(ControlFlow::Continue(()))
}).unwrap();

let collected = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
}).collect_sync([1, 2, 3, 4]).unwrap();
```

## Sync Push: Incremental

`push_sync` and `flush_sync` feed items one at a time from callbacks, parsers, or actors:

```rust
use core::ops::ControlFlow;
use xform::{StepFlow, SyncTransducer, xform};

let mut pipe = xform!(u32 {
    filter(|x| *x >= 10) =>
    chunk(2) =>
});

let mut output = Vec::new();

for item in [5, 15, 8, 20, 30] {
    let flow = pipe.push_sync(item, |batch| {
        output.push(batch);
        Ok(ControlFlow::Continue(()))
    }).unwrap();

    if flow == StepFlow::SourceDone {
        break;
    }
}

pipe.flush_sync(|batch| {
    output.push(batch);
    Ok(ControlFlow::Continue(()))
}).unwrap();

assert_eq!(output, vec![vec![15, 20], vec![30]]);
```

`push_sync` returns a `StepFlow` controlling the caller loop:

- `StepFlow::Continue` — ready for more items.
- `StepFlow::SourceDone` — an internal slicing stage (`take`, `take_while`) completed; stop pushing and call `flush_sync`.
- `StepFlow::SinkClosed` — the downstream sink returned `ControlFlow::Break(())`; stop immediately.
