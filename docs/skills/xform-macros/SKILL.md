---
name: xform-macros
description: >-
  Implement xform transducers and behavior trees using the macro API only
  (xform!, define_transducer!, bt!, define_btree!). Covers operator catalog,
  execution modes, BT primitives, composition, and the key gotchas that cause
  silent bugs or compile errors.
metadata:
  version: "0.3.0"
---

# xform Macro API — Transducers and Behavior Trees

## Cargo features

| Need | Feature |
|---|---|
| Sync transducers only | `default` (`std`) |
| `chunk_timeout` | `std` (`tokio` enables Tokio clock alignment) |
| `futures_core::Stream` | `futures` |
| Tokio `run_channel`, async BT timers/parallel composites | `tokio` |
| `bt!`, `define_btree!` (including `action_async` / `try_action_async`) | `bt` |
| `Describe`, `to_mermaid()`, `to_tree_string()` | always available |
| `serde` on descriptors / `BtStatus` / `Tick` | `serde` |
| `tracing` hooks on labeled stages/nodes and errors | `tracing` |
| Everything enabled | `all` |

`no_std` + `alloc` build: `default-features = false, features = ["alloc"]`.

---

## Transducers

### `xform!` — inline anonymous pipeline

```rust
use xform::{SyncTransducer, xform};

let pipe = xform!(InputType, ErrType {
    ["label"] operator(args) =>
    ["label"] operator(args) =>
});
```

- `InputType` is the item type fed into the pipeline.
- `ErrType` is only required when a fallible operator (`try_map`, `and_then_async`, …) is present. Omit it for infallible pipelines: `xform!(u32 { … })`.
- Every stage is optional-labeled with `["label"]`. Labels appear in `Describe` output and `tracing`.
- The trailing `=>` after the last stage is required.

### `define_transducer!` — named reusable pipeline

```rust
use xform::define_transducer;

define_transducer! {
    pub fn my_pipe(param: u32): InputType => Result<Vec<InputType>, ErrType> {
        ["stage"] map(move |x| x + param) =>
        ["window"] chunk(4) =>
    }
}

// Infallible (defaults Err = core::convert::Infallible)
define_transducer! {
    pub fn my_infallible(param: u32): InputType => Vec<InputType> {
        ["stage"] map(move |x| x + param) =>
        ["window"] chunk(4) =>
    }
}
```

- Parameters are captured by value into the closures via `move`.
- Use `=> Result<OutType, ErrType>` for fallible pipelines and `=> OutType` for infallible pipelines.
- Also supports `pub async fn`, nominal `pub struct Name(args...): In => Out` (or zero-arg `pub struct Name: In => Out`), and `Result<Out, Err>` variants.

### Operator catalog

**Stateless**
```rust
map(|x| x * 2)
filter(|x| *x > 0)
filter_map(|x| if x > 0 { Some(x) } else { None })
inspect(|x| println!("{x}"))   // alias: tap
```

**Fallible** — short-circuits on `Err`, propagates downstream
```rust
try_map(|x| if x > 100 { Err("overflow") } else { Ok(x) })   // alias: and_then
try_filter(|x| if *x == 0 { Err("zero") } else { Ok(*x > 5) })
```

**Async** — require `AsyncTransducer`, pipeline becomes async-only
```rust
map_async(|x| async move { x * 2 })
and_then_async(|x| async move { Ok(x * 2) })
filter_map_async(|x| async move { Some(x) })
try_filter_map_async(|x| async move { Ok(Some(x)) })
```

**1-to-many**
```rust
flat_map(|x| [x, x * 10])      // IntoIterator
flatten()                        // item must be IntoIterator
```

**Slicing**
```rust
take(n)
skip(n)
take_while(|x| *x < 100)
skip_while(|x| *x < 10)
```

**Stateful**
```rust
enumerate()                      // Out = (usize, T)
dedup()                          // drops consecutive duplicates
scan(init_value, |state, x| { *state += x; Some(*state) })
```

**Windowing**
```rust
chunk(n)       // Out = Vec<T>; flushes partial remainder on flush
batch(n)       // Out = Vec<T>; drops partial remainder on flush
chunk_timeout(n, Duration::from_millis(50))  // std feature (async-only); flushes on size, idle, or flush
```

**Reducing** — emits once on flush
```rust
reduce(0u32, |acc, x| *acc += x)  // alias: fold; acc is &mut Acc, closure returns ()
```

**Composition**
```rust
pipe(sub_pipeline)               // splice a SyncTransducer
pipe_async(sub_pipeline)         // splice an AsyncTransducer
```

### Execution modes

```rust
// Consume into Vec — one-shot, consumes self
let result: Result<Vec<Out>, Err> = pipe.collect_sync(input_iter);

// Fused internal loop — fastest, auto-flushes
pipe.drive_sync(input_iter, |item| Ok(ControlFlow::Continue(())))?;

// External Iterator
for item in pipe.into_iter_sync(input_iter) { … }

// Incremental push — reuse the same pipe across many items
pipe.push_sync(item, |out| Ok(ControlFlow::Continue(())))?;
pipe.flush_sync(|out| Ok(ControlFlow::Continue(())))?;  // must call to drain chunk/reduce

// Async push
pipe.push_async(item, |out| async { Ok(ControlFlow::Continue(())) }).await?;
pipe.flush_async(|out| async { Ok(ControlFlow::Continue(())) }).await?;

// Stream (futures feature)
let stream = pipe.into_stream(input_iter);  // futures_core::Stream

// Tokio actor (tokio feature)
let reason: StopReason = pipe.run_channel(in_rx, out_tx, cancel_token).await;
```

**Key gotcha**: `collect_sync` consumes `self`. Use `push_sync` when you need to call the same pipeline instance multiple times.

### Composition with `.then` / `.then_async`

```rust
let combined = pipe_a.then(pipe_b);         // SyncTransducer
let combined = pipe_a.then_async(pipe_b);   // AsyncTransducer
```

Flush cascades left-to-right automatically.

---

## Behavior Trees

### `bt!` — inline anonymous tree

```rust
use xform::{SyncTransducer, bt};
use xform::bt::{BtStatus, Tick};

let tree = bt!(BlackboardType {
    ["label"] composite_or_leaf
});

// Fallible tree
let fallible_tree = bt!(BlackboardType, ErrType {
    ["label"] try_action(|b: &mut BlackboardType| Ok(BtStatus::Success))
});
```

- Output type is always `Tick<B>` where `B` is the blackboard type.
- Omit `ErrType` for infallible trees (`Err = core::convert::Infallible`).
- Stateless trees are ZSTs (0 bytes).
- Implements `SyncTransducer<B, Out = Tick<B>, Err = ...>` and `AsyncTransducer` when no async leaves or Tokio nodes are present.

### `define_btree!` — named reusable subtree

```rust
use xform::define_btree;

define_btree! {
    pub fn my_subtree(param: u8): BlackboardType {
        condition(move |b| b.value >= param)
    }
}

// Fallible variant (also supports `async fn` and nominal `struct`)
define_btree! {
    pub fn my_fallible_subtree(param: u8): BlackboardType, ErrType {
        try_action(move |b| if b.value >= param { Ok(BtStatus::Success) } else { Err("low") })
    }
}

// Use as a leaf inside bt! or xform!
let tree = bt!(B { sub(my_subtree(20)) });
let pipe = xform!(B { pipe(my_subtree(20)) => });
```

### Leaf primitives

```rust
condition(|b: &B| b.value > 0)              // Success / Failure, no mutation
action(|b: &mut B| { b.x = 1; BtStatus::Success })
try_action(|b: &mut B| Ok(BtStatus::Success))   // can return Err
action_async(|b: B| async move { Tick::ok(b) })          // bt feature (async-only)
try_action_async(|b: B| async move { Ok(Tick::ok(b)) })  // bt feature (async-only)
sub(my_subtree(param))                       // inline SyncTransducer subtree
sub_async(my_async_subtree(param))           // inline AsyncTransducer subtree
```

### Composites

```rust
// Runs children left-to-right; stops on first Failure
sequence [ child1, child2, child3 ]

// sequence_mem: resumes from the last Running child across ticks
sequence_mem [ child1, child2 ]

// sequence_threshold(k, [...]): succeeds when k children succeed
sequence_threshold(2, [ c1, c2, c3 ])

// Runs children left-to-right; stops on first Success
fallback [ child1, child2 ]          // alias: selector

// fallback_mem: resumes from the last Running child across ticks
fallback_mem [ child1, child2 ]

// random_fallback: shuffles children using caller-provided RNG (|upper: usize| -> usize)
random_fallback(rng, [ child1, child2 ])

// decision: if condition { left } else { right }
decision(|b| b.flag, action_if_true, action_if_false)

// guard: if condition { tick child } else { return Success (skip) }
guard(|b| b.ready, action_to_run)

// switch: dispatch on a key value
switch(
    |b| b.mode,
    {
        Mode::A => child_a,
        Mode::B => child_b,
    },
    default_child,
)
```

**`guard` gotcha**: false condition returns `Success`, not `Failure`. It skips the child silently. Use `sequence [ condition, action ]` when you need the parent to fail on a false condition.

### Decorators and loops

```rust
invert(child)                    // flips Success ↔ Failure
force_success(child)             // always Success
force_failure(child)             // always Failure
run_once(child)                  // ticks child once, returns cached status forever after

retry(n, child)                  // intra-tick: retries child up to n times until Success
retry_ticks(n, child)            // cross-tick: returns Running for n - 1 failures, Failure on n-th
retry_until_success(child)       // retries forever until Success
retry_until_failure(child)       // retries forever until Failure

repeat_n(n, child)               // ticks child exactly n times per tick
repeat_while(|b| cond, child)    // loops while condition holds
repeat_until(|b| cond, child)    // loops until condition holds
do_while(child, |b| cond)        // ticks child once, then loops while condition holds

cooldown(Duration::from_millis(500), child)  // std feature; rate-limits child
```

**`retry` vs `retry_ticks`**: `retry` is intra-tick (all attempts in one `push_sync` call). `retry_ticks` returns `Running` and requires multiple `push_sync` calls.

### Tokio async composites (`bt` + `tokio`)

```rust
delay_async(Duration::from_millis(50), child)

// timeout: snapshot B before child, restore on deadline exceeded
timeout(Duration::from_millis(100), child)

// parallel_race: all branches start concurrently, first to finish wins (parens optional)
parallel_race([ branch_a, branch_b ])

// parallel_join: split B into (B1, B2), run concurrently, merge back
parallel_join(
    2,
    |b| (b.sensors, b.actuators),
    |sensors, actuators| B { sensors, actuators },
    sensor_tree,
    actuator_tree,
)
```

`timeout` and `parallel_race` require `B: Clone` on the blackboard type.

### Splicing a BT into an `xform!` pipeline

```rust
let tree = bt!(B { … });

// sync pipeline
let pipe = xform!(B {
    ["bt"] pipe(tree) =>
});

// async pipeline
let pipe = xform!(B {
    ["bt"] pipe_async(tree) =>
});
```

Output type of the pipeline becomes `Tick<B>`.

### Multi-tick patterns

`collect_sync` consumes `self` — use `push_sync` for multi-tick scenarios:

```rust
let mut tree = bt!(B { … });
let mut last_tick = Tick::fail(B::default());

for input in inputs {
    let _ = tree.push_sync(input, |t| {
        last_tick = t;
        Ok(ControlFlow::Continue(()))
    });
}
```

### `Describe` — ASCII tree and Mermaid

```rust
use xform::Describe;

println!("{}", pipe.describe().to_tree_string());
println!("{}", pipe.describe().to_mermaid());
```

Works on any `xform!`, `define_transducer!`, `bt!`, `define_btree!`, and `.then()` result.

---

## Common mistakes

- **Missing `flush_sync`/`flush_async`**: `chunk`, `batch`, `reduce` buffer items. Without a flush call the last partial window is never emitted.
- **`collect_sync` moves the pipeline**: call it only once, or use `push_sync` in a loop.
- **`cooldown` state persists across ticks**: two consecutive `push_sync` calls on the same tree instance within the window will block the second. Use separate instances to test each call independently.
- **`guard` returns `Success` on false**: it is not a gate — it is an optional side-effect. Use `sequence [ condition, action ]` to fail the parent when the condition is false.
- **`switch` uses Rust `match` patterns**: cases are matched in declaration order using standard Rust pattern syntax (`pat => child`), supporting ranges, enum destructuring, and wildcards.
- **`reduce` mutates `&mut Acc`**: the reducer closure takes `(&mut Acc, Item)` and returns `()`, e.g. `reduce(0u32, |acc, x| *acc += x)`.
- **Async pipeline from sync operators**: a pipeline with only sync operators implements both `SyncTransducer` and `AsyncTransducer`. Adding any `*_async` operator makes it async-only.
