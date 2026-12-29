# Behavior Trees

Enable the `bt` feature to compile behavior trees into flat transducers that run standalone or splice into `xform!` pipelines.

```toml
[dependencies]
xform = { version = "0.2", features = ["bt"] }
# Add `tokio` for `delay_async`, `timeout`, `parallel_race`, and `parallel_join`:
xform = { version = "0.2", features = ["bt", "tokio"] }
```

Every `bt!` and `define_btree!` expression compiles a tree over a typed blackboard `B` into a single `Fused` state machine outputting `Tick<B>`. Stateless trees with non-capturing closures are zero-sized types (`size_of_val == 0`). Trees containing only synchronous nodes implement both `SyncTransducer<B, Out = Tick<B>>` and `AsyncTransducer<B, Out = Tick<B>>`. Trees containing async leaves or Tokio timing/concurrency nodes implement `AsyncTransducer<B, Out = Tick<B>>`. Every compiled tree implements `Describe`.

## Core Types

A tick consumes a blackboard `B` and returns `Tick<B>` containing the updated blackboard (`ctx`) and a three-state `BtStatus`:

- `BtStatus::Success` — the node completed its goal.
- `BtStatus::Failure` — the node did not meet its goal or guard.
- `BtStatus::Running` — the node needs additional ticks to finish.

`Tick::ok(ctx)`, `Tick::fail(ctx)`, and `Tick::running(ctx)` construct ticks directly, and `(B, BtStatus)` converts via `Into<Tick<B>>`.

## Writing a Tree

```rust
use xform::bt::{BtStatus, Tick};
use xform::{SyncTransducer, bt};

#[derive(Debug, PartialEq, Eq)]
struct Drone {
    battery: u8,
    armed: bool,
}

let mission = bt!(Drone {
    ["root"] sequence [
        ["battery"] condition(|d| d.battery > 20),
        ["arm"]     action(|d| {
            d.armed = true;
            BtStatus::Success
        }),
    ]
});

let ticks = mission
    .collect_sync([
        Drone { battery: 80, armed: false },
        Drone { battery: 10, armed: false },
    ])
    .unwrap();

assert_eq!(ticks[0], Tick::ok(Drone { battery: 80, armed: true }));
assert_eq!(ticks[1], Tick::fail(Drone { battery: 10, armed: false }));
```

Specify a fallible error type as a second type argument: `bt!(Drone, MyError { ... })`. Without it, `Err` defaults to `core::convert::Infallible`.

## Leaves and Closure Ownership

Synchronous leaves borrow the blackboard in place; asynchronous leaves take ownership of `B` and return a `Send` future yielding any `Out: Into<Tick<B>>` (such as `(B, BtStatus)` or `Tick<B>`). Taking `B` by value in async leaves avoids unstable lending-closure `Send` bounds while keeping futures unboxed.

| Leaf | Mode | Closure signature |
|---|---|---|
| `condition(pred)` | Sync & Async | `FnMut(&B) -> bool` (`true` → `Success`, `false` → `Failure`) |
| `action(f)` | Sync & Async | `FnMut(&mut B) -> BtStatus` |
| `try_action(f)` | Sync & Async | `FnMut(&mut B) -> Result<BtStatus, Err>` |
| `action_async(f)` | Async only | `FnMut(B) -> impl Future<Output: Into<Tick<B>>> + Send` |
| `try_action_async(f)` | Async only | `FnMut(B) -> impl Future<Output = Result<Out, Err>> + Send` |
| `sub(tree)` | Sync & Async | `SyncTransducer<B, Out = Tick<B>, Err = Err> + Describe` |
| `sub_async(tree)` | Async only | `AsyncTransducer<B, Out = Tick<B>, Err = Err> + Describe` |

## Composites and Routing

| Composite | State | Semantics |
|---|---|---|
| `sequence [a, b, ...]` | None | Runs children from index 0; stops on first `Failure` or `Running`. |
| `sequence_mem [a, b, ...]` | `usize` | Resumes at the child that returned `Running`; resets to 0 on `Success` or `Failure`. |
| `sequence_threshold(k, [...])` | None | Succeeds once `k` children return `Success`; fails early if `k` becomes unreachable; panics at construction if `k == 0` or `k > len`. |
| `fallback [a, b, ...]` (`selector`) | None | Runs children from index 0; stops on first `Success` or `Running`. |
| `fallback_mem [a, b, ...]` | `usize` | Resumes at the child that returned `Running`; resets to 0 on `Success` or `Failure`. |
| `random_fallback(rng, [...])` | `Rng` | Permutes child indices with caller-supplied `FnMut(usize) -> usize` (Fisher-Yates on the stack) and runs `fallback`. |
| `decision(pred, ok, err)` | None | Runs `ok` when `pred(&bb)` is true, otherwise `err`. |
| `guard(pred, child)` | None | Runs `child` when `pred(&bb)` is true; skips `child` and returns `Success` when false. |
| `switch(key_fn, { pat => node, ... }, default)` | None | Matches `key_fn(&bb)` against Rust patterns and runs the matching arm or `default`. |

```rust
use xform::bt::BtStatus;
use xform::bt;

#[derive(Clone, Copy)]
enum Mode { Patrol, Charge, Idle }

struct Bot { mode: Mode, battery: u8 }

let router = bt!(Bot {
    switch(
        |b| b.mode,
        {
            Mode::Patrol => condition(|b| b.battery > 20),
            Mode::Charge => action(|b| { b.battery = 100; BtStatus::Success }),
        },
        action(|_| BtStatus::Success),
    )
});
```

## Decorators, Retries, and Loops

| Decorator | Feature / State | Semantics |
|---|---|---|
| `invert(child)` | None | Swaps `Success` and `Failure`; preserves `Running`. |
| `force_success(child)` | None | Maps `Failure` to `Success`; preserves `Running`. |
| `force_failure(child)` | None | Maps `Success` to `Failure`; preserves `Running`. |
| `run_once(child)` | `Option<BtStatus>` | Caches the first non-`Running` result and returns it on all later ticks without re-running `child`. |
| `cooldown(dur, child)` | `std`, `(Duration, Option<Instant>)` | Returns `Failure` while elapsed time since last `Success` is below `dur`. Uses Tokio's clock under `tokio` so `tokio::time::pause()` works deterministically. |
| `retry(n, child)` | None | Re-runs `child` up to `n` times within one tick on `Failure`; breaks on `Success` or `Running`. |
| `retry_ticks(n, child)` | `usize` | Across ticks, returns `Running` on `Failure` for `n - 1` attempts before returning `Failure` and resetting; `Running` does not consume an attempt. |
| `retry_until_success(child)` | None | Loops `child` until `Success` (breaks on `Running`). |
| `retry_until_failure(child)` | None | Loops `child` until `Failure` (breaks on `Running`). |
| `repeat_n(n, child)` | None | Runs `child` up to `n` times while it returns `Success`. |
| `repeat_while(pred, child)` | None | Loops `child` while `pred(&bb)` is true and `child` returns `Success`. |
| `repeat_until(pred, child)` | None | Loops `child` until `pred(&bb)` is true while `child` returns `Success`. |
| `do_while(child, pred)` | None | Runs `child` once, then repeats while `child` returns `Success` and `pred(&bb)` is true. |

## Tokio Timers and Concurrent Composites

With `features = ["bt", "tokio"]`, four async nodes handle timing and concurrency under `#![forbid(unsafe_code)]`:

| Node | Requirement | Semantics |
|---|---|---|
| `delay_async(dur, child)` | `tokio` | Awaits `tokio::time::sleep(dur)`, then ticks `child`. |
| `timeout(dur, child)` | `tokio`, `B: Clone` | Clones a pre-branch snapshot, runs `child` under `tokio::time::timeout`, and returns `Tick::fail(snapshot)` if the deadline elapses — rolling back any partial mutations made before suspension. |
| `parallel_race([a, b, ...])` | `tokio`, `B: Clone` | Clones `B` per branch, races branches concurrently with `tokio::select!`, immediately drops losing futures on first completion, and returns the winning `Tick<B>`. |
| `parallel_join(k, split, merge, a, b)` | `tokio` | Splits `B -> (B1, B2)`, runs sub-transducers `a` and `b` concurrently via `tokio::join!` with zero locks, merges `(B1, B2) -> B`, and computes threshold status for `k` (`1` or `2`). |

```rust
use std::time::Duration;
use xform::bt::BtStatus;
use xform::bt;

#[derive(Clone)]
struct Sensors { range: u32 }
#[derive(Clone)]
struct Motors { rpm: u32 }
#[derive(Clone)]
struct Robot { sensors: Sensors, motors: Motors }

let sync_io = bt!(Robot {
    ["bounded"] timeout(
        Duration::from_millis(50),
        ["io"] parallel_join(
            2,
            |r| (r.sensors, r.motors),
            |sensors, motors| Robot { sensors, motors },
            bt!(Sensors { action(|s| { s.range = 42; BtStatus::Success }) }),
            bt!(Motors  { action(|m| { m.rpm = 1200; BtStatus::Success }) }),
        ),
    )
});
```

When driving an async tree containing `retry_until_success` or `delay_async` through `run_channel`, firing the `CancellationToken` preempts the in-flight future immediately and returns `StopReason::Cancelled`.

## Reusable Subtrees and `xform!` Splicing

`define_btree!` declares named factory functions (`fn` / `async fn`) and nominal structs (`struct` / `async struct`), matching `define_transducer!`:

```rust
use xform::bt::BtStatus;
use xform::{Describe, SyncTransducer, bt, define_btree, xform};

struct Frame { valid: bool, battery: u8, armed: bool }

define_btree! {
    pub fn arm_if_charged(min: u8): Frame {
        ["arm_seq"] sequence [
            ["power"] condition(move |f| f.battery >= min),
            ["arm"]   action(|f| { f.armed = true; BtStatus::Success }),
        ]
    }
}

let pipeline = xform!(Frame {
    ["valid"]   filter(|f| f.valid) =>
    ["mission"] pipe(arm_if_charged(20)) =>
});

println!("{}", pipeline.describe().to_tree_string());
println!("{}", pipeline.describe().to_mermaid());
```

Calling `describe().to_mermaid()` renders `pipe` and every BT composite as nested Mermaid subgraphs with parameterized details (`k = 2`, `n = 3`, `cooldown = 200ms`, `timeout = 50ms`, `delay = 10ms`). Under `feature = "tracing"`, explicitly `["labeled"]` nodes emit `tracing::trace!` on entry and fallible leaves (`try_action`, `try_action_async`) emit `tracing::debug!` on error.
