# Behavior Tree Compiler (`xform::bt`)

`bt!` and `define_btree!` compile hierarchical behavior trees over a typed blackboard `B` into flat `Fused<Ops, State>` state machines implementing `SyncTransducer`, `AsyncTransducer`, and `Describe`. The compiler lives entirely under `src/bt.rs` and `src/bt/*.rs` (gated on `feature = "bt"`), reusing `__xform_nested_ty!`, `__xform_slot!`, `__xform_define!`, `__xform_describe!`, `Fused`, and `RevInto` without adding any code to `src/macros/`.

## Compilation Pipeline

Unlike `xform!` (which lowers a linear `=>` chain), `bt!` compiles an arbitrary nested tree. `__bt_frontend!` walks the tree in pre-order using an explicit macro frame stack, assigning each closure and stateful node a deterministic tuple path in `Fused.ops` and `Fused.state` while detecting whether the tree is `sync_and_async` or `async_only`.

```mermaid
flowchart TD
    A["bt! / define_btree!"] --> B["frontend.rs: @walk (64-slot generic pool + leaves)"]
    B --> C["nodes.rs: __bt_nodes! (composites, decorators, switch, parallel_*)"]
    C --> B
    B -->|leaf done| D["frontend.rs: @pop (frame stack unwind)"]
    D -->|more siblings| B
    D -->|root complete| E["bt.rs: @emit (__Bt struct + BtBuilder chain)"]
    E --> F["codegen.rs: __bt_codegen! (@eval sync / @eval async)"]
    F --> G["tokio_ops.rs: __bt_codegen_tokio! (delay, timeout, race, join)"]
    E --> H["describe.rs: __bt_describe! (recursive StageDescriptor tree)"]
```

## Module Map

| File | Macro(s) / Types | Role |
|---|---|---|
| `src/bt.rs` | `bt!`, `__bt_internal!` | Public entry macro, `__Bt` struct, `SyncTransducer`/`AsyncTransducer`/`Describe` impl shells, `@build` chain |
| `src/bt/types.rs` | `BtStatus`, `Tick<B>` | Three-state status enum, owned blackboard tick wrapper, `From<(B, BtStatus)>` |
| `src/bt/builder.rs` | `BtBuilder`, `BtKeyDispatch`, `BtSwitch`, `make_bt_*` | Left-to-right closure type-inference witness builder and `switch` key dispatcher |
| `src/bt/frontend.rs` | `__bt_frontend!` | 64-slot generic parameter pool, leaf lowering, and frame stack (`@pop`) |
| `src/bt/nodes.rs` | `__bt_nodes!` | Non-leaf lowering: decorators, loops, retries, `sequence*`, `fallback*`, `switch`, `delay_async`, `timeout`, `parallel_*` |
| `src/bt/codegen.rs` | `__bt_codegen!` | Recursive `@eval sync` and `@eval async` tree evaluator |
| `src/bt/tokio_ops.rs` | `bt_sleep`, `bt_timeout`, `bt_tick_async`, `bt_race_2`, `BtParallelJoin`, `__bt_codegen_tokio!` | `#[cfg(feature = "tokio")]` runtime helpers and async codegen |
| `src/bt/describe.rs` | `__bt_describe!` | Recursive `StageDescriptor` tree builder and parameter detail formatters (`k =`, `n =`, `cooldown =`, `delay =`, `timeout =`) |
| `src/bt/define.rs` | `define_btree!`, `__bt_define!` | Named `fn`/`async fn` factories and nominal `struct`/`async struct` wrappers |

## Canonical Tree IR

The frontend emits five canonical IR node shapes consumed by `__bt_codegen!` and `__bt_describe!`:

| IR Form | Used By | Fields |
|---|---|---|
| `{leaf $l $s $dk $od $sd $op}` | `condition`, `action`, `try_action`, `action_async`, `try_action_async`, `sub`, `sub_async` | label, operator name, `StageKind`, ops/state paths, op tag |
| `{unary $l $s $op $dt $od $sd $child}` | `invert`, `force_*`, `guard`, `run_once`, `cooldown`, `retry*`, `repeat*`, `do_while`, `delay_async`, `timeout` | label, name, op tag, detail tag, ops/state paths, child IR |
| `{list $l $s $op $dt $od $sd [$child...]}` | `sequence`, `fallback`, `sequence_mem`, `fallback_mem`, `sequence_threshold`, `random_fallback`, `decision` | label, name, op tag, detail tag, ops/state paths, children IR |
| `{switch $l $s $od [$arm...] $def}` | `switch` | label, name, `BtSwitch` ops path, arm IRs, default IR |
| `{race $l $s [$od...]}` | `parallel_race` | label, name, list of isolated branch ops paths |
| `{pjoin $l $s $od}` | `parallel_join` | label, name, `BtParallelJoin` ops path |

Because every slot path (`$od`, `$sd`) is stamped in pre-order as the frontend accumulates `BtBuilder` calls, `BtBuilder::finish` reverses both tuples via `RevInto` so `__xform_slot!(self.0.ops, $od)` indexes the exact closure or state slot in O(1) tuple projection.

## Key Design Invariants

### Sync Borrow vs. Async Move Leaf Contracts

Synchronous leaves borrow the blackboard in place (`FnMut(&B) -> bool`, `FnMut(&mut B) -> BtStatus`), so even inside `__tick_async` their borrows terminate before any `.await` point. Asynchronous leaves take ownership of `B` (`FnMut(B) -> Fut + Send` where `Fut: Future<Output = Out> + Send`, `Out: Into<Tick<B>>`) because `AsyncFnMut::CallRefFuture<'_>: Send` is unstable on `rustc 1.100.1` (`E0658: async_fn_traits`). Taking `B` by value keeps async trees unboxed, `Send`, and `#![forbid(unsafe_code)]`.

### Hiding Intermediate Types (`BtSwitch` and `BtParallelJoin`)

The generated `impl<__Bb, __Err, __F0, ...> __Bt<...>` cannot mention concrete pattern types for `switch` or intermediate split types `(B1, B2)` for `parallel_join`. Both nodes erase those intermediate types behind a hidden trait stored in a single `ops` slot:

- `switch` packs `(key_fn, |__key| @match_idx ...)` into `BtSwitch<K, KF, M>` at the `BtBuilder::switch_fn` call site, where `K` is inferred from `key_fn`. `__Bt` bounds the slot on `BtKeyDispatch<__Bb>` and dispatches on the returned `usize` arm index (`usize::MAX` for default).
- `parallel_join` packs `(k, split, merge, a, b)` into `BtParallelJoin<B1, B2, S, M, A, Br>` at `BtBuilder::parallel_join`, where `B1` and `B2` are inferred from `split`. `__Bt` bounds the slot on `BtParallelJoinDispatch<__Bb, __Err>`. Inside `BtParallelJoin::run_join`, `&mut self.a` and `&mut self.b` are disjoint struct fields, so `tokio::join!(bt_tick_async(&mut self.a, b1), bt_tick_async(&mut self.b, b2))` runs concurrently with zero locks.

### Disjoint Field Borrows in `parallel_race`

Two concurrent branches inside `tokio::select!` cannot both borrow `&mut self` from the outer `__Bt`. Instead, `@race_collect` in `src/bt/nodes.rs` compiles each inline branch into an isolated inner `__bt_internal!(@entry_async ($bb_ty), ($err_ty), $branch)` and stores each branch in its own `self.0.ops` slot via `BtBuilder::sub_async`. Because `__xform_slot!(self.0.ops, $od)` expands to direct tuple field projections (`self.0.ops.0`, `self.0.ops.1.0`, ...), Rust permits simultaneous `&mut` borrows of every branch slot. `__bt_codegen_tokio!` chains them with `bt_race_2` (biased `tokio::select!`) so losing futures drop immediately when the fastest branch finishes.

### Snapshot Rollback and Error Propagation in `timeout`

`timeout(dur, child)` adds `__Bb: Clone` to the async bounds, clones `__snapshot = Clone::clone(&$bb)`, moves `$bb` into `__inner_bb`, and evaluates `$child` inside `bt_timeout(dur, async { ... Ok((__st, __inner_bb)) })`. Three outcomes follow:

- `Some(Ok((st, new_bb)))`: rebinds `$bb = new_bb` and yields `st`.
- `Some(Err(err))`: propagates `return Err(err)` from `try_action` / `try_action_async` without waiting for the deadline.
- `None`: drops the cancelled future (and any partial mutations inside `__inner_bb`), restores `$bb = __snapshot`, and yields `BtStatus::Failure`.

### Runtime Helpers for `#![no_implicit_prelude]` Hygiene

All Tokio primitives (`tokio::time::sleep`, `tokio::time::timeout`, `tokio::select!`, `tokio::join!`) live inside `src/bt/tokio_ops.rs` rather than expanding inside user crates. Downstream callers do not need `tokio` in their own `Cargo.toml` or prelude items in scope.

### Exact Error Equality on `sub` / `sub_async`

`Infallible` (`!`) does not implement `Into<E>` for arbitrary user error types `E`. Matching `xform!`'s `pipe(sub)`, `sub` and `sub_async` enforce `Err = __Err` directly.

## Adding a Behavior Tree Node

1. If the node needs a new closure witness or state slot, add a builder method on `BtBuilder` in `src/bt/builder.rs` (gating `std` or `tokio` methods with `#[cfg(feature = ...)]`).
2. Add the frontend lowering arm in `src/bt/frontend.rs` (leaves) or `src/bt/nodes.rs` (composites/decorators). Flip `$m` to `async_only` if the node awaits, and append any extra `__Bb` bounds (such as `__Bb: ::core::clone::Clone,`) to `$ab`.
3. Add the evaluator arm in `src/bt/codegen.rs` (or `src/bt/tokio_ops.rs` for Tokio-gated nodes). Scope any `&mut self.0.ops` or `&mut self.0.state` borrow inside `{ ... }` before `.await`.
4. Add any parameter detail formatter or custom IR node arm in `src/bt/describe.rs`, using root-qualified paths (`::core::...`).
5. Add unit tests under `tests/bt/`, including a `#![no_implicit_prelude]` check in `tests/bt/hygiene.rs`, and run the full `cargo fmt`, `no_std`, `clippy`, `rustdoc`, and `cargo test --all-features` verification suite.
