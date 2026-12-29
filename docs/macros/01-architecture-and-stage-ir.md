# Architecture and Stage IR

`xform` lowers pipeline syntax once into a **pre-stamped stage IR** containing each stage's types, trait bounds, tuple storage paths, and execution tags. All backend code generators consume that IR generically instead of matching operator names individually.

## Compilation passes

A pipeline invocation runs through five passes:

1. Parse (`__xform_frontend!(@parse ...)`) splits `=>`-separated stages and optional `["label"]` annotations in a single non-recursive `$()=>*` repetition. Invalid syntax emits `compile_error!`.
2. Normalize (`__xform_frontend!(@normalize ...)`) walks the parsed stages once. It validates operator names and arities, rewrites aliases (`tap` → `inspect`, `and_then` → `try_map`, `fold` → `reduce`, `pipe_async` → `pipe`) while keeping the surface literal for `Describe` and `tracing`, switches mode from `sync_and_async` to `async_only` on any async stage (`map_async`, `and_then_async`, `filter_map_async`, `try_filter_map_async`, `chunk_timeout`, `pipe_async`), and sets `has_pipe` when `pipe` or `pipe_async` appears.
3. Split pipes (`__xform_frontend!(@split_pipes ...)`) runs only when `has_pipe` is set. Pipelines with `no_pipe` skip this pass in 0 steps and compile into a single flat `__Xform` struct. Pipelines with `has_pipe` group non-pipe runs into fused segments and join them with `Piped` and `Then` via `chain_sub_*` and `chain_next_*`.
4. Analyze (`__xform_analyze!` + `__xform_op_meta!`) threads `$cur_ty` from `__In` left to right. It draws fresh generic parameters `(__F_i, __T_i, __U_i)` from a 64-stage pool, collects sync and async `where` bounds, records each stage's `ops` and `state` tuple offsets, and stamps each stage into a stage IR node.
5. Emit (`__xform_internal!(@emit_segment ...)`) generates a local anonymous `struct __Xform<__In, __Err, __Ops, __State>`. It implements `SyncTransducer` (when `sync_and_async`), `AsyncTransducer`, and `Describe`, then constructs the value through `FusedBuilder` so closures receive concrete left-to-right inferred parameter types.

## Canonical stage IR node

`@analyze` lowers every stage in a fused segment into one self-contained token tree:

```rust
[
    (meta ($($label)?) $surface_name $describe_kind $detail_kind)
    (slots [$($od)*] [$($sd)*])
    (kind $step_kind $flush_kind $timer_kind)
    (op $canonical_op ($($args)*))
]
```

- `meta` holds introspection and tracing data: `()` or `("name")` for the label, the user-written `$surface_name` literal (such as `"tap"` or `"fold"`), the `StageKind` variant, and the detail formatter (`none`, `state_n`, `ops_n`, or `timeout`).
- `slots` holds pre-computed unary paths into `self.0.ops` (`[o o ...]`) and `self.0.state` (`[s s ...]`). Because offsets are stamped once during analysis, downstream passes never recompute slot indices and skip irrelevant stages with a single wildcard arm `$_passthrough:tt`.
- `kind` carries three orthogonal execution tags: `$step_kind`, `$flush_kind`, and `$timer_kind`.
- `op` holds the canonical operator name and argument tuple for `__xform_op_eval!` and `FusedBuilder::$op(...)`.

## Execution taxonomy

UI classification (`describe::StageKind`) does not match execution control flow. `map` and `filter` both belong to `StageKind::Stateless`, yet `map` always emits one item while `filter` drops items. `chunk`, `batch`, and `chunk_timeout` all belong to `StageKind::Windowing`, yet each flushes differently.

The IR separates execution into three independent tags:

- Step kind (`$step_kind`) selects per-item control flow in `__xform_push!` and `__xform_pull!`:
  - `total` (`@eval` returns `Next`): always emits one item (`map`, `inspect`, `enumerate`, `scan`, `map_async`).
  - `opt` (`@eval` returns `Option<Next>`): continues on `Some(v)`, drops on `None` (`filter`, `filter_map`, `skip`, `skip_while`, `dedup`, `chunk`, `batch`, `chunk_timeout`, `filter_map_async`).
  - `try_opt` (`@eval` returns `Result<Option<Next>, Err>`): continues on `Ok(Some(v))`, drops on `Ok(None)`, traces and short-circuits on `Err(e)` (`try_map`, `try_filter`, `and_then_async`, `try_filter_map_async`).
  - `absorb` (`@eval` returns `()`): mutates state and stops without emitting (`reduce`).
  - `fan_out` (`@eval` returns `IntoIter`): expands one item into zero or more downstream items (`flat_map`, `flatten`).
  - `take` (dedicated slicer): decrements its counter, emits downstream, and signals `SourceDone` immediately after the Nth item.
  - `take_while` (dedicated slicer): evaluates its predicate and latches `false` + `SourceDone` before emitting when the predicate fails.
- Flush kind (`$flush_kind`) selects end-of-stream behavior: `flush_opt_vec` takes `Option<Vec<T>>` and emits if non-empty (`chunk`), `flush_timeout_vec` also clears the deadline (`chunk_timeout`), `flush_opt_val` takes `Option<Acc>` and emits if `Some` (`reduce`), `flush_clear_vec` clears buffered items without emitting (`batch`), and `no_flush` passes through via wildcard (all other 19 operators).
- Timer kind (`$timer_kind`) is `deadline` for `chunk_timeout` (participates in `next_deadline()` and `poll_timeout_async()`) and `no_timer` for all other 22 operators.

## Operator reference

| Surface operator | Canonical op | Mode | Step | Flush | Timer | Describe / detail | `ops` slot | `state` slot |
|---|---|---|---|---|---|---|---|---|
| `map(f)` | `map` | sync | `total` | `no_flush` | `no_timer` | `Stateless` / `none` | `$F` | — |
| `filter(f)` | `filter` | sync | `opt` | `no_flush` | `no_timer` | `Stateless` / `none` | `$F` | — |
| `filter_map(f)` | `filter_map` | sync | `opt` | `no_flush` | `no_timer` | `Stateless` / `none` | `$F` | — |
| `inspect(f)` / `tap(f)` | `inspect` | sync | `total` | `no_flush` | `no_timer` | `Stateless` / `none` | `$F` | — |
| `try_map(f)` / `and_then(f)` | `try_map` | sync | `try_opt` | `no_flush` | `no_timer` | `Fallible` / `none` | `$F` | — |
| `try_filter(f)` | `try_filter` | sync | `try_opt` | `no_flush` | `no_timer` | `Fallible` / `none` | `$F` | — |
| `flat_map(f)` | `flat_map` | sync | `fan_out` | `no_flush` | `no_timer` | `FanOut` / `none` | `$F` | `Option<It::IntoIter>` |
| `flatten()` | `flatten` | sync | `fan_out` | `no_flush` | `no_timer` | `FanOut` / `none` | — | `Option<Cur::IntoIter>` |
| `take(n)` | `take` | sync | `take` | `no_flush` | `no_timer` | `Slicing` / `state_n` | — | `usize` |
| `skip(n)` | `skip` | sync | `opt` | `no_flush` | `no_timer` | `Slicing` / `state_n` | — | `usize` |
| `take_while(f)` | `take_while` | sync | `take_while` | `no_flush` | `no_timer` | `Slicing` / `none` | `$F` | `bool` |
| `skip_while(f)` | `skip_while` | sync | `opt` | `no_flush` | `no_timer` | `Slicing` / `none` | `$F` | `bool` |
| `enumerate()` | `enumerate` | sync | `total` | `no_flush` | `no_timer` | `Stateful` / `none` | — | `usize` |
| `dedup()` | `dedup` | sync | `opt` | `no_flush` | `no_timer` | `Stateful` / `none` | — | `Option<Cur>` |
| `scan(init, f)` | `scan` | sync | `total` | `no_flush` | `no_timer` | `Stateful` / `none` | `$F` | `$T` |
| `reduce(init, f)` / `fold(init, f)` | `reduce` | sync | `absorb` | `flush_opt_val` | `no_timer` | `Reducing` / `none` | `$F` | `Option<$T>` |
| `chunk(n)` | `chunk` | sync | `opt` | `flush_opt_vec` | `no_timer` | `Windowing` / `ops_n` | `usize` | `Option<Vec<Cur>>` |
| `batch(n)` | `batch` | sync | `opt` | `flush_clear_vec` | `no_timer` | `Windowing` / `ops_n` | `usize` | `Vec<Cur>` |
| `chunk_timeout(n, d)` | `chunk_timeout` | async | `opt` | `flush_timeout_vec` | `deadline` | `Windowing` / `timeout` | `usize` | `(Option<Vec<Cur>>, Duration, Option<Instant>)` |
| `map_async(f)` | `map_async` | async | `total` | `no_flush` | `no_timer` | `Async` / `none` | `$F` | — |
| `and_then_async(f)` | `and_then_async` | async | `try_opt` | `no_flush` | `no_timer` | `Async` / `none` | `$F` | — |
| `filter_map_async(f)` | `filter_map_async` | async | `opt` | `no_flush` | `no_timer` | `Async` / `none` | `$F` | — |
| `try_filter_map_async(f)` | `try_filter_map_async` | async | `try_opt` | `no_flush` | `no_timer` | `Async` / `none` | `$F` | — |
| `pipe(sub)` | spliced | inherits | — | — | — | `Piped` | — | — |
| `pipe_async(sub)` | spliced | async | — | — | — | `Piped` | — | — |

## Storage layout and closure inference

Generated pipelines store closures and hoisted stage state in two right-nested heterogeneous lists inside `Fused<Ops, State>`:

```text
Ops   = (F0, (F1, (F2, ())))
State = (S0, (S1, ()))
```

Stateless pipelines with non-capturing closures have `State = ()` and ZST closure types in `Ops`, so `size_of_val(&pipe) == 0`.

Constructing the pipeline via `FusedBuilder::new().map(f0).filter(f1)...` gives `rustc` a concrete `Cur` type at every method call. Users write `|x| x + 1` and `|s| s.len()` without parameter type annotations. `FusedBuilder` accumulates left-nested tuples `((((), F0), F1), F2)` during method chaining, and `FusedBuilder::finish()` reverses them at compile time via `RevInto` into right-nested `(F0, (F1, (F2, ())))` matching `__xform_nested_ty!` and `__xform_slot!`.
