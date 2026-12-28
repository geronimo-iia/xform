# Codegen Engines and Introspection

Four backend modules lower the pre-stamped stage IR into `SyncTransducer`, `AsyncTransducer`, pull iterators, and `Describe`.

## Shared per-item evaluator (`src/macros/ops_eval.rs`)

`__xform_op_eval!` holds each operator's per-item runtime logic in one place. Given caller-scoped `$self`, `$val`, and pre-stamped `($od, $sd)` slot paths, it returns the value required by the operator's step kind:

```rust
($self:ident, $val:ident, $od:tt, $sd:tt, map($f:expr)) => {
    ($crate::__xform_slot!($self.0.ops, $od))($val)
};

($self:ident, $val:ident, $od:tt, $sd:tt, filter($f:expr)) => {{
    let __keep = ($crate::__xform_slot!($self.0.ops, $od))(&$val);
    if __keep {
        ::core::option::Option::Some($val)
    } else {
        ::core::option::Option::None
    }
}};

($self:ident, $val:ident, $od:tt, $sd:tt, try_map($f:expr)) => {
    match ($crate::__xform_slot!($self.0.ops, $od))($val) {
        ::core::result::Result::Ok(__ok) => {
            ::core::result::Result::Ok(::core::option::Option::Some(__ok))
        }
        ::core::result::Result::Err(__err) => ::core::result::Result::Err(__err),
    }
};
```

Sync push, async push, and pull iterators all call `__xform_op_eval!`, so operator behavior stays identical across every driver.

## Unified sync and async push engine (`src/macros/push.rs`)

`__xform_push!` generates the method bodies for both `SyncTransducer` (`push_sync`, `flush_sync`) and `AsyncTransducer` (`push_async`, `flush_async`, `__push_sink_async`, `__flush_sink_async`, `next_deadline`, `poll_timeout_async`, `__poll_timeout_sink_async`).

None of the 19 synchronous operators contain `.await`. The only syntactic difference between `push_sync` and `push_async` is how the terminal base case delivers an item to the sink. `__xform_push!(@step ...)` parameterizes that base case with a `$sink:tt` token:

- `(sync_sink $sink)` calls `($sink)($val)?` synchronously.
- `(closure_sink $sink)` awaits `{ let __fut = ($sink)($val); __fut }.await?`.
- `(trait_sink $sink)` awaits `$crate::__private::AsyncSink::emit($sink, $val).await?`.

In `sync_and_async` mode, `push_sync` passes `(sync_sink __on_item)`, producing a body with zero `.await` expressions. In `push_async` and `__push_sink_async`, the same macro expands inside `async move { ... }`, where `*_async` stages and the async sink `.await` naturally.

Each pushed item enters `'__item: { ... }`. Dropping stages (`opt`, `absorb`) execute `break $lbl;`. `flat_map` and `flatten` introduce an inner `'__sub_item: { ... }` loop so dropping one expanded sub-item continues to the next sub-item while `SinkClosed` or `SourceDone` propagates out via `$flow` and breaks the outer `$lbl`.

`@flush` walks stages upstream-to-downstream. When a buffering stage (`flush_opt_vec`, `flush_timeout_vec`, `flush_opt_val`) yields a remainder, it feeds that remainder through `@step` into all downstream stages before flushing downstream buffers. Non-flushing stages hit a single wildcard arm `$_passthrough:tt`.

`@next_deadline` scans all stages in one non-recursive `$()*` repetition, computing the minimum active `Instant` across `deadline` stages and expanding to nothing for `no_timer` stages. `@poll_timeout` flushes expired `chunk_timeout` stages upstream-to-downstream through `@step` and skips all other stages via one wildcard arm.

## Pull iterator engine (`src/macros/pull.rs`)

`SyncTransducer::into_iter_sync` (via `__into_try_iter_sync`) drives the pipeline lazily inside `core::iter::from_fn(move || { ... })` with three passes over the stage IR:

1. `@resume` checks active `flat_map` and `flatten` sub-iterators **deepest-first** (post-order recursion) before pulling a new upstream item. This preserves exact ordering parity with push execution when multiple `flat_map` stages are nested. One `fan_out` arm handles both `flat_map` and `flatten`; one wildcard arm skips every other stage.
2. `@step` mirrors the seven step kinds of `__xform_push!`, calls `__xform_op_eval!`, and returns `Option<Result<Out, Err>>`. `Some(Ok(val))` yields an output item. `None` tells the loop to keep pulling. `Some(Err(err))` sets `__done = true` and yields the error once so subsequent `.next()` calls return `None`. `take` and `take_while` set `$cut = true`, which marks `__source_done = true` and clears active upstream `fan_out` sub-iterators before flushing.
3. `@flush` runs once `__source_done` is true. It flushes the earliest un-flushed buffering stage (`chunk` or `reduce`) one step at a time, sets `$progressed = true`, and passes the remainder to `@step`. Returning to the outer loop lets `@resume` drain any downstream `flat_map` expansion before the next buffering stage flushes.

## Introspection and named definitions (`describe.rs`, `define.rs`)

Because every stage IR node carries `(meta $l $s $dk $dt)` and `(slots $od $sd)`, `__xform_describe!(@emit_stages ...)` builds `Vec<StageDescriptor>` in a single non-recursive `$()*` repetition. `@detail` formats runtime values (`n = {}` for `take`, `skip`, `chunk`, and `batch`; `n = {}, timeout = {:?}` for `chunk_timeout`) from the pre-stamped `ops` or `state` slot. `@trace_stage` emits `trace_stage_enter(label, op)` only for labeled stages and expands to empty tokens for unlabeled stages. `@trace_error` fires in the `Err(__err)` branch of `try_opt` in both `__xform_push!` and `__xform_pull!`, covering every fallible sync and async operator.

`define_transducer!` (`src/macros/define.rs`) generates reusable `fn`/`async fn` factories and nominal `struct`/`async struct` wrappers. Non-`async` definitions pass their body through `__xform_frontend!(@parse ...)` to auto-detect `sync_and_async` versus `async_only`, then emit `SyncTransducer`, `AsyncTransducer`, and `Describe` trait forwarders around a private `__Named<__T>` (for `fn`) or the user's `$name<__T>` (for `struct`) that stamps `PipelineDescriptor.name`.
