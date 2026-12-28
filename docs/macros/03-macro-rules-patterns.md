# Rust `macro_rules!` Patterns

## Mixed-site hygiene and caller-scoped identifiers

Rust `macro_rules!` applies **mixed-site hygiene** to local bindings. An identifier created inside macro `A` has a different `SyntaxContext` from an identifier with the same spelling created inside macro `B`, so they do not refer to the same variable.

Pass caller identifiers as `:ident` or `:lifetime` arguments into helper macros instead of storing free variable names inside lookup tables:

```rust
let $val = $crate::__xform_op_eval!($self, $val, $od, $sd, $op $args);
```

Because `$self:ident` and `$val:ident` carry the caller's `SyntaxContext`, `__xform_op_eval!` accesses `$self.0.ops`, mutates `$self.0.state`, and moves or borrows `$val` cleanly across crate boundaries.

Every generated path in `src/macros/` is fully qualified from root (`::core::option::Option::Some`, `::core::result::Result::Ok`, `::core::iter::IntoIterator::into_iter`, `::core::matches!`, `$crate::__private::Vec`). This keeps `xform!` and `define_transducer!` working inside `#![no_implicit_prelude]` modules and `#![no_std]` crates.

## Follow-set and delimiter rules

- Parenthesize `:ty` fragments before `:tt`. Rust only allows `{`, `[`, `=>`, `,`, `>`, `=`, `:`, `;`, `|`, `as`, or `where` after `$t:ty`. Passing `($cur_ty:ty)` instead of bare `$cur_ty:ty` avoids follow-set errors before `$pool:tt`.
- Use `{ ... }` braces on continuation-passing (CPS) macro invocations. Macros that expand to items (such as `define_transducer!`) require every intermediate macro call along the chain to use `{ ... }` delimiters or a trailing semicolon. Writing `$crate::$cb! { ... }` works in both item and expression contexts.
- Accept optional trailing commas on optional `:ty` slot accumulators. When `@analyze` appends `[$($ops_acc,)* $($new_op_ty)?]` for an operator without an `ops` slot (`flatten`, `take`, `enumerate`, `dedup`), the expansion leaves a trailing comma (`[__F0,]`). Matching `[$($ops_acc:ty),* $(,)?]` absorbs it cleanly on the next step.

## Zero-recursion repetitions and `recursion_limit` budgeting

A library crate cannot raise a downstream crate's `#![recursion_limit]`, which defaults to 128. The compiler minimizes sequential macro depth with five techniques:

1. `$()=>*` stage parsing: Rust accepts `=>` (`FatArrow`) as a repetition separator, and `$([$lbl:literal])?` starts with `[`, which is disjoint from `$op:ident`. `@parse` splits the entire pipeline body in 1 macro step instead of recursing per stage.
2. Fused normalization: `@normalize` canonicalizes aliases, detects `async_only`, and detects `pipe` stages in a single pass.
3. `no_pipe` fast-path: pipelines without `pipe` or `pipe_async` skip `@split_pipes` in 0 steps.
4. `$()*` repetitions over pre-stamped IR: `__xform_describe!(@emit_stages ...)` and `__xform_push!(@next_deadline ...)` expand all stages in 1 step because each stage already carries its `(slots $od $sd)` and `(meta ...)`.
5. 4-way unrolled tuple helpers: `__xform_nested_ty!` and `__xform_slot!` peel 4 elements per recursive call (`($a, $b, $c, $d, $($tail)*)` and `$base.1.1.1.1`), cutting tuple-type and field-indexing depth by 4×.

`@analyze` also reserves a 64-stage generic parameter pool (`__F0..__F63`, `__T0..__T63`, `__U0..__U63`) so closures and intermediate types never collide. Exceeding 64 closure stages in one segment hits a dedicated `compile_error!` directing the user to split with `pipe(...)` or `.then(...)`.

## `Send` future hygiene across `.await`

`AsyncTransducer::push_async` and `flush_async` return `impl Future<...> + Send`. Any local variable or mutable borrow still live across a downstream `.await` enters the future state machine, which can cause conflicting `&mut self` borrows or fail the `Send` bound.

Scope temporary borrows of `self.0.state` and `self.0.ops` inside an inner `{ ... }` block that ends before recursing into downstream stages:

```rust
// Drop `&mut self.0.state` before downstream stages can `.await`.
let __exhausted = {
    let __rem = &mut ($crate::__xform_slot!($self.0.state, $sd));
    if *__rem == 0 {
        $flow = $crate::StepFlow::SourceDone;
        break $lbl;
    }
    *__rem -= 1;
    *__rem == 0
};
'__take_sub: {
    $crate::__xform_push!(@step $self, $val, '__take_sub, $flow, $sink, $($rest)*);
}
```

Async operators bind the future inside `{ let __fut = (slot)($val); __fut }.await` for the same reason: the mutable borrow of `self.0.ops` ends before `.await` suspends.

## Compiler diagnostics and submodule visibility

`@build_chain` expands to `FusedBuilder::new().map(f0).filter(f1)...`, type-checking each closure sequentially against the previous stage's concrete output type (`Cur`) and error type (`Err`). Type mismatches point directly at the offending closure parameter span in user code. Keeping `__Xform`, the `SyncTransducer` impl shell, and `make_sync(..., __Xform::new)` inside `__xform_internal!` in `src/macros.rs` keeps `rustc` macro backtraces concise and keeps `tests/compile_fail/*.stderr` snapshots stable.

All internal macro submodules (`frontend`, `analyze`, `ops_meta`, `ops_eval`, `push`, `async_impl`, `pull`, `describe`, `define`) are private modules under `src/macros.rs`, while their internal macros carry `#[doc(hidden)] #[macro_export]`. Rust hoists `#[macro_export]` macros to the crate root (`$crate::__xform_*!`), so downstream crates can expand `xform!` while internal helpers stay hidden from rustdoc.
