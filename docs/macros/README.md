# xform Macro Compiler

`xform!` and `define_transducer!` compile declarative pipeline syntax into flat, zero-allocation state machines using pure `macro_rules!`. The compiler runs under `#![no_std]` + `alloc`, `#![forbid(unsafe_code)]`, and `#![no_implicit_prelude]` with zero procedural-macro dependencies.

## Documents

1. [Architecture and stage IR](01-architecture-and-stage-ir.md) — compilation passes, canonical IR node, execution taxonomy, operator table, and `Fused` storage layout.
2. [Codegen engines and introspection](02-codegen-engines.md) — shared per-item evaluation, unified sync/async push engine, pull iterator engine, `Describe`, and `define_transducer!`.
3. [Rust `macro_rules!` patterns](03-macro-rules-patterns.md) — mixed-site hygiene, follow-set and delimiter rules, zero-recursion repetitions, recursion-limit budgeting, `Send` borrow scoping, and `trybuild` diagnostics.
4. [Adding an operator](04-adding-an-operator.md) — step-by-step walkthrough with `dedup_by` and the verification suite.
5. [Behavior tree compiler](05-behavior-tree-compiler.md) — stack-based pre-order Tree IR, `BtSwitch`/`BtParallelJoin` type erasure, disjoint `parallel_race` borrows, and snapshot `timeout`.
6. [External behavior tree DSL VM](06-bt-dsl-vm.md) — `ParamValue` deserializer, flat pre-order bytecode layout, iterative stack VM, and disjoint `parallel_race` slice splitting.

## Compiler pipeline

```mermaid
flowchart TD
    A["xform! / define_transducer!"] --> B["frontend.rs: @parse ($()=>*)"]
    B --> C["frontend.rs: @normalize (aliases + mode + pipe flag)"]
    C -->|has_pipe| D["frontend.rs: @split_pipes (Then / Piped segments)"]
    C -->|no_pipe fast-path| E["analyze.rs: @entry / @step (64-stage generic pool)"]
    D --> E
    E <--> F["ops_meta.rs: __xform_op_meta! (types, bounds, slots, IR tags)"]
    E --> G["macros.rs: @emit_segment (__Xform + FusedBuilder)"]
    G --> H["push.rs: __xform_push! (Sync & Async push/flush/timeout)"]
    G --> I["pull.rs: __xform_pull! (Iterator step/resume/flush)"]
    G --> J["describe.rs: __xform_describe! (Describe + tracing)"]
    H --> K["ops_eval.rs: __xform_op_eval! (shared per-item expressions)"]
    I --> K
```

## Module map

| File | Macro(s) | Role |
|---|---|---|
| `src/macros.rs` | `xform!`, `__xform_internal!`, `__xform_nested_ty!`, `__xform_slot!` | Public entry macro, 4-way unrolled tuple/slot helpers, `__Xform` + `SyncTransducer` impl shell, 2-arm `@build_chain` |
| `src/macros/define.rs` | `define_transducer!`, `__xform_define!` | Named `fn`/`async fn` factories and nominal `struct`/`async struct` wrappers |
| `src/macros/frontend.rs` | `__xform_frontend!` | `$()=>*` parser, single-pass normalizer/mode detector, `pipe`/`pipe_async` segment splitter |
| `src/macros/analyze.rs` | `__xform_analyze!` | 64-stage generic parameter pool and stage IR stamper |
| `src/macros/ops_meta.rs` | `__xform_op_meta!` | Metadata table for all 23 canonical segment operators |
| `src/macros/ops_eval.rs` | `__xform_op_eval!` | Shared per-item expression evaluator for sync push, async push, and pull |
| `src/macros/push.rs` | `__xform_push!` | Unified push, flush, deadline, and timeout engine for sync and async |
| `src/macros/async_impl.rs` | `__xform_async_impl!` | `AsyncTransducer` trait implementation shell |
| `src/macros/pull.rs` | `__xform_pull!` | Pull iterator (`into_iter_sync`) step, depth-first resume, and cascading flush engine |
| `src/macros/describe.rs` | `__xform_describe!` | Zero-recursion `Describe` emitter and tracing hooks |
