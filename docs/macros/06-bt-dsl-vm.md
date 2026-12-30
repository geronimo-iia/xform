# External Behavior Tree DSL VM (`xform::bt::dsl`)

`xform::bt::dsl` compiles `BtSpec` documents into flat pre-order bytecode arrays (`CompiledSyncBt` and `CompiledAsyncBt`) under `#![no_std]` + `alloc` and `#![forbid(unsafe_code)]`. Both VMs reuse `xform`'s existing `SyncTransducer`, `AsyncTransducer`, `Describe`, and `tokio_ops` primitives without adding runtime dependencies to `bt-dsl`.

## Module Map

| File | Primary Types / Functions | Responsibility |
|---|---|---|
| `src/bt/dsl.rs` | Re-exports | Public facade for `xform::bt::dsl` |
| `src/bt/dsl/param.rs`, `param/de.rs` | `ParamValue`, `ParamError` | `#![no_std]` dynamic value enum and `serde::Deserializer` |
| `src/bt/dsl/ast.rs`, `ast/{scalars,serde_impl}.rs` | `BtSpec`, `BtNodeSpec`, `BtNodeKind`, `DslDuration`, `DslKey` | Format-agnostic serde AST and JSON/YAML entry points |
| `src/bt/dsl/error.rs` | `DslError`, `LimitKind` | Path-annotated validation, registry, and codegen errors |
| `src/bt/dsl/validate.rs`, `validate/cycles.rs` | `CompileLimits`, `BtSpec::validate` | Three-color DFS cycle check and static resource guards |
| `src/bt/dsl/registry.rs`, `registry/{types,build}.rs` | `BtRegistry<B, Err>` | Typed factory tables, optional `clone_fn`, and `parallel_join` codecs |
| `src/bt/dsl/sync_vm.rs`, `sync_vm/{compile,composites,eval,unwind}.rs` | `CompiledSyncBt`, `SyncInstr`, `StateSlot`, `EvalFrame` | Flat pre-order bytecode compiler and iterative sync evaluator |
| `src/bt/dsl/async_vm.rs`, `async_vm/{compile,composites,eval,tokio_nodes}.rs` | `CompiledAsyncBt`, `AsyncInstr` | Inline-sync + boxed-async evaluator and Tokio node lowering |
| `src/bt/dsl/codegen.rs` | `emit_bt_macro_source` | Static `::xform::bt!(...)` source emitter for `build.rs` |

## Self-Contained `ParamValue` Deserializer

Keeping `bt-dsl = ["bt", "serde"]` free of extra crates requires deserializing arbitrary `with` blocks without `erased-serde` or `serde_json`. `ParamValue` stores `Null`, `Bool`, `I64`, `U64`, `F64`, `String`, `Seq`, and `Map` using `alloc` types only.

During `BtSpec` deserialization, `ParamValueVisitor` normalizes non-negative signed integers to `ParamValue::U64` so equivalent JSON and YAML documents compare equal. At compile time, each registered factory calls `ParamValue::deserialize_into::<P>()` through `param/de.rs`, which implements `serde::Deserializer` directly on `&ParamValue` and attaches nested field/index paths (`ParamError::prepend_field`, `prepend_index`) as errors unwind.

## Flat Pre-Order Bytecode Layout

`SyncCompiler` and `AsyncCompiler` walk `BtSpec::root` in pre-order (inlining local `definitions` subtrees while preserving `StageDescriptor` hierarchy) and emit two contiguous heap allocations:

```mermaid
flowchart LR
    subgraph Instrs ["instrs: Box&lt;[SyncInstr / AsyncInstr]&gt;"]
        I0["0: Sequence (subtree_end = 4)"]
        I1["1: Condition (subtree_end = 2)"]
        I2["2: RunOnce (state_idx = 0, subtree_end = 4)"]
        I3["3: Action (subtree_end = 4)"]
    end
    subgraph State ["state: Box&lt;[StateSlot]&gt;"]
        S0["0: Once(None)"]
    end
    subgraph Stack ["stack: Vec&lt;EvalFrame&gt; (pre-sized to tree depth)"]
        F0["EvalFrame::Sequence { next_pc, end_pc }"]
        F1["EvalFrame::RunOnce { state_idx: 0 }"]
    end
    I2 -.-> S0
```

Each instruction stores `subtree_end: u16` (the instruction index immediately past its last descendant) and optional `label: Option<Box<str>>`. Composites skip an entire child subtree in O(1) by jumping to `instrs[child_pc].subtree_end`. Indexed composites (`sequence_mem`, `fallback_mem`, `random_fallback`) also store `child_pcs: Box<[u16]>` so resuming at index `idx` or iterating a Fisher-Yates shuffled permutation (`shuffled_pcs: Box<[u16]>`) needs no linear scan and no per-tick allocation.

Mutable per-node state lives in `state: Box<[StateSlot]>` (`Usize(usize)`, `Once(Option<BtStatus>)`, and `#[cfg(feature = "std")] Cooldown(Option<Instant>)`). Both `instrs` and `state` are indexed by `u16`, bounding maximum instructions at compile time via `to_u16`.

## Iterative Explicit-Stack Evaluation

`CompiledSyncBt::tick_sync` and `CompiledAsyncBt::tick_async` share `VmMode`, `enter_sync_kind`, and `unwind_frame` through the `VmInstrSlot` trait. The evaluator loops over two states:

- `VmMode::Enter(pc)`: executes leaf instructions directly (producing `VmMode::Return(status)`), or pushes an `EvalFrame` onto `self.stack` and advances to `VmMode::Enter(child_pc)`.
- `VmMode::Return(status)`: pops the top `EvalFrame` from `self.stack` and applies decorator/composite transitions (short-circuiting, advancing `next_pc`, updating `StateSlot`, or looping back to `child_pc`). When `stack` is empty, the tick finishes with `Tick::new(bb, status)`.

Because `stack` is pre-allocated to `max_depth` during compilation and cleared at the start of each tick, `CompiledSyncBt` performs zero heap allocations and zero Rust call-stack recursion during `push_sync`, `into_iter_sync`, and `collect_sync`.

## Inline-Sync Fast Path and Async Dispatch

`AsyncInstrKind<B, Err>` wraps all synchronous instructions in `AsyncInstrKind::Sync(SyncInstrKind<B, Err>)`. Inside `CompiledAsyncBt::tick_async`, synchronous instructions run inline via `enter_sync_kind` without constructing or boxing futures. Only asynchronous leaves (`ActionAsync`, `TryActionAsync`, `RegisteredSubAsync`) and Tokio nodes (`DelayAsync`, `Timeout`, `ParallelRace`, `ParallelJoin`) suspend at `.await`.

`tick_async` uses an explicit `-> impl Future<Output = Result<Tick<B>, Err>> + Send` signature rather than `async fn` to break the coinductive `Send` auto-trait cycle caused by recursive `Timeout` and `ParallelRace` sub-trees.

## Disjoint `parallel_race` Slice Splitting

`parallel_race` must race an arbitrary runtime number of branches concurrently under `#![forbid(unsafe_code)]` without mutexes. At compile time, `AsyncCompiler::compile_parallel_race` compiles every branch into an independent `CompiledAsyncBt<B, Err>` stored in `branches: Box<[CompiledAsyncBt<B, Err>]>`.

At tick time, `race_branches` in `src/bt/dsl/async_vm/eval.rs` recursively splits `&mut [CompiledAsyncBt<B, Err>]` with `slice::split_first_mut()`:

```rust,ignore
fn race_branches<'a, B, Err>(
    branches: &'a mut [CompiledAsyncBt<B, Err>],
    bb: B,
    clone_fn: fn(&B) -> B,
) -> BoxFuture<'a, Result<Tick<B>, Err>>
```

Each step obtains disjoint `&mut` borrows (`first` and `rest`), clones `bb` via `clone_fn` recorded by `BtRegistry::new_clonable()`, and passes both futures to `bt_race_2` (which uses `biased; tokio::select!`). When the fastest branch completes, `tokio::select!` drops all losing branch futures immediately.

## Optional `B: Clone` and Typed `parallel_join`

`BtRegistry<B, Err>` stores `clone_fn: Option<fn(&B) -> B>` instead of bounding `B: Clone` on the registry type itself. Non-`Clone` blackboards compile all other operators cleanly, while `timeout` and `parallel_race` check `reg.clone_fn()` at compile time and return `DslError::CloneRequired` when absent.

`parallel_join` erases the intermediate split types `(B1, B2)` behind `JoinBox<B, Err>` (`Box<dyn JoinRunner<B, Err> + Send>`). `register_join` captures `split: S`, `merge: M`, `left_reg: BtRegistry<B1, Err>`, and `right_reg: BtRegistry<B2, Err>`. At compile time, the left and right `BtNodeSpec` subtrees compile against their typed sub-registries into `CompiledAsyncBt<B1, Err>` and `CompiledAsyncBt<B2, Err>` stored as separate struct fields. At tick time, `tokio::join!(left.tick_async(b1), right.tick_async(b2))` borrows both fields disjointly with zero locks and applies the `k` threshold (`1` or `2`).
