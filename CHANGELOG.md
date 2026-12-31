# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0] - 2026-12-31

### Added

- External Behavior Tree DSL (`xform::bt::dsl`) behind optional `bt-dsl` (`#![no_std]` + `alloc`, zero new external dependencies), `bt-dsl-json` (`serde_json`), and `bt-dsl-yaml` (`serde-saphyr`) features
- `BtSpec`, `BtNodeSpec`, `BtNodeKind`, `DslDuration` (`u64` ms or `"us"`/`"ms"`/`"s"`/`"m"` literals), and discrete `DslKey` (`String`, `i64`, `bool`) AST types with `BtSpec::from_json_str`, `from_json_slice`, and `from_yaml_str`
- Self-contained `#![no_std]` `ParamValue` deserializer (`ParamValue::deserialize_into`) with nested field/index `ParamError` paths
- `CompileLimits` static validator (`max_nodes`, `max_depth`, `max_children_per_node`, `max_loop_count`, `max_duration`, `allow_unbounded_loops`) and three-color DFS `definitions` DAG cycle detection with path-annotated `DslError` diagnostics
- `BtRegistry<B, Err>` binding typed host conditions, sync/async actions, fallible actions, subtrees (`define_btree!` / `bt!`), `switch` key projectors, `random_fallback` RNGs, optional `B::clone` (`new_clonable()`), and Tokio `parallel_join` split/merge codecs
- Flat pre-order bytecode VMs `CompiledSyncBt` (zero per-tick heap allocations, iterative explicit stack) and `CompiledAsyncBt` (inline-sync fast path, Tokio `delay_async`, snapshot-rolling `timeout`, disjoint-slice `parallel_race`, lock-free `parallel_join`) implementing `SyncTransducer`, `AsyncTransducer`, and `Describe`
- `ErrorContext` and `.on_error(...)` hook on `CompiledSyncBt` and `CompiledAsyncBt` invoked on operator errors with operator kind and effective label
- Runnable examples `examples/08_bt_dsl_yaml.rs` and `examples/09_bt_dsl_error_hook.rs`, user guide `docs/guides/09-bt-external-dsl.md`, and VM architecture guide `docs/macros/06-bt-dsl-vm.md`
- Criterion benchmark suite `benches/bt_bench.rs` covering `bt!` macro ZST tick throughput, `CompiledSyncBt` DSL VM tick cost, `CompiledAsyncBt` inline-sync fast path, and `parallel_race` `BoxFuture` allocation cost
- `docs/benchmarks.md` consolidating transducer and behavior tree throughput, memory sizes, and DSL VM cost analysis
- `examples/10_bt_retry_fallback.rs`: `bt!` macro covering `fallback`, `decision`, `guard`, `retry`, `repeat_n`, `retry_ticks`, and `cooldown` via `define_btree!`
- `examples/11_bt_dsl_sync.rs`: `CompiledSyncBt` standalone covering `repeat_while`, `do_while`, `fallback_mem`, `retry`, `CompileLimits`, and Mermaid export
- `examples/12_bt_dsl_async.rs`: `CompiledAsyncBt` standalone covering `action_async`, `try_action_async`, `timeout` snapshot rollback, `parallel_race`, and `on_error` hook
- `examples/13_bt_tokio_dsl_channel.rs`: `CompiledAsyncBt` spliced into `xform!` via `pipe_async`, driven by `run_channel`, with hot JSON policy swap against the same `BtRegistry`

### Changed

- Compiled BT DSL instructions fall back to their registered operator name (for leaves and registered `sub` targets) or operator kind name (for structural/Tokio nodes) when no user `label` is supplied, keeping `StageDescriptor` labels unchanged
- `trace_stage_enter` now accepts `Option<&str>` and is called unconditionally on every instruction enter in `CompiledSyncBt` and `CompiledAsyncBt`
- `docs/guides/09-bt-external-dsl.md`: clarified `switch` case ordering — cases are stored as `BTreeMap<DslKey, BtNodeSpec>` so evaluation order is sorted by key regardless of source document order; discrete exact-match dispatch is deterministic, overlapping ranges require `fallback` + parameterized `condition` nodes instead

## [0.2.0] - 2026-12-29

### Added

- Compile-time loop-fused `xform!` and `define_transducer!` Stage-IR macro compiler producing flat `Fused<Ops, State>` state machines under `#![no_std]` + `alloc`, `#![forbid(unsafe_code)]`, and zero default external dependencies
- Left-to-right closure type inference via `FusedBuilder` and compile-time tuple reversal (`RevInto`)
- Four-quadrant execution via `SyncTransducer` (`into_iter_sync`, `drive_sync`, `collect_sync`, `push_sync`, `flush_sync`) and `AsyncTransducer` (`push_async`, `flush_async`, `collect_async`, `into_stream`, `run_channel`)
- Stream operators: `map`, `filter`, `filter_map`, `inspect`/`tap`, `try_map`/`and_then`, `try_filter`, `map_async`, `and_then_async`, `filter_map_async`, `try_filter_map_async`, `flat_map`, `flatten`, `take`, `skip`, `take_while`, `skip_while`, `enumerate`, `dedup`, `scan`, `chunk`, `batch`, `chunk_timeout` (`std`), `reduce`/`fold`, `pipe`, and `pipe_async`
- Composition via `Then` (`.then` / `.then_async`) and inline `pipe` / `pipe_async` with cascading upstream-to-downstream flush
- Zero-`unsafe` `SafeAsyncStream` (`futures` feature) and bounded Tokio `run_channel` actor with `StopReason` and biased `CancellationToken` preemption (`tokio` feature)
- Optional Behavior Trees (`bt` feature): `BtStatus`, `Tick<B>`, `bt!`, and `define_btree!` compiling trees into flat `Fused` transducers implementing `SyncTransducer`, `AsyncTransducer`, and `Describe`
- Behavior tree leaves (`condition`, `action`, `try_action`, `action_async`, `try_action_async`, `sub`, `sub_async`), composites (`sequence`, `sequence_mem`, `sequence_threshold`, `fallback`/`selector`, `fallback_mem`, `random_fallback`, `decision`, `guard`, `switch`), decorators/loops (`invert`, `force_success`, `force_failure`, `run_once`, `cooldown`, `retry`, `retry_ticks`, `retry_until_success`, `retry_until_failure`, `repeat_n`, `repeat_while`, `repeat_until`, `do_while`), and Tokio async nodes (`delay_async`, snapshot-rollback `timeout`, `parallel_race`, lock-free `parallel_join`)
- Automatic `Describe` (`PipelineDescriptor`, `StageDescriptor`, `StageKind`) with `to_tree_string()`, `to_mermaid()`, optional `serde` serialization, and optional `tracing` hooks on labeled stages/nodes and fallible errors
- Convenience `all` feature flag enabling `std`, `bt`, `futures`, `tokio`, `serde`, and `tracing`
- User guides in `docs/guides/` (including Behavior Trees), macro and behavior tree compiler internals in `docs/macros/`, `SECURITY.md`, runnable examples `01_sync_push_pull` through `07_futures_stream`, and Criterion benchmarks (`benches/fusion_bench.rs`)

### Changed

- Upgraded crate to Rust 2024 edition (MSRV `1.100`) and bumped package version to `0.2.0`
- Untracked `Cargo.lock` and added `/Cargo.lock` to `.gitignore`

[Unreleased]: https://github.com/geronimo-iia/xform/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/geronimo-iia/xform/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/geronimo-iia/xform/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/geronimo-iia/xform/releases/tag/v0.1.0
