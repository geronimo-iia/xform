# AGENTS.md — Working on xform

## Working Rules

- **Verify empirically:** Never assume library, macro, or runtime behavior — test with minimal code first or inspect the installed crate source before recommending or designing around it. Say *"I don't know, let me test"* instead of guessing.
- **Escalate blockers:** When hitting a test failure, design conflict, unexpected dependency, or architectural ambiguity, **stop and escalate** instead of silently picking a workaround or changing a public interface. Report:
  1. **Context** — what happened and what failed
  2. **Impact** — what this blocks and which components are affected
  3. **Alternatives** — 2–3 options with pros, cons, and risks
  4. **Recommendation** — suggested option, clearly marked as a suggestion

## Project & Architecture

`xform` is a compile-time loop-fusing monadic transducer library in pure safe Rust (`#![no_std]` + `alloc`, `#![forbid(unsafe_code)]`, zero default external dependencies). Declarative pipelines (`xform!` and `define_transducer!`) compile via a pure `macro_rules!` stage-IR compiler into flat, zero-allocation state machines driving all four execution quadrants:

- **Sync Pull:** `SyncTransducer::into_iter_sync`, `drive_sync`, `collect_sync`
- **Sync Push:** `SyncTransducer::push_sync` + `flush_sync`
- **Async Pull (`futures`):** `AsyncTransducer::into_stream` (`SafeAsyncStream`)
- **Async Push (`tokio`):** `AsyncTransducer::push_async` + `flush_async`, `run_channel`
- **Introspection:** automatic `Describe` (`PipelineDescriptor`, `StageDescriptor`, `StageKind`) with `to_mermaid()` and `to_tree_string()`

### Design Principles

- **Zero-Allocation Loop Fusion:** `xform!` compiles non-`pipe` runs into a single flat `__Xform<__In, __Err, __Ops, __State>` storing right-nested closures and hoisted stage state inside `Fused<Ops, State>`. Stateless pipelines are ZSTs (`size_of_val == 0`).
- **Stage IR Unification:** Operator metadata (`ops_meta.rs`) and per-item evaluators (`ops_eval.rs`) are defined once; sync push, async push, and pull iterators share them through orthogonal `StepKind`, `FlushKind`, and `TimerKind` tags.
- **Left-to-Right Inference:** `FusedBuilder` method chaining gives closures concrete parameter types at every stage, then reverses tuples at compile time via `RevInto`.
- **Hygiene & Portability:** All macro output uses root-qualified paths (`#![no_implicit_prelude]`-safe), `#![no_std]` + `alloc` core, and `#![forbid(unsafe_code)]`.

## Module Structure

| Module | Role |
|---|---|
| `src/lib.rs` | Crate root, public re-exports, and `#[doc(hidden)] pub mod __private` macro runtime helpers |
| `src/traits/` | `SyncTransducer`, `AsyncTransducer`, `AsyncSink`, `StepFlow`, `Fused`, `RevInto`, `FusedBuilder`, and `bind` helpers |
| `src/compose/` | `Then` (sequential composition) and `Piped` (`pipe` / `pipe_async` metadata wrapper) |
| `src/describe.rs` | `Describe`, `PipelineDescriptor`, `StageDescriptor`, `StageKind`, ASCII/Mermaid renderers, and `tracing` hooks |
| `src/stream.rs` | `SafeAsyncStream` and `into_stream` adapter (`futures`) |
| `src/channel.rs` | `StopReason` and `run_channel` bounded Tokio actor driver (`tokio`) |
| `src/macros.rs` | Public `xform!`, 4-way unrolled `__xform_nested_ty!`/`__xform_slot!`, `__Xform` + `SyncTransducer` shell, generic `@build_chain` |
| `src/macros/` | Stage-IR compiler submodules: `define.rs`, `frontend.rs`, `analyze.rs`, `ops_meta.rs`, `ops_eval.rs`, `push.rs`, `async_impl.rs`, `pull.rs`, `describe.rs` |
| `src/bt/` | Compile-time `bt!`/`define_btree!` macro compiler (`types.rs`, `builder.rs`, `frontend.rs`, `nodes.rs`, `codegen.rs`, `tokio_ops.rs`, `describe.rs`, `define.rs`) |
| `src/bt/dsl/` | External Behavior Tree DSL (`param.rs`, `ast.rs`, `error.rs`, `validate.rs`, `registry.rs`, `sync_vm.rs`, `async_vm.rs`) |

## Feature Flags

| Feature | Default | Description |
|---------|---------|-------------|
| `std` | on | Standard library support (`chunk_timeout` / `Instant` deadlines), implies `alloc` |
| `alloc` | via `std` | `#![no_std]` + `alloc` core support |
| `bt` | off | Compile-time fused behavior trees (`bt!`, `define_btree!`, `BtStatus`, `Tick`, implies `alloc`) |
| `bt-dsl` | off | External Behavior Tree DSL AST, `ParamValue`, `CompileLimits`, `BtRegistry`, and bytecode VMs (implies `bt`, `serde`) |
| `bt-dsl-json` | off | JSON parser for `BtSpec` (`serde_json` with `alloc`, `#![no_std]` compatible, implies `bt-dsl`) |
| `bt-dsl-yaml` | off | YAML parser for `BtSpec` (`serde-saphyr`, implies `bt-dsl`) |
| `futures` | off | `SafeAsyncStream` and `into_stream` (`futures-core`, implies `std`) |
| `tokio` | off | `run_channel`, `StopReason`, and async BT timers/parallel composites (`tokio`, `tokio-util`, implies `futures`) |
| `serde` | off | `Serialize`/`Deserialize` on `PipelineDescriptor`, `StageDescriptor`, `StageKind`, `BtStatus`, `Tick` |
| `tracing` | off | `trace_stage_enter` / `trace_stage_error` hooks for labeled stages/nodes and fallible errors |
| `all` | off | Convenience feature enabling `std`, `bt`, `bt-dsl`, `bt-dsl-json`, `bt-dsl-yaml`, `futures`, `tokio`, `serde`, and `tracing` |

## Build, Test & Lint

```bash
cargo fmt --check
cargo check --no-default-features --features alloc
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
cargo test
cargo test --all-features
cargo test --doc --all-features
```

## Code Style & Commits

- **Rust:** 2024 edition, MSRV `1.100`.
- **Linting:** `clippy::pedantic` — resolve all warnings.
- **Safety:** `#![forbid(unsafe_code)]`.
- **Comments:** Keep comments minimal — explain *why*, not *what*.
- **Commits:** Conventional commits, single line, no body (`type(scope): short description`).

## Documentation

- **[docs/guides/README.md](docs/guides/README.md)** — User guides (getting started, execution modes, operators, async, composition, errors, `no_std`).
- **[docs/macros/README.md](docs/macros/README.md)** — Macro compiler architecture, stage IR, codegen engines, `macro_rules!` patterns, and adding an operator.
- **[docs/skills/xform-macros/SKILL.md](docs/skills/xform-macros/SKILL.md)** — Agent skill for quickly implementing transducers and behavior trees with the macro API.
