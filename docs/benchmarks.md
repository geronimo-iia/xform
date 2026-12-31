# Benchmarks

All numbers measured with Criterion on Apple Silicon (`rustc 1.100.1 --edition 2024 -O`).

```bash
cargo bench --all-features --bench fusion_bench -- --quick
cargo bench --bench bt_bench --features "bt,bt-dsl,bt-dsl-json,tokio" -- --quick
```

## Transducers

| Workload | `xform!` | Baseline | Result |
|---|---|---|---|
| Stateless 3-stage struct size (`map => filter => map`) | `0 bytes` (ZST) | `0 bytes` (`std::iter`) | Zero-sized type |
| 4-stage async `push_async` future (`flat_map => filter => chunk => and_then_async`) | `<= 88 bytes` | `200 bytes` (RPITIT chain) | >2.2× smaller future state |
| Sync linear 100k (`map => filter => scan => take`) | `42.6 µs` (`drive_sync`) / `44.6 µs` (`into_iter_sync`) | `39.6 µs` (hand-written `for`) / `38.0 µs` (`std::iter`) | Within ~7% of hand-written loop |
| Sync windowed expansion (`flat_map => filter => chunk(64) => reduce`) | `50.1 µs` (`drive_sync`) | `50.4 µs` (hand-written nested loops) | Parity |
| Async monadic fusion (`flat_map => filter => chunk(32) => and_then_async`) | `32.4 µs` (`push_async`) | `40.8 µs` (RPITIT) / `36.1 µs` (`futures_util`) | 26% faster than RPITIT; 12% faster than `futures_util` |
| Tokio `run_channel` (50k items, `mpsc::channel(256)`) | `8.31 ms` (6.0 Melem/s) | — | Bounded backpressure + cancellation loop |

The ZST size and the 88-byte async future are compile-time structural properties, not runtime measurements.

## Behavior Trees

Measured on a `sequence [ condition, action, action ]` tree over a plain blackboard.

| Workload | Per tick | Notes |
|---|---|---|
| `bt!` macro tree (`drive_sync`, 10k ticks) | `0.66 ns` | ZST; compiler inlines the entire tree |
| `CompiledSyncBt` DSL VM (`drive_sync`, 10k ticks) | `26 ns` | Iterative eval loop + `Box<dyn Fn>` leaf dispatch; zero heap allocs per tick |
| `CompiledAsyncBt` inline-sync path (`push_async`, 10k ticks) | `33 ns` | Sync-only tree through async VM; 7 ns over sync VM |
| `CompiledAsyncBt` `parallel_race` 2 branches (`push_async`, 1k ticks) | `170 ns` | 2 `Box::pin` allocations per tick to break the coinductive `Send` cycle |

`bt!` at 0.66 ns/tick is the monomorphized ceiling: stateless closures produce a 0-byte ZST and the compiler eliminates all indirection. `CompiledSyncBt` at 26 ns/tick pays for runtime flexibility — one `Box<dyn Fn>` indirect call per leaf, one stack push/pop per composite, and a `u16` index lookup per instruction. The instruction slice, state slice, and eval stack are pre-allocated at `compile_sync` time and reused across ticks, so no heap allocations occur during `tick_sync`.

The 7 ns gap between `CompiledSyncBt` and the `CompiledAsyncBt` inline-sync path is the `async fn` wrapper and `VmMode` dispatch overhead. No futures are boxed for sync instructions.

`parallel_race` at 170 ns/tick reflects one `Box::pin` per branch per tick. In workloads where branches await real I/O, this cost is invisible relative to I/O latency. At 1 kHz tick rate, even the 170 ns case consumes 0.017% of a CPU core.
