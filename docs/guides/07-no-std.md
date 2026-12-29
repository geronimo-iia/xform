# no_std Support

Disable default features and enable `alloc` (plus `bt` if using behavior trees) to run `xform` in `#![no_std]` environments with zero external dependencies:

```toml
[dependencies]
xform = { version = "0.2", default-features = false, features = ["alloc"] }
# With Behavior Trees in no_std + alloc:
xform = { version = "0.2", default-features = false, features = ["alloc", "bt"] }
```

## Feature Matrix

| Feature | Default | Requires | Description |
|---|---|---|---|
| `std` | yes | `alloc` | `chunk_timeout`, `cooldown`, `Instant` deadlines |
| `alloc` | via `std` | — | Core `#![no_std]` + `alloc` transducers |
| `bt` | no | `alloc` | Compile-time fused `bt!` and `define_btree!` behavior trees |
| `futures` | no | `std` | `SafeAsyncStream` (`into_stream`) |
| `tokio` | no | `std`, `futures` | `run_channel`, `CancellationToken`, async BT timers and parallel composites |
| `serde` | no | `alloc` | `Serialize` / `Deserialize` on descriptors, `StepFlow`, `BtStatus`, `Tick` |
| `tracing` | no | `alloc` | `tracing::trace!` on labeled stages/nodes and `tracing::debug!` on fallible errors |
| `all` | no | all above | Enables every optional feature (`std`, `bt`, `futures`, `tokio`, `serde`, `tracing`) |

## Example

```rust
#![no_std]
extern crate alloc;

use alloc::vec::Vec;
use xform::{SyncTransducer, xform};

fn process(data: &[u32]) -> Vec<Vec<u32>> {
    let pipe = xform!(u32 {
        filter(|x| *x > 0) =>
        chunk(4) =>
    });

    pipe.collect_sync(data.iter().copied()).unwrap()
}
```

## Unavailable Without `std`

- `chunk_timeout` and `cooldown` (require `std::time::Instant`)
- `SafeAsyncStream` (`futures` feature requires `std`)
- `run_channel`, `delay_async`, `timeout`, `parallel_race`, and `parallel_join` (require `tokio`)

In `alloc`-only mode, `xform` compiles with zero external dependencies and zero proc-macros; stateless pipelines and behavior trees are zero-sized types, and only buffering stages (`chunk`, `batch`, `reduce`, `Describe`) allocate.
