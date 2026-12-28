# no_std Support

`xform` works in `#![no_std]` environments with `alloc`.

## Configuration

```toml
[dependencies]
xform = { version = "0.2", default-features = false, features = ["alloc"] }
```

## Feature Flags

| Feature | Default | Requires | Description |
|---------|---------|----------|-------------|
| `std` | ✓ | `alloc` | Standard library, `chunk_timeout` |
| `alloc` | via `std` | — | Core `no_std` + `alloc` support |
| `futures` | — | `std` | `SafeAsyncStream` adapter |
| `tokio` | — | `std`, `futures` | `run_channel`, `CancellationToken` |
| `serde` | — | `alloc` | Serialize `PipelineDescriptor` |
| `tracing` | — | `alloc` | Debug spans on labeled stages |

## no_std Example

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

## Unavailable in no_std

Without `std`:
- `chunk_timeout` (requires `Instant`)
- `SafeAsyncStream` (requires `std::sync::Mutex`)
- `run_channel` (requires Tokio)

## Embedded Considerations

- Zero external dependencies in `alloc`-only mode
- No proc-macros (pure `macro_rules!`)
- Stateless pipelines compile to zero-sized types
- Predictable memory: only `chunk`/`batch`/`reduce` allocate
