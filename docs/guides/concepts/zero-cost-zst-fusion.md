# Zero-Cost ZST Fusion

`xform!` compiles a multi-stage pipeline into one flat `Fused<Ops, State>` struct. Stateless pipelines with non-capturing closures occupy 0 bytes at runtime.

## Loop fusion

Naive pipeline implementations wrap each stage around the previous one, introducing layered calls, dynamic dispatch, or intermediate buffers.

`xform!` lowers all non-`pipe` stages into one flat state machine inside `Fused<Ops, State>`:

```text
Unfused pipeline (nested wrappers):
  item ─► [Map] ─► [Filter] ─► [Map] ─► out

Fused pipeline (xform!):
  item ─► [single flat state machine] ─► out
```

Because LLVM sees every stage inside one function body, it inlines the closures and compiles synchronous pipelines close to hand-written `for` loops.

## Zero-sized types

Any Rust type that stores no runtime data has `core::mem::size_of::<T>() == 0`.

- Non-capturing closures such as `|x| x * 2` have unique 0-byte types.
- Stateless operators such as `map` and `filter` store no counter or buffer in `Fused.state`.
- A struct containing only 0-byte fields collapses to 0 bytes total.

```rust
use core::mem::{size_of, size_of_val};
use xform::xform;

let stateless = xform!(u32 {
    map(|x| x + 1) =>
    filter(|x| *x % 2 == 0) =>
    map(|x| x * 10) =>
});
assert_eq!(size_of_val(&stateless), 0);

let stateful = xform!(u32 {
    filter(|x| *x % 2 == 0) =>
    take(5) =>
});
assert_eq!(size_of_val(&stateful), size_of::<usize>());
```

Passing a stateless pipeline moves 0 bytes. Adding a stateful stage allocates only the bytes that stage requires, such as one `usize` for `take(5)`.

## Related reading

- [Flat Async Futures](flat-async-futures.md) — how flat state layout bounds `push_async` future sizes.
- [Architecture and Stage IR](../../macros/01-architecture-and-stage-ir.md) — how `Fused<Ops, State>` and tuple slots are laid out by the macro compiler.
