# Flat Async Futures

In chained async combinators (`futures::StreamExt` or nested `async fn` RPITIT wrappers), each stage wraps the previous stage's `Future`. Memory footprint and poll depth grow `O(N)` with the number of stages.

```text
Nested combinators (O(N) growth):
  Future<Stage3<Future<Stage2<Future<Stage1<...>>>>>>

xform! (flat state machine):
  Fused<Ops, State> + single unrolled push_async body
```

## Why nested futures bloat

Chained combinators pay three costs per added stage:

- Each nested `Future` tracks its own poll discriminant and intermediate locals.
- Calling `poll` traverses every outer wrapper layer to reach the active stage.
- Intermediate values are duplicated across levels of the nested type tree.

## How `xform!` stays flat

`xform!` applies three compiler choices during macro expansion:

1. State hoisting: persistent buffers, counters, and accumulators live side-by-side inside a single flat `Fused<Ops, State>` tuple.
2. Unrolled stepping: `push_async` and `flush_async` expand stages sequentially in one `async` block instead of wrapping nested `async` combinators, so only the currently awaiting stage holds a live sub-future.
3. Inline sync paths: synchronous stages (`map`, `filter`, `chunk`) execute inline without creating `Ready` futures or yielding.

## Measured impact

Measured on `rustc 1.100.1 -O`, a 4-stage async pipeline (`flat_map => filter => chunk => and_then_async`) produces a `push_async` future of `<= 88` bytes compared to `200` bytes for an equivalent RPITIT combinator chain (more than 2.2x smaller).
