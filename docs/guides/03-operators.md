# Operators Reference

Every operator below is valid inside `xform!` and `define_transducer!`, with an optional leading `["label"]`.

## Stateless and Fallible

| Operator | Signature / Behavior |
|---|---|
| `map(f)` | `FnMut(T) -> U`; transforms each item 1-to-1 |
| `filter(p)` | `FnMut(&T) -> bool`; retains items matching `p` |
| `filter_map(f)` | `FnMut(T) -> Option<U>`; transforms and drops `None` |
| `inspect(f)` / `tap(f)` | `FnMut(&T)`; runs a side effect without altering the item |
| `try_map(f)` / `and_then(f)` | `FnMut(T) -> Result<U, E>`; short-circuits on `Err` |
| `try_filter(p)` | `FnMut(&T) -> Result<bool, E>`; short-circuits on `Err` |

```rust
xform!(i32, &'static str {
    inspect(|x| println!("saw: {x}")) =>
    try_filter(|x| if *x < 0 { Err("negative") } else { Ok(*x > 0) }) =>
    filter_map(|x| if x % 2 == 0 { Some(x * 2) } else { None }) =>
})
```

## Expansion, Slicing, and State

| Operator | Behavior |
|---|---|
| `flat_map(f)` | Expands each item into an `IntoIterator`, draining depth-first |
| `flatten()` | Flattens nested `IntoIterator` items |
| `take(n)` | Emits the first `n` items, then returns `StepFlow::SourceDone` |
| `skip(n)` | Drops the first `n` items |
| `take_while(p)` | Emits while `p(&item)` holds, then returns `StepFlow::SourceDone` |
| `skip_while(p)` | Drops items until `p(&item)` returns `false` |
| `enumerate()` | Pairs each item with its 0-based `usize` index: `(usize, T)` |
| `dedup()` | Drops consecutive equal items (`T: PartialEq`) |
| `scan(init, f)` | Updates mutable accumulator `init` per item and emits each result |

```rust
xform!(u32 {
    flat_map(|x| [x, x * 10]) =>
    skip(1) =>
    dedup() =>
    scan(0_u32, |sum, x| { *sum += x; *sum }) =>
    take(4) =>
})
```

## Windowing, Reduction, and Composition

| Operator | Mode | Flush Behavior |
|---|---|---|
| `chunk(n)` | Sync & Async | Emits full `Vec<T>` of length `n` and flushes any non-empty remainder |
| `batch(n)` | Sync & Async | Emits full `Vec<T>` of length `n` and drops any partial remainder |
| `chunk_timeout(n, dur)` | Async only (`std`) | Emits when buffer hits `n`, `dur` elapses since first buffered item, or on final flush |
| `reduce(init, f)` / `fold(init, f)` | Sync & Async | Accumulates all items and emits the final accumulator once on flush |
| `pipe(sub)` | Sync & Async | Embeds a `SyncTransducer + AsyncTransducer + Describe` sub-pipeline |
| `pipe_async(sub)` | Async only | Embeds an `AsyncTransducer + Describe` sub-pipeline |

## Async Operators

Adding any operator below switches the compiled pipeline to `AsyncTransducer`-only:

| Operator | Closure Signature |
|---|---|
| `map_async(f)` | `FnMut(T) -> impl Future<Output = U> + Send` |
| `and_then_async(f)` | `FnMut(T) -> impl Future<Output = Result<U, E>> + Send` |
| `filter_map_async(f)` | `FnMut(T) -> impl Future<Output = Option<U>> + Send` |
| `try_filter_map_async(f)` | `FnMut(T) -> impl Future<Output = Result<Option<U>, E>> + Send` |

```rust
xform!(u32, &'static str {
    and_then_async(|x| async move {
        let result = fetch(x).await?;
        Ok(result)
    }) =>
    try_filter_map_async(|x| async move {
        Ok((x > 0).then_some(x))
    }) =>
})
```
