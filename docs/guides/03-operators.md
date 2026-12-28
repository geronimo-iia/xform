# Operators Reference

Complete catalog of `xform` operators.

## Stateless Operators

Transform items 1-to-1 or 1-to-0..1 without state.

### map(f)

Transform each item:

```rust
map(|x| x * 2)
```

### filter(predicate)

Keep items matching predicate:

```rust
filter(|x| *x > 10)
```

### filter_map(f)

Transform and filter in one step:

```rust
filter_map(|x| if x > 0 { Some(x * 2) } else { None })
```

### inspect(f) / tap(f)

Side-effect without transformation (debugging):

```rust
inspect(|x| println!("saw: {x}"))
```

## Fallible Operators

Short-circuit on errors.

### try_map(f) / and_then(f)

Fallible transformation:

```rust
try_map(|x| if x == 0 { Err("zero") } else { Ok(x * 2) })
```

### try_filter(predicate)

Fallible filtering:

```rust
try_filter(|x| if *x < 0 { Err("negative") } else { Ok(*x > 10) })
```

## 1-to-Many Operators

Expand items into multiple outputs.

### flat_map(f)

Expand each item into an iterator:

```rust
flat_map(|x| [x, x * 10])  // 5 → [5, 50]
```

### flatten()

Flatten nested iterables:

```rust
// Vec<Vec<u32>> → u32
flatten()
```

## Slicing Operators

Control stream boundaries.

### take(n)

Emit first N items, then signal `SourceDone`:

```rust
take(5)  // Only first 5 items
```

### skip(n)

Skip first N items:

```rust
skip(3)  // Ignore first 3
```

### take_while(predicate)

Take while predicate holds:

```rust
take_while(|x| *x < 100)
```

### skip_while(predicate)

Skip while predicate holds:

```rust
skip_while(|x| *x < 10)
```

## Stateful Operators

Maintain per-item state.

### enumerate()

Add index to each item:

```rust
enumerate()  // item → (index, item)
```

### dedup()

Remove consecutive duplicates:

```rust
dedup()  // [1, 1, 2, 2, 1] → [1, 2, 1]
```

### scan(init, f)

Stateful transformation with accumulator:

```rust
scan(0, |sum, x| {
    *sum += x;
    *sum  // Running total
})
```

## Windowing Operators

Group items into batches.

### chunk(n)

Fixed-size windows, flushes partial remainder:

```rust
chunk(3)  // [1,2,3,4,5] → [[1,2,3], [4,5]]
```

### batch(n)

Fixed-size windows, drops partial remainder:

```rust
batch(3)  // [1,2,3,4,5] → [[1,2,3]]
```

### chunk_timeout(n, duration) *(async only)*

Time-bounded windows:

```rust
use std::time::Duration;
chunk_timeout(100, Duration::from_millis(50))
```

Flushes when:
- Buffer reaches `n` items
- `duration` elapses since first buffered item
- Pipeline flushes

## Reducing Operators

Accumulate into single output on flush.

### reduce(init, f) / fold(init, f)

Emit accumulated value once on flush:

```rust
reduce(0, |acc, x| *acc += x)  // Sum all items
```

## Composition Operators

Embed sub-pipelines.

### pipe(sub)

Embed a sync-compatible sub-pipeline:

```rust
use xform::define_transducer;

define_transducer! {
    pub fn validator(min: u32): u32 => Result<u32, &'static str> {
        filter(move |x| *x >= min) =>
        try_map(|x| Ok(x * 2)) =>
    }
}

let pipe = xform!(u32, &'static str {
    pipe(validator(10)) =>
    chunk(2) =>
});
```

### pipe_async(sub) *(async only)*

Embed an async sub-pipeline.

## Async Operators

Suspend on futures. Pipeline becomes async-only.

### map_async(f)

Async transformation:

```rust
map_async(|x| async move { fetch(x).await })
```

### and_then_async(f)

Fallible async transformation:

```rust
and_then_async(|x| async move {
    let result = fetch(x).await?;
    Ok(result)
})
```

### filter_map_async(f)

Async filter + transform:

```rust
filter_map_async(|x| async move {
    let data = fetch(x).await;
    if data.valid { Some(data) } else { None }
})
```

### try_filter_map_async(f)

Fallible async filter + transform:

```rust
try_filter_map_async(|x| async move {
    let data = fetch(x).await?;
    Ok(if data.valid { Some(data) } else { None })
})
```

## Flush Behavior Summary

| Operator | On Flush |
|----------|----------|
| Stateless (`map`, `filter`, etc.) | Pass-through |
| `flat_map`, `flatten` | Drain active iterator |
| `take*` | Signal `SourceDone`, flush downstream |
| `chunk`, `chunk_timeout` | Emit partial remainder |
| `batch` | Drop partial remainder |
| `reduce` | Emit accumulated value |
