//! Transducer primitives, `.then()` static composition, built-in sinks, and `PartitionReducer`.
//!
//! Run: `cargo run --example 01_transducers`

use xform::prelude::*;

fn main() {
    // Built-in sinks eliminate boilerplate: Collect, Fold, Count
    let doubled = transduce(Map(|x: i32| x * 2).apply(Collect::new()), [1, 2, 3, 4, 5]);
    println!("map(×2) → Collect:          {doubled:?}");

    let sum = transduce(
        Filter(|x: &i32| x % 2 == 0).apply(Fold::new(0, |acc, x| acc + x)),
        [1, 2, 3, 4, 5, 6],
    );
    println!("filter(even) → Fold(sum):   {sum}");

    let count = transduce(
        TakeWhile(|x: &i32| *x > 0).apply(Count::new()),
        [3, 2, 1, -1, 5],
    );
    println!("take_while(>0) → Count:     {count}");

    // Left-to-right zero-dispatch composition via `.then()`
    let pipeline = Filter(|x: &i32| x % 2 == 0)
        .then(Map(|x: i32| x * 10))
        .then(Take(3));
    let composed = transduce(pipeline.apply(Collect::new()), 1..=10);
    println!("filter→map→take (.then):    {composed:?}");

    // Stateful transducers: Dedupe + Chunk (flushes partial tail on complete())
    let chunked = transduce(
        Dedupe::new().then(Chunk::new(2)).apply(Collect::new()),
        [1, 1, 2, 3, 3, 3, 4, 5],
    );
    println!("dedupe → chunk(2):          {chunked:?}");

    // Scan + FlatMap
    let expanded = transduce(
        Scan {
            init: 0i32,
            f: |acc, x| acc + x,
        }
        .then(FlatMap(|s: i32| [s, -s]))
        .apply(Collect::new()),
        [1, 2, 3],
    );
    println!("scan → flat_map:            {expanded:?}");

    // PartitionReducer: routes each item by value (no Clone required) to two independent sinks
    let (high, low) = transduce(
        PartitionReducer::new(
            |x: &i32| *x >= 50,
            Collect::new(),
            Fold::new(0, |acc, x| acc + x),
        ),
        [10, 60, 25, 80, 15, 50],
    );
    println!("partition(>=50):            high={high:?}, low_sum={low}");
}
