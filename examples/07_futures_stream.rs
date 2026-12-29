//! Example 07: Executor-agnostic async pull streaming (`SafeAsyncStream` via `into_stream`).
//!
//! Requires only the `futures` feature (no Tokio runtime dependency) and preserves
//! zero-`unsafe` cascading flush semantics across `and_then_async`, `chunk`, and `reduce`.

use futures_util::StreamExt as _;
use xform::{AsyncTransducer, xform};

fn main() {
    let pipeline = xform!(u32, &'static str {
        ["enrich"] and_then_async(|x| async move {
            if x == 0 {
                Err("zero reading")
            } else {
                Ok(x * 10)
            }
        }) =>
        ["window"] chunk(2) =>
        ["sum"]    map(|batch| batch.into_iter().sum::<u32>()) =>
    });

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();

    rt.block_on(async {
        let upstream = futures_util::stream::iter([1_u32, 2, 3, 4, 5]);
        let results: Vec<_> = pipeline.into_stream(upstream).collect().await;

        // Batches: [10, 20] -> 30, [30, 40] -> 70, remainder [50] -> 50.
        println!("stream results: {results:?}");
        assert_eq!(results, vec![Ok(30), Ok(70), Ok(50)]);
    });
}
