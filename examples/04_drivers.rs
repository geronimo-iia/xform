//! Drivers: `IterDriver`, hierarchical `CancellationToken::child()`, `MulticastPolicy::FirstDone`,
//! and (with `--features async`) `BoundedTokioChannelDriver::run_batched` + `StreamDriver`.
//!
//! Run:
//! - `cargo run --example 04_drivers`
//! - `cargo run --example 04_drivers --all-features`

use xform::prelude::*;

fn main() {
    // ── 1. IterDriver + hierarchical CancellationToken::child() ──
    let (root_token, root_handle) = CancellationToken::new();
    let (child_token, _child_handle) = root_token.child();

    let mut seen = 0;
    let total = IterDriver(1..=100).run_cancellable(
        Inspect(|_: &i32| {
            seen += 1;
            if seen == 5 {
                // Cancelling the parent cascades automatically to child_token.
                root_handle.cancel();
            }
        })
        .apply(Fold::new(0, |acc, x| acc + x)),
        &child_token,
    );
    println!("IterDriver + child cancellation:     sum={total} (stopped after {seen} items)");

    // ── 2. MulticastDriver with MulticastPolicy::FirstDone ──
    // Two independent clones run over the same source; stopping the moment any one returns Done.
    let multicast = MulticastDriver::new([10, 20, 30, 40, 50]);
    let results = multicast.run_with_policy(First::new(), 2, MulticastPolicy::FirstDone);
    println!("MulticastPolicy::FirstDone:          {results:?}");

    // ── 3. Blocking ChannelDriver (feature = "channel") ──
    #[cfg(feature = "channel")]
    {
        let (tx, rx) = std::sync::mpsc::channel::<i32>();
        for v in [100, 200, 300] {
            tx.send(v).unwrap();
        }
        drop(tx);
        let sum = ChannelDriver::new(rx).run(Fold::new(0, |acc, x| acc + x));
        println!("ChannelDriver sum:                   {sum}");
    }
    #[cfg(not(feature = "channel"))]
    println!("ChannelDriver:                       build with --features channel");

    // ── 4. BoundedTokioChannelDriver (run_batched) + StreamDriver (feature = "async") ──
    #[cfg(feature = "async")]
    {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            // Bounded channel with natural backpressure + recv_many batching
            let (tx, driver) = BoundedTokioChannelDriver::<i32>::channel(4);
            let producer = tokio::spawn(async move {
                for v in 1..=20 {
                    tx.send(v).await.unwrap();
                }
            });
            let sum = driver.run_batched(Fold::new(0, |acc, x| acc + x), 8).await;
            producer.await.unwrap();
            println!("BoundedTokioChannelDriver batched:   sum={sum}");

            // StreamDriver over any futures_core::Stream (zero heap pinning via pin!)
            struct VecStream(std::vec::IntoIter<i32>);
            impl futures_core::Stream for VecStream {
                type Item = i32;
                fn poll_next(
                    mut self: std::pin::Pin<&mut Self>,
                    _cx: &mut std::task::Context<'_>,
                ) -> std::task::Poll<Option<i32>> {
                    std::task::Poll::Ready(self.0.next())
                }
            }

            let evens = StreamDriver::new(VecStream(vec![1, 2, 3, 4, 5, 6].into_iter()))
                .run(Filter(|x: &i32| x % 2 == 0).apply(Collect::new()))
                .await;
            println!("StreamDriver (evens):                {evens:?}");
        });
    }
    #[cfg(not(feature = "async"))]
    println!("Async drivers:                       build with --features async");
}
