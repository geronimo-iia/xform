//! Example 03: Tokio bounded channel actor (`run_channel`) demonstrating:
//! - Bounded `mpsc` backpressure
//! - Time-windowed `chunk_timeout` idle flushing
//! - Graceful upstream close (`StopReason::UpstreamClosed`) vs. preemptive `CancellationToken`
//!   shutdown (`StopReason::Cancelled`)

use std::time::Duration;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use xform::{AsyncTransducer, StopReason, xform};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    // 1. Time-windowed batching with `chunk_timeout` + clean shutdown on channel close
    let pipeline = xform!(u32, &'static str {
        ["batch"]  chunk_timeout(4, Duration::from_millis(40)) =>
        ["enrich"] and_then_async(|batch| async move {
            let sum: u32 = batch.into_iter().sum();
            Ok(sum)
        }) =>
    });

    let (in_tx, in_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let cancel = CancellationToken::new();

    let actor = tokio::spawn(pipeline.run_channel(in_rx, out_tx, cancel));

    // Send 2 items (< 4) and stay idle longer than 40ms -> partial batch flushes automatically!
    in_tx.send(10).await.unwrap();
    in_tx.send(20).await.unwrap();
    let idle_flush = out_rx.recv().await;
    println!("idle chunk_timeout flush: {idle_flush:?}");
    assert_eq!(idle_flush, Some(Ok(30)));

    // Send a full batch of 4 -> flushes immediately without waiting for the timer.
    for v in [1, 2, 3, 4] {
        in_tx.send(v).await.unwrap();
    }
    let full_batch = out_rx.recv().await;
    println!("full batch flush        : {full_batch:?}");
    assert_eq!(full_batch, Some(Ok(10)));

    // Close upstream -> actor flushes any remainder and exits with `StopReason::UpstreamClosed`.
    drop(in_tx);
    assert_eq!(out_rx.recv().await, None);
    let reason = actor.await.unwrap();
    println!("graceful stop reason    : {reason:?}");
    assert_eq!(reason, StopReason::UpstreamClosed);

    // 2. Preemptive cancellation of a slow in-flight `and_then_async` stage
    let slow_pipe = xform!(u32, &'static str {
        ["slow_rpc"] and_then_async(|x| async move {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(x)
        }) =>
    });

    let (in_tx, in_rx) = mpsc::channel(4);
    let (out_tx, _out_rx) = mpsc::channel(4);
    let cancel = CancellationToken::new();
    let cancel_worker = cancel.clone();

    let slow_actor = tokio::spawn(slow_pipe.run_channel(in_rx, out_tx, cancel_worker));
    in_tx.send(42).await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    cancel.cancel();

    let cancel_reason = slow_actor.await.unwrap();
    println!("preemptive stop reason  : {cancel_reason:?}");
    assert_eq!(cancel_reason, StopReason::Cancelled);
}
