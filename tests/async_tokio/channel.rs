//! `run_channel` Tokio tests (feature-gated `tokio`).

use alloc::collections::VecDeque;
use core::future::poll_fn;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

extern crate alloc;

use futures_core::Stream;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use xform::{AsyncTransducer, StopReason, xform};

struct SimpleStream<T>(VecDeque<T>);

impl<T: Unpin> Stream for SimpleStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.pop_front())
    }
}

#[tokio::test]
async fn mid_and_then_async_preemption_aborts_under_10ms() {
    let (entered_tx, entered_rx) = oneshot::channel::<()>();
    let entered_tx = Arc::new(std::sync::Mutex::new(Some(entered_tx)));

    let pipe = xform!(u32, &'static str {
        and_then_async(move |x| {
            let entered_tx = Arc::clone(&entered_tx);
            async move {
                if let Some(tx) = entered_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                tokio::time::sleep(Duration::from_secs(3600)).await;
                Ok(x * 2)
            }
        }) =>
    });

    let (in_tx, in_rx) = mpsc::channel(4);
    let (out_tx, mut out_rx) = mpsc::channel(4);
    let cancel = CancellationToken::new();

    let task = tokio::spawn(pipe.run_channel(in_rx, out_tx, cancel.clone()));
    in_tx.send(42).await.unwrap();

    // Wait until the pipeline is definitely suspended inside the 3600s sleep.
    entered_rx.await.unwrap();

    let start = Instant::now();
    cancel.cancel();
    let reason = task.await.unwrap();
    let elapsed = start.elapsed();

    assert_eq!(reason, StopReason::Cancelled);
    assert!(
        elapsed < Duration::from_millis(10),
        "expected preemption in < 10ms, took {elapsed:?}"
    );
    assert!(out_rx.try_recv().is_err());
}

#[tokio::test]
async fn stalled_downstream_backpressure_cancels_without_deadlock() {
    let second_entered = Arc::new(Notify::new());
    let seen = Arc::new(AtomicUsize::new(0));
    let notify_clone = Arc::clone(&second_entered);
    let seen_clone = Arc::clone(&seen);

    let pipe = xform!(u32 {
        inspect(move |_| {
            if seen_clone.fetch_add(1, Ordering::SeqCst) == 1 {
                notify_clone.notify_one();
            }
        }) =>
        map(|x| x * 10) =>
    });

    let (in_tx, in_rx) = mpsc::channel(8);
    // Capacity 1 with NO reader -> second send blocks on backpressure!
    let (out_tx, _out_rx) = mpsc::channel(1);
    let cancel = CancellationToken::new();

    let task = tokio::spawn(pipe.run_channel(in_rx, out_tx, cancel.clone()));

    in_tx.send(1).await.unwrap();
    in_tx.send(2).await.unwrap();
    in_tx.send(3).await.unwrap();

    // Wait until item #2 has been pulled and is blocked sending into full `out_tx`.
    second_entered.notified().await;
    tokio::task::yield_now().await;

    let start = Instant::now();
    cancel.cancel();
    let reason = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("cancellation must not deadlock stalled channel")
        .unwrap();

    assert_eq!(reason, StopReason::Cancelled);
    assert!(
        start.elapsed() < Duration::from_millis(50),
        "expected prompt cancellation of stalled tx"
    );
}

#[tokio::test]
async fn stalled_flush_cancels_without_deadlock() {
    let pipe = xform!(u32 {
        chunk(2) =>
    });

    let (in_tx, in_rx) = mpsc::channel(8);
    let (out_tx, _out_rx) = mpsc::channel(1);
    let cancel = CancellationToken::new();

    let task = tokio::spawn(pipe.run_channel(in_rx, out_tx, cancel.clone()));

    // [1, 2] fills out_tx(1); [3] sits buffered until upstream closes -> flush blocks on tx.
    in_tx.send(1).await.unwrap();
    in_tx.send(2).await.unwrap();
    in_tx.send(3).await.unwrap();
    drop(in_tx);

    // Give the task a chance to block in `flush_async`'s `tx.send`.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    cancel.cancel();
    let reason = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("cancellation must abort stalled flush")
        .unwrap();
    assert_eq!(reason, StopReason::Cancelled);
}

#[tokio::test]
async fn deterministic_idle_chunk_timeout_with_paused_clock() {
    tokio::time::pause();

    let pipe = xform!(u32 {
        chunk_timeout(5, Duration::from_millis(100)) =>
    });

    let (in_tx, in_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    let cancel = CancellationToken::new();

    let task = tokio::spawn(pipe.run_channel(in_rx, out_tx, cancel.clone()));

    // Push 2 items while keeping `in_tx` open and idle.
    in_tx.send(10).await.unwrap();
    in_tx.send(20).await.unwrap();

    // Advance 50ms -> still within 100ms window, nothing flushed yet.
    tokio::time::advance(Duration::from_millis(50)).await;
    tokio::task::yield_now().await;
    assert!(out_rx.try_recv().is_err());

    // Advance another 50ms -> 100ms elapsed, partial batch [10, 20] flushes while `in_tx` stays open!
    tokio::time::advance(Duration::from_millis(50)).await;
    let flushed = out_rx.recv().await;
    assert_eq!(flushed, Some(Ok(vec![10, 20])));

    // Full batch of 5 emits immediately and clears the deadline.
    for v in 1..=5 {
        in_tx.send(v).await.unwrap();
    }
    assert_eq!(out_rx.recv().await, Some(Ok(vec![1, 2, 3, 4, 5])));

    // Advancing 500ms while buffer is empty emits nothing spurious.
    tokio::time::advance(Duration::from_millis(500)).await;
    tokio::task::yield_now().await;
    assert!(out_rx.try_recv().is_err());

    // Push 1 trailing item and close upstream before timeout -> final flush emits [99].
    in_tx.send(99).await.unwrap();
    drop(in_tx);

    assert_eq!(out_rx.recv().await, Some(Ok(vec![99])));
    assert_eq!(out_rx.recv().await, None);
    assert_eq!(task.await.unwrap(), StopReason::UpstreamClosed);
}

#[tokio::test]
async fn chunk_timeout_into_take_and_reduce_short_circuits_cleanly() {
    tokio::time::pause();

    let pipe = xform!(u32 {
        chunk_timeout(5, Duration::from_millis(100)) =>
        take(1) =>
        reduce(0_u32, |acc, batch| *acc += batch.into_iter().sum::<u32>()) =>
    });

    let (in_tx, in_rx) = mpsc::channel(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let cancel = CancellationToken::new();

    let task = tokio::spawn(pipe.run_channel(in_rx, out_tx, cancel));

    in_tx.send(7).await.unwrap();
    in_tx.send(8).await.unwrap();

    tokio::time::advance(Duration::from_millis(100)).await;

    assert_eq!(out_rx.recv().await, Some(Ok(15)));
    assert_eq!(out_rx.recv().await, None);
    assert_eq!(task.await.unwrap(), StopReason::ShortCircuited);
    drop(in_tx);
}

#[tokio::test]
async fn take_n_short_circuits_after_flushing_downstream_reduce() {
    let pipe = xform!(u32 {
        take(3) =>
        reduce(0_u32, |acc, x| *acc += x) =>
    });

    let (in_tx, in_rx) = mpsc::channel(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let cancel = CancellationToken::new();

    for v in [10, 20, 30, 40, 50] {
        in_tx.send(v).await.unwrap();
    }
    // Keep `in_tx` open so only `take(3)` can terminate the loop.
    let reason = pipe.run_channel(in_rx, out_tx, cancel).await;
    assert_eq!(reason, StopReason::ShortCircuited);

    let mut collected = Vec::new();
    while let Some(item) = out_rx.recv().await {
        collected.push(item);
    }
    assert_eq!(collected, vec![Ok(60)]);
    drop(in_tx);
}

#[tokio::test]
async fn receiver_drop_returns_downstream_closed() {
    let pipe = xform!(u32 {
        map(|x| x + 1) =>
    });

    let (in_tx, in_rx) = mpsc::channel(8);
    let (out_tx, out_rx) = mpsc::channel(8);
    drop(out_rx);

    in_tx.send(1).await.unwrap();
    in_tx.send(2).await.unwrap();
    drop(in_tx);

    let reason = pipe
        .run_channel(in_rx, out_tx, CancellationToken::new())
        .await;
    assert_eq!(reason, StopReason::DownstreamClosed);
}

#[tokio::test]
async fn fallible_stage_forwards_error_and_returns_failed() {
    let pipe = xform!(u32, &'static str {
        and_then_async(|x| async move {
            if x == 3 {
                Err("boom")
            } else {
                Ok(x * 100)
            }
        }) =>
    });

    let (in_tx, in_rx) = mpsc::channel(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let cancel = CancellationToken::new();

    for v in [1, 2, 3, 4] {
        in_tx.send(v).await.unwrap();
    }
    drop(in_tx);

    let reason = pipe.run_channel(in_rx, out_tx, cancel).await;
    assert_eq!(reason, StopReason::Failed);

    let mut collected = Vec::new();
    while let Some(item) = out_rx.recv().await {
        collected.push(item);
    }
    assert_eq!(collected, vec![Ok(100), Ok(200), Err("boom")]);
}

#[tokio::test]
async fn biased_cancel_wins_over_saturated_rx() {
    let processed = Arc::new(AtomicUsize::new(0));
    let processed_clone = Arc::clone(&processed);

    let pipe = xform!(u32 {
        inspect(move |_| {
            processed_clone.fetch_add(1, Ordering::SeqCst);
        }) =>
    });

    let (in_tx, in_rx) = mpsc::channel(16);
    let (out_tx, _out_rx) = mpsc::channel(16);
    for v in 0..16 {
        in_tx.send(v).await.unwrap();
    }

    let cancel = CancellationToken::new();
    cancel.cancel();

    let reason = pipe.run_channel(in_rx, out_tx, cancel).await;
    assert_eq!(reason, StopReason::Cancelled);
    assert_eq!(processed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn into_stream_and_run_channel_exact_parity() {
    let inputs = vec![
        vec![1_u32, 2, 3, 4],
        vec![5, 6],
        vec![7, 8, 9, 10, 11],
        vec![12],
    ];

    let make_pipe = || {
        xform!(Vec<u32>, &'static str {
            flat_map(IntoIterator::into_iter) =>
            filter(|x| *x % 3 != 0) =>
            chunk(3) =>
            and_then_async(|batch| async move {
                tokio::task::yield_now().await;
                Ok(batch.into_iter().map(|v| v * 2).collect::<Vec<_>>())
            }) =>
            flat_map(IntoIterator::into_iter) =>
            chunk(4) =>
            map(|w| w.into_iter().sum::<u32>()) =>
        })
    };

    // Drive via `into_stream`
    let mut stream = make_pipe().into_stream(SimpleStream(inputs.clone().into()));
    let mut stream_out = Vec::new();
    while let Some(item) = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await {
        stream_out.push(item);
    }

    // Drive via `run_channel`
    let (in_tx, in_rx) = mpsc::channel(16);
    let (out_tx, mut out_rx) = mpsc::channel(16);
    for batch in inputs {
        in_tx.send(batch).await.unwrap();
    }
    drop(in_tx);

    let reason = make_pipe()
        .run_channel(in_rx, out_tx, CancellationToken::new())
        .await;
    assert_eq!(reason, StopReason::UpstreamClosed);

    let mut channel_out = Vec::new();
    while let Some(item) = out_rx.recv().await {
        channel_out.push(item);
    }

    assert_eq!(stream_out, channel_out);
    assert_eq!(stream_out, vec![Ok(24), Ok(72)]);
}

#[tokio::test]
async fn chunk_timeout_through_then_async_and_pipe_async_in_run_channel() {
    tokio::time::pause();

    let sub = xform!(u32 {
        chunk_timeout(4, Duration::from_millis(80)) =>
    });
    let pipe = xform!(u32 {
        map(|x| x * 10) =>
        pipe_async(sub) =>
    })
    .then_async(xform!(Vec<u32> {
        map(|b| b.into_iter().sum::<u32>()) =>
    }));

    let (in_tx, in_rx) = mpsc::channel(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let cancel = CancellationToken::new();

    let task = tokio::spawn(pipe.run_channel(in_rx, out_tx, cancel));

    in_tx.send(1).await.unwrap();
    in_tx.send(2).await.unwrap();
    tokio::time::advance(Duration::from_millis(80)).await;
    assert_eq!(out_rx.recv().await, Some(Ok(30)));

    drop(in_tx);
    assert_eq!(out_rx.recv().await, None);
    assert_eq!(task.await.unwrap(), StopReason::UpstreamClosed);
}

#[tokio::test]
async fn run_channel_empty_upstream_flushes_reduce_and_precancelled_never_pulls() {
    // Empty upstream flushes `reduce(init)` and exits with `UpstreamClosed`.
    let (in_tx, in_rx) = mpsc::channel::<u32>(4);
    let (out_tx, mut out_rx) = mpsc::channel(4);
    drop(in_tx);

    let reason = xform!(u32 {
        reduce(77_u32, |acc, x| *acc += x) =>
    })
    .run_channel(in_rx, out_tx, CancellationToken::new())
    .await;
    assert_eq!(reason, StopReason::UpstreamClosed);
    assert_eq!(out_rx.recv().await, Some(Ok(77)));
    assert_eq!(out_rx.recv().await, None);

    // Pre-cancelled token exits immediately without consuming buffered items from `rx`.
    let (in_tx, in_rx) = mpsc::channel::<u32>(4);
    let (out_tx, mut out_rx) = mpsc::channel(4);
    in_tx.send(1).await.unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();

    let reason = xform!(u32 {
        map(|_| panic!("must not process item when pre-cancelled")) =>
    })
    .run_channel(in_rx, out_tx, cancel)
    .await;
    assert_eq!(reason, StopReason::Cancelled);
    assert_eq!(out_rx.recv().await, None);
}

#[tokio::test]
async fn run_channel_flush_error_and_downstream_drop_during_flush() {
    // Error raised during final `flush_async` forwards Err and returns `StopReason::Failed`.
    let flush_err_pipe = xform!(u32, &'static str {
        chunk(4) =>
        and_then_async(|batch| async move {
            if batch.len() < 4 {
                Err("flush_failed")
            } else {
                Ok(batch.into_iter().sum::<u32>())
            }
        }) =>
    });
    let (in_tx, in_rx) = mpsc::channel(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    for v in [1_u32, 2, 3, 4, 5] {
        in_tx.send(v).await.unwrap();
    }
    drop(in_tx);

    let reason = flush_err_pipe
        .run_channel(in_rx, out_tx, CancellationToken::new())
        .await;
    assert_eq!(reason, StopReason::Failed);
    assert_eq!(out_rx.recv().await, Some(Ok(10)));
    assert_eq!(out_rx.recv().await, Some(Err("flush_failed")));
    assert_eq!(out_rx.recv().await, None);

    // Downstream receiver dropped before/during `flush_async` returns `DownstreamClosed`.
    let (in_tx, in_rx) = mpsc::channel(4);
    let (out_tx, out_rx) = mpsc::channel(4);
    in_tx.send(10_u32).await.unwrap();
    drop(in_tx);
    drop(out_rx);

    let reason = xform!(u32 {
        chunk(4) =>
    })
    .run_channel(in_rx, out_tx, CancellationToken::new())
    .await;
    assert_eq!(reason, StopReason::DownstreamClosed);

    // `flat_map => and_then_async` failing mid-expansion forwards Err and returns `Failed`.
    let (in_tx, in_rx) = mpsc::channel(4);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    in_tx.send(1_u32).await.unwrap();
    drop(in_tx);
    let reason = xform!(u32, &'static str {
        flat_map(|x| [x, x + 1, x + 2]) =>
        and_then_async(|v| async move {
            if v == 2 { Err("mid_fan_out") } else { Ok(v * 10) }
        }) =>
    })
    .run_channel(in_rx, out_tx, CancellationToken::new())
    .await;
    assert_eq!(reason, StopReason::Failed);
    assert_eq!(out_rx.recv().await, Some(Ok(10)));
    assert_eq!(out_rx.recv().await, Some(Err("mid_fan_out")));
    assert_eq!(out_rx.recv().await, None);
}
