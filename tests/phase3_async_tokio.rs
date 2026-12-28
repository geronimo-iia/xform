//! Phase 3 integration tests: zero-`unsafe` `SafeAsyncStream`, Tokio `run_channel`,
//! biased `CancellationToken` preemption, and time-windowed `chunk_timeout`.

use core::ops::ControlFlow;
use std::time::Duration;

use xform::{AsyncTransducer, StepFlow, xform};

// ============================================================================
// `std`-only `chunk_timeout` direct API tests (compile under default features)
// ============================================================================

#[tokio::test]
async fn chunk_timeout_arms_clears_and_polls_directly() {
    let mut pipe = xform!(u32 {
        chunk_timeout(3, Duration::from_millis(50)) =>
    });

    // Empty pipeline has no armed deadline.
    assert!(pipe.next_deadline().is_none());

    let mut emitted = Vec::new();
    let flow = pipe
        .push_async(1, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(flow, StepFlow::Continue);
    assert_eq!(emitted, Vec::<Vec<u32>>::new());

    // First item armed a deadline.
    let d1 = pipe.next_deadline().expect("deadline armed on 0 -> 1");

    // Second item keeps the original deadline (0 -> 1 only).
    let flow = pipe
        .push_async(2, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(flow, StepFlow::Continue);
    assert_eq!(pipe.next_deadline(), Some(d1));

    // Polling before deadline does not flush.
    let before = d1.checked_sub(Duration::from_millis(1)).unwrap_or(d1);
    if before < d1 {
        let _ = pipe
            .poll_timeout_async(before, |batch| {
                emitted.push(batch);
                async { Ok(ControlFlow::Continue(())) }
            })
            .await
            .unwrap();
        assert_eq!(emitted, Vec::<Vec<u32>>::new());
        assert_eq!(pipe.next_deadline(), Some(d1));
    }

    // Third item hits full batch size -> emits immediately and clears deadline.
    let _ = pipe
        .push_async(3, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(emitted, vec![vec![1, 2, 3]]);
    assert!(pipe.next_deadline().is_none());

    // Buffer a partial batch and flush via `poll_timeout_async` at `deadline`.
    let _ = pipe
        .push_async(10, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    let d2 = pipe.next_deadline().expect("deadline re-armed on 0 -> 1");
    let _ = pipe
        .poll_timeout_async(d2, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(emitted, vec![vec![1, 2, 3], vec![10]]);
    assert!(pipe.next_deadline().is_none());

    // Still usable after mid-stream timeout flush; final `flush_async` drains remainder.
    let _ = pipe
        .push_async(20, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert!(pipe.next_deadline().is_some());
    let _ = pipe
        .flush_async(|batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(emitted, vec![vec![1, 2, 3], vec![10], vec![20]]);
    assert!(pipe.next_deadline().is_none());
}

#[test]
#[should_panic(expected = "chunk_timeout(n, dur) requires n > 0")]
fn chunk_timeout_zero_panics() {
    let _ = xform!(u32 {
        chunk_timeout(0, Duration::from_millis(10)) =>
    });
}

#[tokio::test]
async fn chunk_timeout_min_deadline_forwarded_through_then_and_pipe() {
    let first = xform!(u32 {
        chunk_timeout(2, Duration::from_millis(200)) =>
    });
    let second = xform!(Vec<u32> {
        chunk_timeout(3, Duration::from_millis(50)) =>
    });
    let mut composed = first.then_async(second);
    assert!(composed.next_deadline().is_none());

    let mut out = Vec::new();
    // Push 2 items -> first emits full batch [1, 2] into second (arms 50ms deadline on second).
    for v in [1_u32, 2] {
        let _ = composed
            .push_async(v, |b| {
                out.push(b);
                async { Ok(ControlFlow::Continue(())) }
            })
            .await
            .unwrap();
    }
    let second_dl = composed.next_deadline().expect("second stage armed");

    // Push 1 more item -> arms 200ms deadline on first. Minimum should still be second's 50ms.
    let _ = composed
        .push_async(3, |b| {
            out.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(composed.next_deadline(), Some(second_dl));

    // Expire second's deadline -> flushes [[1, 2]], leaving first's later deadline active.
    let _ = composed
        .poll_timeout_async(second_dl, |b| {
            out.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(out, vec![vec![vec![1, 2]]]);
    let first_dl = composed.next_deadline().expect("first stage still armed");
    assert!(first_dl >= second_dl);

    // Also verify `pipe_async(sub)` inside `xform!`.
    let sub = xform!(u32 {
        chunk_timeout(4, Duration::from_millis(25)) =>
    });
    let mut piped = xform!(u32 {
        map(|x| x + 1) =>
        pipe_async(sub) =>
    });
    let mut piped_out = Vec::new();
    let _ = piped
        .push_async(9, |b| {
            piped_out.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    let pdl = piped.next_deadline().expect("piped chunk_timeout armed");
    let _ = piped
        .poll_timeout_async(pdl + Duration::from_millis(1), |b| {
            piped_out.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(piped_out, vec![vec![10]]);
    assert!(piped.next_deadline().is_none());
}

// ============================================================================
// `futures` feature tests: `SafeAsyncStream` pull adapter
// ============================================================================

#[cfg(feature = "futures")]
mod stream_tests {
    use alloc::collections::VecDeque;
    use core::future::poll_fn;
    use core::pin::{Pin, pin};
    use core::task::{Context, Poll};
    use std::time::Duration;

    extern crate alloc;

    use futures_core::{FusedStream, Stream};
    use xform::{AsyncTransducer, define_transducer, xform};

    /// Minimal upstream stream yielding items with an optional async `Pending` gap between items
    /// to verify `SafeAsyncStream`'s strict `Waker` contract.
    struct VecStream<T> {
        items: VecDeque<T>,
        delay: Option<Duration>,
        sleep: Option<Pin<Box<tokio::time::Sleep>>>,
    }

    impl<T> VecStream<T> {
        fn immediate(items: impl IntoIterator<Item = T>) -> Self {
            Self {
                items: items.into_iter().collect(),
                delay: None,
                sleep: None,
            }
        }

        fn delayed(items: impl IntoIterator<Item = T>, delay: Duration) -> Self {
            Self {
                items: items.into_iter().collect(),
                delay: Some(delay),
                sleep: None,
            }
        }
    }

    impl<T: Unpin> Stream for VecStream<T> {
        type Item = T;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if let Some(mut sleep) = self.sleep.take() {
                match sleep.as_mut().poll(cx) {
                    Poll::Pending => {
                        self.sleep = Some(sleep);
                        return Poll::Pending;
                    }
                    Poll::Ready(()) => {}
                }
            }
            let next = self.items.pop_front();
            if next.is_some()
                && let Some(delay) = self.delay
            {
                self.sleep = Some(Box::pin(tokio::time::sleep(delay)));
            }
            Poll::Ready(next)
        }
    }

    async fn collect_stream<S>(stream: S) -> Vec<S::Item>
    where
        S: Stream,
    {
        let mut stream = pin!(stream);
        let mut out = Vec::new();
        while let Some(item) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
            out.push(item);
        }
        out
    }

    #[tokio::test]
    async fn safe_async_stream_multi_stage_and_delayed_waker() {
        let pipe = xform!(Vec<u32>, &'static str {
            flat_map(IntoIterator::into_iter) =>
            filter(|x| *x % 2 == 0) =>
            chunk(3) =>
            and_then_async(|batch| async move {
                tokio::task::yield_now().await;
                Ok(batch.into_iter().sum::<u32>())
            }) =>
            reduce(0_u32, |acc, sum| *acc += sum) =>
        });

        let upstream = VecStream::delayed(
            vec![vec![1, 2, 3, 4], vec![5, 6, 7, 8], vec![9, 10]],
            Duration::from_millis(1),
        );

        let mut stream = pipe.into_stream(upstream);
        assert!(!stream.is_terminated());
        let first = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await;
        assert_eq!(first, Some(Ok(30)));
        let end = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await;
        assert_eq!(end, None);
        assert!(stream.is_terminated());
        // Polling after termination remains fused `None`.
        assert_eq!(
            poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await,
            None
        );
    }

    #[tokio::test]
    async fn safe_async_stream_source_done_flushes_downstream_reduce() {
        let pipe = xform!(u32 {
            take(3) =>
            reduce(0_u32, |acc, x| *acc += x) =>
        });

        let out =
            collect_stream(pipe.into_stream(VecStream::immediate([10, 20, 30, 40, 50]))).await;
        assert_eq!(out, vec![Ok(60)]);
    }

    #[tokio::test]
    async fn safe_async_stream_error_short_circuits_cleanly() {
        let pipe = xform!(u32, &'static str {
            and_then_async(|x| async move {
                if x == 3 {
                    Err("bad-3")
                } else {
                    Ok(x * 10)
                }
            }) =>
        });

        let mut stream = pipe.into_stream(VecStream::immediate([1, 2, 3, 4, 5]));
        let mut out = Vec::new();
        while let Some(item) = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await {
            out.push(item);
        }
        assert_eq!(out, vec![Ok(10), Ok(20), Err("bad-3")]);
        assert!(stream.is_terminated());
    }

    define_transducer! {
        async fn async_doubler(): u32 => u32 {
            map_async(|x| async move { x * 2 }) =>
        }
    }

    #[tokio::test]
    async fn safe_async_stream_works_with_define_transducer_and_then_async() {
        let composed = async_doubler().then_async(xform!(u32 {
            chunk(2) =>
        }));
        let out = collect_stream(composed.into_stream(VecStream::immediate([1, 2, 3, 4, 5]))).await;
        assert_eq!(out, vec![Ok(vec![2, 4]), Ok(vec![6, 8]), Ok(vec![10])]);
    }
}

// ============================================================================
// `tokio` feature tests: `run_channel`, preemption, backpressure, `chunk_timeout`, parity
// ============================================================================

#[cfg(feature = "tokio")]
mod tokio_channel_tests {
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
}

#[allow(unused_extern_crates)]
mod no_implicit_prelude_phase3_hygiene {
    #![no_implicit_prelude]

    extern crate std;
    extern crate tokio;
    extern crate xform;

    #[::core::prelude::v1::test]
    fn chunk_timeout_compiles_without_implicit_prelude() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("rt");
        rt.block_on(async {
            let mut pipe = xform::xform!(u32 {
                ["win"] chunk_timeout(2, ::std::time::Duration::from_millis(10)) =>
            });
            let mut out = ::std::vec::Vec::new();
            let _ = xform::AsyncTransducer::push_async(&mut pipe, 7, |b| {
                out.push(b);
                async { ::core::result::Result::Ok(::core::ops::ControlFlow::Continue(())) }
            })
            .await;
            let dl = xform::AsyncTransducer::next_deadline(&pipe).expect("armed");
            let _ = xform::AsyncTransducer::poll_timeout_async(&mut pipe, dl, |b| {
                out.push(b);
                async { ::core::result::Result::Ok(::core::ops::ControlFlow::Continue(())) }
            })
            .await;
            ::core::assert_eq!(out, ::std::vec![::std::vec![7]]);
        });
    }
}
