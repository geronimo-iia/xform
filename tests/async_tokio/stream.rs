//! `SafeAsyncStream` pull adapter tests (feature-gated `futures`).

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

    let out = collect_stream(pipe.into_stream(VecStream::immediate([10, 20, 30, 40, 50]))).await;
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

#[tokio::test]
async fn safe_async_stream_empty_upstream_flat_map_and_flush_error() {
    // Empty upstream: `chunk` emits nothing, `reduce` emits `init` once.
    let empty_chunk = collect_stream(
        xform!(u32 { chunk(3) => }).into_stream(VecStream::immediate(core::iter::empty::<u32>())),
    )
    .await;
    assert_eq!(
        empty_chunk,
        Vec::<Result<Vec<u32>, core::convert::Infallible>>::new()
    );

    let empty_reduce = collect_stream(
        xform!(u32 { reduce(99_u32, |a, x| *a += x) => })
            .into_stream(VecStream::immediate(core::iter::empty::<u32>())),
    )
    .await;
    assert_eq!(empty_reduce, vec![Ok(99)]);

    // `flat_map` producing multiple items per upstream item drains buffered queue cleanly.
    let expanded = collect_stream(
        xform!(u32 {
            flat_map(|x| [x, x * 10, x * 100]) =>
        })
        .into_stream(VecStream::immediate([1_u32, 2])),
    )
    .await;
    assert_eq!(
        expanded,
        vec![Ok(1), Ok(10), Ok(100), Ok(2), Ok(20), Ok(200)]
    );

    // Error during final `flush_async` (on the partial remainder batch) yields Err then terminates.
    let flush_err_pipe = xform!(u32, &'static str {
        chunk(4) =>
        and_then_async(|batch| async move {
            if batch.len() < 4 {
                Err("partial_flush_err")
            } else {
                Ok(batch.into_iter().sum::<u32>())
            }
        }) =>
    });
    let mut stream = flush_err_pipe.into_stream(VecStream::immediate([1, 2, 3, 4, 5]));
    let mut out = Vec::new();
    while let Some(item) = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await {
        out.push(item);
    }
    assert_eq!(out, vec![Ok(10), Err("partial_flush_err")]);
    assert!(stream.is_terminated());
    assert_eq!(
        poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await,
        None
    );
}
