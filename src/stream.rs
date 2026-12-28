//! Zero-`unsafe` [`futures_core::Stream`] pull adapter ([`SafeAsyncStream`]) for
//! [`AsyncTransducer`].
//!
//! [`SafeAsyncStream`] drives an [`AsyncTransducer`] against an upstream [`Stream`] inside a
//! single heap-pinned driver future paired with a 1-item `YieldSlot`:
//! - `#![forbid(unsafe_code)]` — zero `unsafe`, zero TLS raw pointers, zero proc-macros
//! - 1 `Box::pin` allocation per stream, 0 allocations per yielded item
//! - Executor-agnostic (no background tasks, no `tokio::spawn`)
//! - Strict [`Waker`](core::task::Waker) contract: every `Poll::Pending` returned by
//!   [`Stream::poll_next`] originates from an inner future that registered the caller's waker

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::future::{Future, poll_fn};
use core::marker::PhantomData;
use core::ops::ControlFlow;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};
use std::sync::{Mutex, PoisonError};

use futures_core::{FusedStream, Stream};

use crate::traits::{AsyncTransducer, StepFlow};

/// Single-slot handoff channel between the fused driver future and [`SafeAsyncStream::poll_next`].
struct YieldSlot<T> {
    item: Mutex<Option<T>>,
}

impl<T> YieldSlot<T> {
    fn new() -> Self {
        Self {
            item: Mutex::new(None),
        }
    }

    fn put(&self, value: T) {
        let mut guard = self.item.lock().unwrap_or_else(PoisonError::into_inner);
        debug_assert!(
            guard.is_none(),
            "SafeAsyncStream YieldSlot overwritten before harvest"
        );
        *guard = Some(value);
    }

    fn take(&self) -> Option<T> {
        let mut guard = self.item.lock().unwrap_or_else(PoisonError::into_inner);
        guard.take()
    }
}

/// One-shot suspension future that yields control back to [`SafeAsyncStream::poll_next`] exactly
/// once so the freshly deposited item in [`YieldSlot`] can be harvested immediately.
struct YieldFuture<E> {
    yielded: bool,
    _err: PhantomData<fn() -> E>,
}

impl<E> YieldFuture<E> {
    const fn new() -> Self {
        Self {
            yielded: false,
            _err: PhantomData,
        }
    }
}

impl<E> Future for YieldFuture<E> {
    type Output = Result<ControlFlow<()>, E>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.yielded {
            Poll::Ready(Ok(ControlFlow::Continue(())))
        } else {
            self.yielded = true;
            Poll::Pending
        }
    }
}

/// 100% safe, executor-agnostic [`futures_core::Stream`] adapter driving an [`AsyncTransducer`].
///
/// Created via [`AsyncTransducer::into_stream`] or [`into_stream`].
#[must_use = "streams do nothing unless polled"]
pub struct SafeAsyncStream<T> {
    slot: Arc<YieldSlot<T>>,
    driver: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
}

impl<T> core::fmt::Debug for SafeAsyncStream<T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SafeAsyncStream")
            .field("active", &self.driver.is_some())
            .finish_non_exhaustive()
    }
}

impl<T> Stream for SafeAsyncStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(driver) = self.driver.as_mut() else {
            return Poll::Ready(None);
        };

        match driver.as_mut().poll(cx) {
            Poll::Pending => {
                if let Some(item) = self.slot.take() {
                    Poll::Ready(Some(item))
                } else {
                    Poll::Pending
                }
            }
            Poll::Ready(()) => {
                self.driver = None;
                if let Some(item) = self.slot.take() {
                    Poll::Ready(Some(item))
                } else {
                    Poll::Ready(None)
                }
            }
        }
    }
}

impl<T> FusedStream for SafeAsyncStream<T> {
    #[inline]
    fn is_terminated(&self) -> bool {
        self.driver.is_none()
    }
}

/// Adapts an [`AsyncTransducer`] and an upstream [`futures_core::Stream`] into a
/// [`SafeAsyncStream`].
///
/// Automatically runs [`AsyncTransducer::flush_async`] when `upstream` ends cleanly or when an
/// internal stage signals [`StepFlow::SourceDone`] (such as `take(N)`). Errors are yielded as a
/// terminal `Err(e)` item before ending the stream.
///
/// # Example
///
/// ```
/// # #[cfg(feature = "tokio")]
/// # fn main() {
/// # let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// # rt.block_on(async {
/// use futures_util::stream::{self, StreamExt as _};
/// use xform::{AsyncTransducer, xform};
///
/// let pipe = xform!(u32 {
///     map_async(|x| async move { x * 2 }) =>
///     chunk(2) =>
/// });
///
/// let out: Vec<_> = pipe.into_stream(stream::iter([1, 2, 3])).collect().await;
/// assert_eq!(out, vec![Ok(vec![2, 4]), Ok(vec![6])]);
/// # });
/// # }
/// # #[cfg(not(feature = "tokio"))]
/// # fn main() {}
/// ```
pub fn into_stream<T, In, St>(
    mut transducer: T,
    upstream: St,
) -> SafeAsyncStream<Result<T::Out, T::Err>>
where
    T: AsyncTransducer<In> + 'static,
    In: Send + 'static,
    St: Stream<Item = In> + Send + 'static,
{
    let slot = Arc::new(YieldSlot::new());
    let driver_slot = Arc::clone(&slot);

    let driver = Box::pin(async move {
        let mut upstream = pin!(upstream);

        let yield_ok = |item: T::Out| {
            driver_slot.put(Ok(item));
            YieldFuture::<T::Err>::new()
        };

        loop {
            let Some(input) = poll_fn(|cx| upstream.as_mut().poll_next(cx)).await else {
                break;
            };

            match transducer.push_async(input, yield_ok).await {
                Ok(StepFlow::Continue) => {}
                Ok(StepFlow::SourceDone) => break,
                Ok(StepFlow::SinkClosed) => return,
                Err(err) => {
                    driver_slot.put(Err(err));
                    let _ = YieldFuture::<()>::new().await;
                    return;
                }
            }
        }

        if let Err(err) = transducer.flush_async(yield_ok).await {
            driver_slot.put(Err(err));
            let _ = YieldFuture::<()>::new().await;
        }
    });

    SafeAsyncStream {
        slot,
        driver: Some(driver),
    }
}
