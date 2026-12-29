//! Asynchronous monadic transducer trait.

use alloc::vec::Vec;
use core::future::{Future, ready};
use core::ops::ControlFlow;

use crate::compose::Then;

use super::{AsyncSink, StepFlow};

/// Asynchronous monadic transducer supporting `.await` suspension, fallible short-circuiting,
/// cascading async flushes, and optional deadline-driven windowing.
///
/// # Cancel Safety
///
/// - **Task-level cancellation** (such as [`AsyncTransducer::run_channel`] firing its
///   `CancellationToken`) drops the entire transducer cleanly and is 100% memory-safe and
///   leak-free.
/// - **Reusable `&mut self` callers** driving [`push_async`](Self::push_async),
///   [`flush_async`](Self::flush_async), or [`poll_timeout_async`](Self::poll_timeout_async)
///   directly must **not** cancel/drop an in-flight future mid-`.await` if they intend to keep
///   feeding the same stateful transducer without loss, because an item already popped from a
///   `chunk` buffer or expanded in a `flat_map` loop before the `.await` point lives inside the
///   dropped future frame. For recoverable per-item timeouts, apply `tokio::time::timeout` inside
///   `and_then_async`.
///
/// # Example
///
/// ```
/// # #[cfg(feature = "tokio")]
/// # fn main() {
/// # let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// # rt.block_on(async {
/// use xform::{AsyncTransducer, xform};
///
/// let pipe = xform!(u32, &'static str {
///     and_then_async(|x| async move {
///         if x == 0 { Err("zero") } else { Ok(x * 10) }
///     }) =>
/// });
///
/// assert_eq!(pipe.collect_async([1, 2, 3]).await, Ok(vec![10, 20, 30]));
/// # });
/// # }
/// # #[cfg(not(feature = "tokio"))]
/// # fn main() {}
/// ```
pub trait AsyncTransducer<In>: Sized + Send {
    /// Output item type emitted downstream.
    type Out: Send;
    /// Error type produced by fallible stages or the downstream sink.
    type Err: Send;

    /// Pushes a single input item asynchronously through the fused pipeline.
    fn push_async<F, Fut>(
        &mut self,
        val: In,
        on_item: F,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send;

    /// Flushes any buffered state asynchronously when upstream closes cleanly or a stage
    /// returns [`StepFlow::SourceDone`].
    fn flush_async<F, Fut>(
        &mut self,
        on_item: F,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send;

    /// Internal-iteration async driver over an [`IntoIterator`] upstream source.
    fn drive_async<I, F, Fut>(
        &mut self,
        upstream: I,
        mut on_item: F,
    ) -> impl Future<Output = Result<(), Self::Err>> + Send
    where
        I: IntoIterator<Item = In> + Send,
        I::IntoIter: Send,
        In: Send,
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
    {
        async move {
            for item in upstream {
                match self.push_async(item, &mut on_item).await? {
                    StepFlow::Continue => {}
                    StepFlow::SourceDone => {
                        let _ = self.flush_async(&mut on_item).await?;
                        return Ok(());
                    }
                    StepFlow::SinkClosed => return Ok(()),
                }
            }
            let _ = self.flush_async(&mut on_item).await?;
            Ok(())
        }
    }

    /// Asynchronously drains `upstream` and flushes remaining state into a [`Vec<Self::Out>`].
    fn collect_async<I>(
        mut self,
        upstream: I,
    ) -> impl Future<Output = Result<Vec<Self::Out>, Self::Err>> + Send
    where
        I: IntoIterator<Item = In> + Send,
        I::IntoIter: Send,
        In: Send,
    {
        async move {
            let mut out = Vec::new();
            self.drive_async(upstream, |item| {
                out.push(item);
                ready(Ok(ControlFlow::Continue(())))
            })
            .await?;
            Ok(out)
        }
    }

    /// Composes `self` followed by `next` into a unified [`Then<Self, Next>`] async transducer.
    #[inline]
    fn then_async<Next>(self, next: Next) -> Then<Self, Next>
    where
        Next: AsyncTransducer<Self::Out, Err = Self::Err>,
    {
        Then::new(self, next)
    }

    /// Adapts `self` and an upstream [`futures_core::Stream`] into a zero-`unsafe`
    /// [`SafeAsyncStream`](crate::SafeAsyncStream).
    ///
    /// Automatically runs [`flush_async`](Self::flush_async) when `upstream` ends cleanly or an
    /// internal stage returns [`StepFlow::SourceDone`].
    #[cfg(feature = "futures")]
    fn into_stream<St>(
        self,
        upstream: St,
    ) -> crate::stream::SafeAsyncStream<Result<Self::Out, Self::Err>>
    where
        Self: 'static,
        In: Send + 'static,
        St: futures_core::Stream<Item = In> + Send + 'static,
    {
        crate::stream::into_stream(self, upstream)
    }

    /// Drives `self` between bounded Tokio [`mpsc`](tokio::sync::mpsc) channels under biased
    /// [`CancellationToken`](tokio_util::sync::CancellationToken) preemption and deadline-driven
    /// `chunk_timeout` flushing.
    #[cfg(feature = "tokio")]
    fn run_channel(
        self,
        rx: tokio::sync::mpsc::Receiver<In>,
        tx: tokio::sync::mpsc::Sender<Result<Self::Out, Self::Err>>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> impl Future<Output = crate::channel::StopReason> + Send
    where
        In: Send,
    {
        crate::channel::run_channel(self, rx, tx, cancel)
    }

    /// Optional earliest timer deadline for time-windowed stages (`chunk_timeout`).
    #[cfg(feature = "std")]
    fn next_deadline(&self) -> Option<std::time::Instant> {
        None
    }

    /// Flushes any time-windowed stages whose deadline is `<= now`.
    #[cfg(feature = "std")]
    fn poll_timeout_async<F, Fut>(
        &mut self,
        _now: std::time::Instant,
        _on_item: F,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
    {
        async { Ok(StepFlow::Continue) }
    }

    /// Internal lending-sink timeout poll path overridden by [`Then`] and `chunk_timeout`.
    #[cfg(feature = "std")]
    #[doc(hidden)]
    fn __poll_timeout_sink_async<S>(
        &mut self,
        now: std::time::Instant,
        sink: &mut S,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        S: AsyncSink<Self::Out, Err = Self::Err>,
    {
        async move {
            let mut buf = Vec::new();
            let flow = self
                .poll_timeout_async(now, |item| {
                    buf.push(item);
                    ready(Ok(ControlFlow::Continue(())))
                })
                .await?;
            for item in buf {
                if let ControlFlow::Break(()) = sink.emit(item).await? {
                    return Ok(StepFlow::SinkClosed);
                }
            }
            Ok(flow)
        }
    }

    /// Internal lending-sink push path overridden by macro-generated pipelines and [`Then`].
    #[doc(hidden)]
    fn __push_sink_async<S>(
        &mut self,
        val: In,
        sink: &mut S,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        In: Send,
        S: AsyncSink<Self::Out, Err = Self::Err>,
    {
        async move {
            let mut buf = Vec::new();
            let flow = self
                .push_async(val, |item| {
                    buf.push(item);
                    ready(Ok(ControlFlow::Continue(())))
                })
                .await?;
            for item in buf {
                if let ControlFlow::Break(()) = sink.emit(item).await? {
                    return Ok(StepFlow::SinkClosed);
                }
            }
            Ok(flow)
        }
    }

    /// Internal lending-sink flush path overridden by macro-generated pipelines and [`Then`].
    #[doc(hidden)]
    fn __flush_sink_async<S>(
        &mut self,
        sink: &mut S,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        S: AsyncSink<Self::Out, Err = Self::Err>,
    {
        async move {
            let mut buf = Vec::new();
            let flow = self
                .flush_async(|item| {
                    buf.push(item);
                    ready(Ok(ControlFlow::Continue(())))
                })
                .await?;
            for item in buf {
                if let ControlFlow::Break(()) = sink.emit(item).await? {
                    return Ok(StepFlow::SinkClosed);
                }
            }
            Ok(flow)
        }
    }
}
