//! Core synchronous and asynchronous transducer traits, step control flow, and macro witnesses.

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::future::{Future, ready};
use core::marker::PhantomData;
use core::ops::ControlFlow;

use crate::compose::{Piped, Then};

/// Internal step control-flow signal distinguishing stage exhaustion from downstream closure.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum StepFlow {
    /// Ready for more upstream items.
    Continue,
    /// An internal stage (such as `take` or `take_while`) exhausted upstream;
    /// downstream buffered accumulators still flush cleanly before stopping.
    SourceDone,
    /// The terminal downstream consumer closed or returned [`ControlFlow::Break`];
    /// execution aborts immediately without flushing.
    SinkClosed,
}

impl StepFlow {
    /// Maps a user-facing sink [`ControlFlow`] into [`StepFlow`].
    #[inline]
    pub const fn from_sink(flow: ControlFlow<()>) -> Self {
        match flow {
            ControlFlow::Continue(()) => Self::Continue,
            ControlFlow::Break(()) => Self::SinkClosed,
        }
    }

    /// Converts [`StepFlow`] into a standard [`ControlFlow`].
    #[inline]
    pub const fn into_control_flow(self) -> ControlFlow<()> {
        match self {
            Self::Continue => ControlFlow::Continue(()),
            Self::SourceDone | Self::SinkClosed => ControlFlow::Break(()),
        }
    }

    /// Returns `true` when the pipeline can accept more upstream items.
    #[inline]
    #[must_use]
    pub const fn is_continue(self) -> bool {
        matches!(self, Self::Continue)
    }
}

impl From<ControlFlow<()>> for StepFlow {
    #[inline]
    fn from(flow: ControlFlow<()>) -> Self {
        Self::from_sink(flow)
    }
}

impl From<StepFlow> for ControlFlow<()> {
    #[inline]
    fn from(flow: StepFlow) -> Self {
        flow.into_control_flow()
    }
}

/// Lending asynchronous item sink enabling zero-allocation lockstep composition across `.await`
/// points without `AsyncFnMut` HRTB `Send` limitations.
#[doc(hidden)]
pub trait AsyncSink<Item>: Send {
    type Err: Send;

    fn emit(
        &mut self,
        item: Item,
    ) -> impl Future<Output = Result<ControlFlow<()>, Self::Err>> + Send;
}

/// Adapter wrapping a user-facing `FnMut(Item) -> Fut` closure into an [`AsyncSink`].
#[doc(hidden)]
pub struct FnSink<F, Err> {
    f: F,
    _err: PhantomData<fn() -> Err>,
}

impl<F, Err> FnSink<F, Err> {
    #[inline]
    #[must_use]
    pub const fn new(f: F) -> Self {
        Self {
            f,
            _err: PhantomData,
        }
    }
}

impl<Item: Send, Err: Send, F, Fut> AsyncSink<Item> for FnSink<F, Err>
where
    F: FnMut(Item) -> Fut + Send,
    Fut: Future<Output = Result<ControlFlow<()>, Err>> + Send,
{
    type Err = Err;

    #[inline]
    fn emit(
        &mut self,
        item: Item,
    ) -> impl Future<Output = Result<ControlFlow<()>, Self::Err>> + Send {
        (self.f)(item)
    }
}

/// Synchronous monadic transducer transforming `In` items into `0..N` `Self::Out` items
/// with short-circuiting [`StepFlow`] and fallible `Self::Err` propagation.
///
/// Pipelines built with [`xform!`](crate::xform) or [`define_transducer!`](crate::define_transducer)
/// that contain no async-only operators automatically implement both `SyncTransducer` and
/// [`AsyncTransducer`].
///
/// # Example
///
/// ```
/// use core::ops::ControlFlow;
/// use xform::{StepFlow, SyncTransducer, xform};
///
/// let mut pipe = xform!(u32 {
///     filter(|x| *x % 2 == 0) =>
///     chunk(2) =>
/// });
///
/// let mut out = Vec::new();
/// for item in [1, 2, 3, 4, 5, 6] {
///     let flow = pipe
///         .push_sync(item, |batch| {
///             out.push(batch);
///             Ok(ControlFlow::Continue(()))
///         })
///         .unwrap();
///     assert_eq!(flow, StepFlow::Continue);
/// }
/// let _ = pipe
///     .flush_sync(|batch| {
///         out.push(batch);
///         Ok(ControlFlow::Continue(()))
///     })
///     .unwrap();
/// assert_eq!(out, vec![vec![2, 4], vec![6]]);
/// ```
pub trait SyncTransducer<In>: Sized {
    /// Output item type emitted downstream.
    type Out;
    /// Error type produced by fallible stages or the downstream sink.
    type Err;

    /// Pushes a single input item through the fused pipeline.
    ///
    /// # Errors
    ///
    /// Returns `Err(Self::Err)` if any fallible stage or `on_item` returns an error.
    fn push_sync<F>(&mut self, val: In, on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>;

    /// Flushes any buffered state when upstream closes cleanly or a stage returns
    /// [`StepFlow::SourceDone`].
    ///
    /// # Errors
    ///
    /// Returns `Err(Self::Err)` if any flushing stage or `on_item` returns an error.
    fn flush_sync<F>(&mut self, on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>;

    /// Internal-iteration pull driver that drains `upstream` and flushes cleanly on completion.
    ///
    /// # Errors
    ///
    /// Returns `Err(Self::Err)` immediately if any stage or `on_item` fails.
    fn drive_sync<I, F>(&mut self, upstream: I, mut on_item: F) -> Result<(), Self::Err>
    where
        I: IntoIterator<Item = In>,
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
    {
        for item in upstream {
            match self.push_sync(item, &mut on_item)? {
                StepFlow::Continue => {}
                StepFlow::SourceDone => {
                    let _ = self.flush_sync(&mut on_item)?;
                    return Ok(());
                }
                StepFlow::SinkClosed => return Ok(()),
            }
        }
        let _ = self.flush_sync(&mut on_item)?;
        Ok(())
    }

    /// External-iteration pull driver returning a zero-box [`Iterator`].
    fn into_iter_sync<I>(self, upstream: I) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
    where
        I: IntoIterator<Item = In>;

    /// Drains `upstream` and flushes remaining state into a [`Vec<Self::Out>`].
    ///
    /// # Errors
    ///
    /// Returns `Err(Self::Err)` immediately if any stage fails.
    fn collect_sync<I>(mut self, upstream: I) -> Result<Vec<Self::Out>, Self::Err>
    where
        I: IntoIterator<Item = In>,
    {
        let mut out = Vec::new();
        self.drive_sync(upstream, |item| {
            out.push(item);
            Ok(ControlFlow::Continue(()))
        })?;
        Ok(out)
    }

    /// Composes `self` followed by `next` into a unified [`Then<Self, Next>`] transducer.
    #[inline]
    fn then<Next>(self, next: Next) -> Then<Self, Next>
    where
        Next: SyncTransducer<Self::Out, Err = Self::Err>,
    {
        Then::new(self, next)
    }

    /// Internal fallible-upstream pull adapter used by [`Then::into_iter_sync`] for zero-box
    /// lazy composition. Overridden with a zero-allocation state machine by all macro-generated
    /// pipelines.
    #[doc(hidden)]
    fn __into_try_iter_sync<I>(
        mut self,
        upstream: I,
    ) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
    where
        I: IntoIterator<Item = Result<In, Self::Err>>,
    {
        let mut up = upstream.into_iter();
        let mut buf: VecDeque<Result<Self::Out, Self::Err>> = VecDeque::new();
        let mut source_done = false;
        let mut flushed = false;
        let mut done = false;

        core::iter::from_fn(move || {
            loop {
                if let Some(res) = buf.pop_front() {
                    if res.is_err() {
                        done = true;
                    }
                    return Some(res);
                }
                if done {
                    return None;
                }
                if !source_done {
                    match up.next() {
                        Some(Ok(val)) => {
                            match self.push_sync(val, |item| {
                                buf.push_back(Ok(item));
                                Ok(ControlFlow::Continue(()))
                            }) {
                                Ok(StepFlow::Continue) => {}
                                Ok(StepFlow::SourceDone) => {
                                    source_done = true;
                                }
                                Ok(StepFlow::SinkClosed) => {
                                    done = true;
                                }
                                Err(err) => {
                                    buf.push_back(Err(err));
                                }
                            }
                            continue;
                        }
                        Some(Err(err)) => {
                            done = true;
                            return Some(Err(err));
                        }
                        None => {
                            source_done = true;
                        }
                    }
                }
                if !flushed {
                    flushed = true;
                    if let Err(err) = self.flush_sync(|item| {
                        buf.push_back(Ok(item));
                        Ok(ControlFlow::Continue(()))
                    }) {
                        buf.push_back(Err(err));
                    }
                    continue;
                }
                done = true;
                return None;
            }
        })
    }
}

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

// ============================================================================
// Hidden Macro Runtime Storage & Closure Type-Inference Witnesses
// ============================================================================

/// Flat zero-overhead storage pairing right-nested captured closures (`ops`)
/// with hoisted mutable stage state (`state`).
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct Fused<Ops, State> {
    pub ops: Ops,
    pub state: State,
}

/// Returns the current monotonic [`std::time::Instant`], aligned with Tokio's virtual clock
/// when `feature = "tokio"` is active so `tokio::time::pause()` / `advance()` work
/// deterministically.
#[cfg(all(feature = "std", feature = "tokio"))]
#[doc(hidden)]
#[inline]
#[must_use]
pub fn now_instant() -> std::time::Instant {
    tokio::time::Instant::now().into_std()
}

/// Returns the current monotonic [`std::time::Instant`].
#[cfg(all(feature = "std", not(feature = "tokio")))]
#[doc(hidden)]
#[inline]
#[must_use]
pub fn now_instant() -> std::time::Instant {
    std::time::Instant::now()
}

/// Returns a typed `None` sub-iterator slot matching a `flat_map` closure's `IntoIter` type.
#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn none_iter_for<A, It, F>(_f: &F) -> Option<It::IntoIter>
where
    F: FnMut(A) -> It,
    It: IntoIterator,
{
    None
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_map<A, B, F>(f: F) -> F
where
    F: FnMut(A) -> B,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_filter<A, F>(f: F) -> F
where
    F: FnMut(&A) -> bool,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_take_while<A, F>(f: F) -> F
where
    F: FnMut(&A) -> bool,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_skip_while<A, F>(f: F) -> F
where
    F: FnMut(&A) -> bool,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_filter_map<A, B, F>(f: F) -> F
where
    F: FnMut(A) -> Option<B>,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_inspect<A, F>(f: F) -> F
where
    F: FnMut(&A),
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_try_map<Err, A, B, F>(f: F) -> F
where
    F: FnMut(A) -> Result<B, Err>,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_try_filter<Err, A, F>(f: F) -> F
where
    F: FnMut(&A) -> Result<bool, Err>,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_flat_map<A, It, F>(f: F) -> F
where
    F: FnMut(A) -> It,
    It: IntoIterator,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_scan<Acc, A, B, F>(f: F) -> F
where
    F: FnMut(&mut Acc, A) -> B,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_reduce<Acc, A, F>(f: F) -> F
where
    F: FnMut(&mut Acc, A),
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_map_async<A, B, Fut, F>(f: F) -> F
where
    F: FnMut(A) -> Fut + Send,
    Fut: Future<Output = B> + Send,
    B: Send,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_and_then_async<Err, A, B, Fut, F>(f: F) -> F
where
    F: FnMut(A) -> Fut + Send,
    Fut: Future<Output = Result<B, Err>> + Send,
    B: Send,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_filter_map_async<A, B, Fut, F>(f: F) -> F
where
    F: FnMut(A) -> Fut + Send,
    Fut: Future<Output = Option<B>> + Send,
    B: Send,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_try_filter_map_async<Err, A, B, Fut, F>(f: F) -> F
where
    F: FnMut(A) -> Fut + Send,
    Fut: Future<Output = Result<Option<B>, Err>> + Send,
    B: Send,
{
    f
}

/// Reverses a left-nested builder tuple `((((), A), B), C)` into a right-nested
/// `(A, (B, (C, ())))` tuple matching `@nested_ty` and `@slot`.
#[doc(hidden)]
pub trait RevInto<Acc> {
    type Out;
    fn rev_into(self, acc: Acc) -> Self::Out;
}

impl<Acc> RevInto<Acc> for () {
    type Out = Acc;

    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn rev_into(self, acc: Acc) -> Self::Out {
        acc
    }
}

impl<Init, Last, Acc> RevInto<Acc> for (Init, Last)
where
    Init: RevInto<(Last, Acc)>,
{
    type Out = Init::Out;

    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn rev_into(self, acc: Acc) -> Self::Out {
        self.0.rev_into((self.1, acc))
    }
}

/// Left-to-right method-chained builder giving closures concrete parameter types at every stage
/// (just like `Iterator` combinator chains) before producing a right-nested [`Fused`] layout.
#[doc(hidden)]
pub struct FusedBuilder<In, Cur, Err, Ops, State> {
    ops: Ops,
    state: State,
    _marker: PhantomData<fn(In) -> (Cur, Err)>,
}

impl<In, Err> FusedBuilder<In, In, Err, (), ()> {
    #[inline(always)]
    #[allow(clippy::inline_always)]
    #[must_use]
    pub const fn new() -> Self {
        Self {
            ops: (),
            state: (),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    #[must_use]
    pub const fn from_marker(_m: PhantomData<fn() -> (In, Err)>) -> Self {
        Self::new()
    }
}

impl<In, Err> Default for FusedBuilder<In, In, Err, (), ()> {
    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn default() -> Self {
        Self::new()
    }
}

#[allow(clippy::type_complexity)]
impl<In, Cur, Err, Ops, State> FusedBuilder<In, Cur, Err, Ops, State> {
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn map<Next, F>(self, f: F) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Next,
    {
        let f = check_map::<Cur, Next, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn filter<F>(self, f: F) -> FusedBuilder<In, Cur, Err, (Ops, F), State>
    where
        F: FnMut(&Cur) -> bool,
    {
        let f = check_filter::<Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn filter_map<Next, F>(self, f: F) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Option<Next>,
    {
        let f = check_filter_map::<Cur, Next, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn inspect<F>(self, f: F) -> FusedBuilder<In, Cur, Err, (Ops, F), State>
    where
        F: FnMut(&Cur),
    {
        let f = check_inspect::<Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn try_map<Next, F>(self, f: F) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Result<Next, Err>,
    {
        let f = check_try_map::<Err, Cur, Next, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn try_filter<F>(self, f: F) -> FusedBuilder<In, Cur, Err, (Ops, F), State>
    where
        F: FnMut(&Cur) -> Result<bool, Err>,
    {
        let f = check_try_filter::<Err, Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn flat_map<It, F>(
        self,
        f: F,
    ) -> FusedBuilder<In, It::Item, Err, (Ops, F), (State, Option<It::IntoIter>)>
    where
        F: FnMut(Cur) -> It,
        It: IntoIterator,
    {
        let f = check_flat_map::<Cur, It, F>(f);
        let slot = none_iter_for::<Cur, It, F>(&f);
        FusedBuilder {
            ops: (self.ops, f),
            state: (self.state, slot),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn flatten(self) -> FusedBuilder<In, Cur::Item, Err, Ops, (State, Option<Cur::IntoIter>)>
    where
        Cur: IntoIterator,
    {
        FusedBuilder {
            ops: self.ops,
            state: (self.state, None),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn take(self, n: usize) -> FusedBuilder<In, Cur, Err, Ops, (State, usize)> {
        FusedBuilder {
            ops: self.ops,
            state: (self.state, n),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn skip(self, n: usize) -> FusedBuilder<In, Cur, Err, Ops, (State, usize)> {
        FusedBuilder {
            ops: self.ops,
            state: (self.state, n),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn take_while<F>(self, f: F) -> FusedBuilder<In, Cur, Err, (Ops, F), (State, bool)>
    where
        F: FnMut(&Cur) -> bool,
    {
        let f = check_take_while::<Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: (self.state, true),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn skip_while<F>(self, f: F) -> FusedBuilder<In, Cur, Err, (Ops, F), (State, bool)>
    where
        F: FnMut(&Cur) -> bool,
    {
        let f = check_skip_while::<Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: (self.state, true),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn enumerate(self) -> FusedBuilder<In, (usize, Cur), Err, Ops, (State, usize)> {
        FusedBuilder {
            ops: self.ops,
            state: (self.state, 0),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn dedup(self) -> FusedBuilder<In, Cur, Err, Ops, (State, Option<Cur>)>
    where
        Cur: PartialEq + Clone,
    {
        FusedBuilder {
            ops: self.ops,
            state: (self.state, None),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn scan<Acc, Next, F>(
        self,
        init: Acc,
        f: F,
    ) -> FusedBuilder<In, Next, Err, (Ops, F), (State, Acc)>
    where
        F: FnMut(&mut Acc, Cur) -> Next,
    {
        let f = check_scan::<Acc, Cur, Next, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: (self.state, init),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn reduce<Acc, F>(
        self,
        init: Acc,
        f: F,
    ) -> FusedBuilder<In, Acc, Err, (Ops, F), (State, Option<Acc>)>
    where
        F: FnMut(&mut Acc, Cur),
    {
        let f = check_reduce::<Acc, Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: (self.state, Some(init)),
            _marker: PhantomData,
        }
    }

    /// Appends a fixed-size `chunk(n)` stage that flushes partial remainders on completion.
    ///
    /// # Panics
    ///
    /// Panics if `n == 0`.
    #[track_caller]
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn chunk(
        self,
        n: usize,
    ) -> FusedBuilder<In, Vec<Cur>, Err, (Ops, usize), (State, Option<Vec<Cur>>)> {
        assert!(n > 0, "xform!: chunk(n) requires n > 0");
        FusedBuilder {
            ops: (self.ops, n),
            state: (self.state, Some(Vec::new())),
            _marker: PhantomData,
        }
    }

    /// Appends a fixed-size `batch(n)` stage that drops partial remainders on completion.
    ///
    /// # Panics
    ///
    /// Panics if `n == 0`.
    #[track_caller]
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn batch(
        self,
        n: usize,
    ) -> FusedBuilder<In, Vec<Cur>, Err, (Ops, usize), (State, Vec<Cur>)> {
        assert!(n > 0, "xform!: batch(n) requires n > 0");
        FusedBuilder {
            ops: (self.ops, n),
            state: (self.state, Vec::new()),
            _marker: PhantomData,
        }
    }

    /// Appends a time-windowed `chunk_timeout(n, dur)` stage that flushes partial batches once
    /// `dur` elapses since the first buffered item, when `n` items accumulate, or on final flush.
    ///
    /// # Panics
    ///
    /// Panics if `n == 0`.
    #[cfg(feature = "std")]
    #[track_caller]
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn chunk_timeout(
        self,
        n: usize,
        dur: std::time::Duration,
    ) -> FusedBuilder<
        In,
        Vec<Cur>,
        Err,
        (Ops, usize),
        (
            State,
            (
                Option<Vec<Cur>>,
                std::time::Duration,
                Option<std::time::Instant>,
            ),
        ),
    > {
        assert!(n > 0, "xform!: chunk_timeout(n, dur) requires n > 0");
        FusedBuilder {
            ops: (self.ops, n),
            state: (self.state, (Some(Vec::new()), dur, None)),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn map_async<Next, Fut, F>(self, f: F) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Fut + Send,
        Fut: Future<Output = Next> + Send,
        Next: Send,
    {
        let f = check_map_async::<Cur, Next, Fut, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn and_then_async<Next, Fut, F>(self, f: F) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Fut + Send,
        Fut: Future<Output = Result<Next, Err>> + Send,
        Next: Send,
    {
        let f = check_and_then_async::<Err, Cur, Next, Fut, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn filter_map_async<Next, Fut, F>(
        self,
        f: F,
    ) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Fut + Send,
        Fut: Future<Output = Option<Next>> + Send,
        Next: Send,
    {
        let f = check_filter_map_async::<Cur, Next, Fut, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn try_filter_map_async<Next, Fut, F>(
        self,
        f: F,
    ) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Fut + Send,
        Fut: Future<Output = Result<Option<Next>, Err>> + Send,
        Next: Send,
    {
        let f = check_try_filter_map_async::<Err, Cur, Next, Fut, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn finish(self) -> Fused<Ops::Out, State::Out>
    where
        Ops: RevInto<()>,
        State: RevInto<()>,
    {
        Fused {
            ops: self.ops.rev_into(()),
            state: self.state.rev_into(()),
        }
    }
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn bind_sync<In, Out, Err, T>(pipe: T) -> T
where
    T: SyncTransducer<In, Out = Out, Err = Err>,
{
    pipe
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn bind_async<In, Out, Err, T>(pipe: T) -> T
where
    T: AsyncTransducer<In, Out = Out, Err = Err>,
{
    pipe
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn bind_piped_sync<In, Err, Sub>(
    sub: Sub,
    operator: &'static str,
    label: Option<&'static str>,
) -> Piped<Sub>
where
    Sub: SyncTransducer<In, Err = Err>,
{
    Piped::with_meta(sub, operator, label)
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn bind_piped_async<In, Err, Sub>(
    sub: Sub,
    operator: &'static str,
    label: Option<&'static str>,
) -> Piped<Sub>
where
    Sub: AsyncTransducer<In, Err = Err>,
{
    Piped::with_meta(sub, operator, label)
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn chain_sub_sync<In, Err, Prev, Sub>(
    prev: Prev,
    sub: Sub,
    operator: &'static str,
    label: Option<&'static str>,
) -> Then<Prev, Piped<Sub>>
where
    Prev: SyncTransducer<In, Err = Err>,
    Sub: SyncTransducer<Prev::Out, Err = Err>,
{
    Then::new(prev, Piped::with_meta(sub, operator, label))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn chain_sub_async<In, Err, Prev, Sub>(
    prev: Prev,
    sub: Sub,
    operator: &'static str,
    label: Option<&'static str>,
) -> Then<Prev, Piped<Sub>>
where
    In: Send,
    Prev: AsyncTransducer<In, Err = Err>,
    Sub: AsyncTransducer<Prev::Out, Err = Err>,
{
    Then::new(prev, Piped::with_meta(sub, operator, label))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn chain_next_sync<In, Mid, Out, Err, Prev, Next, Make>(
    prev: Prev,
    make_next: Make,
) -> Then<Prev, Next>
where
    Prev: SyncTransducer<In, Out = Mid, Err = Err>,
    Next: SyncTransducer<Mid, Out = Out, Err = Err>,
    Make: FnOnce(PhantomData<fn() -> (Mid, Err)>) -> Next,
{
    Then::new(prev, make_next(PhantomData))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn chain_next_async<In, Mid, Out, Err, Prev, Next, Make>(
    prev: Prev,
    make_next: Make,
) -> Then<Prev, Next>
where
    In: Send,
    Mid: Send,
    Out: Send,
    Err: Send,
    Prev: AsyncTransducer<In, Out = Mid, Err = Err>,
    Next: AsyncTransducer<Mid, Out = Out, Err = Err>,
    Make: FnOnce(PhantomData<fn() -> (Mid, Err)>) -> Next,
{
    Then::new(prev, make_next(PhantomData))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn make_sync<In, Out, Err, Ops, State, T>(
    builder: FusedBuilder<In, Out, Err, Ops, State>,
    wrap: fn(Fused<Ops::Out, State::Out>) -> T,
) -> T
where
    Ops: RevInto<()>,
    State: RevInto<()>,
    T: SyncTransducer<In, Out = Out, Err = Err>,
{
    bind_sync::<In, Out, Err, T>(wrap(builder.finish()))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn make_async<In, Out, Err, Ops, State, T>(
    builder: FusedBuilder<In, Out, Err, Ops, State>,
    wrap: fn(Fused<Ops::Out, State::Out>) -> T,
) -> T
where
    Ops: RevInto<()>,
    State: RevInto<()>,
    T: AsyncTransducer<In, Out = Out, Err = Err>,
{
    bind_async::<In, Out, Err, T>(wrap(builder.finish()))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn make_sync_from_marker<In, Out, Err, Ops, State, T>(
    _m: PhantomData<fn() -> (In, Err)>,
    builder: FusedBuilder<In, Out, Err, Ops, State>,
    wrap: fn(Fused<Ops::Out, State::Out>) -> T,
) -> T
where
    Ops: RevInto<()>,
    State: RevInto<()>,
    T: SyncTransducer<In, Out = Out, Err = Err>,
{
    bind_sync::<In, Out, Err, T>(wrap(builder.finish()))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn make_async_from_marker<In, Out, Err, Ops, State, T>(
    _m: PhantomData<fn() -> (In, Err)>,
    builder: FusedBuilder<In, Out, Err, Ops, State>,
    wrap: fn(Fused<Ops::Out, State::Out>) -> T,
) -> T
where
    Ops: RevInto<()>,
    State: RevInto<()>,
    T: AsyncTransducer<In, Out = Out, Err = Err>,
{
    bind_async::<In, Out, Err, T>(wrap(builder.finish()))
}
