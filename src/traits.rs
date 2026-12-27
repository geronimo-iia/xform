//! Core synchronous and asynchronous transducer traits, step control flow, and macro witnesses.

use alloc::vec::Vec;
use core::future::{Future, ready};
use core::marker::PhantomData;
use core::ops::ControlFlow;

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

/// Synchronous monadic transducer transforming `In` items into `0..N` `Self::Out` items
/// with short-circuiting [`StepFlow`] and fallible `Self::Err` propagation.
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
}

/// Asynchronous monadic transducer supporting `.await` suspension, fallible short-circuiting,
/// cascading async flushes, and optional deadline-driven windowing.
///
/// # Cancel Safety
///
/// Dropping an entire `AsyncTransducer` task (such as on channel cancellation) is 100% memory-safe
/// and leak-free. Callers driving `push_async` directly on a borrowed `&mut self` should not abort
/// an in-flight `push_async` future mid-`.await` if they intend to continue feeding the same
/// stateful instance without losing the in-flight item.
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
