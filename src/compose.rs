//! Modular binary composition ([`Then`]) for synchronous and asynchronous transducers.

use alloc::borrow::Cow;
use alloc::vec::Vec;
use core::future::Future;
use core::ops::ControlFlow;

use crate::describe::{
    Describe, PipelineDescriptor, StageDescriptor, StageKind, trace_stage_enter,
};
use crate::traits::{AsyncSink, AsyncTransducer, FnSink, StepFlow, SyncTransducer};

/// Binary transducer combinator that feeds every output of `A` into `B` with cascading flush
/// propagation.
///
/// Created via [`SyncTransducer::then`], [`AsyncTransducer::then_async`], [`Then::new`], or the
/// `pipe(sub)` stage inside [`xform!`](crate::xform).
///
/// # Example
///
/// ```
/// use xform::{SyncTransducer, xform};
///
/// let first = xform!(u32 {
///     filter(|x| *x % 2 == 0) =>
///     chunk(2) =>
/// });
/// let second = xform!(Vec<u32> {
///     map(|batch| batch.into_iter().sum::<u32>()) =>
/// });
///
/// let out = first.then(second).collect_sync([1, 2, 3, 4, 5, 6]).unwrap();
/// assert_eq!(out, vec![6, 6]);
/// ```
#[must_use]
#[derive(Debug, Clone, Copy)]
pub struct Then<A, B> {
    first: A,
    second: B,
    first_done: bool,
    second_done: bool,
}

impl<A, B> Then<A, B> {
    /// Composes `first` followed by `second`.
    #[inline]
    pub const fn new(first: A, second: B) -> Self {
        Self {
            first,
            second,
            first_done: false,
            second_done: false,
        }
    }

    /// Returns a shared reference to the upstream transducer.
    #[inline]
    #[must_use]
    pub const fn first(&self) -> &A {
        &self.first
    }

    /// Returns a shared reference to the downstream transducer.
    #[inline]
    #[must_use]
    pub const fn second(&self) -> &B {
        &self.second
    }

    /// Unwraps the composed pair into `(first, second)`.
    #[inline]
    #[must_use]
    pub fn into_parts(self) -> (A, B) {
        (self.first, self.second)
    }
}

impl<In, A, B> SyncTransducer<In> for Then<A, B>
where
    A: SyncTransducer<In>,
    B: SyncTransducer<A::Out, Err = A::Err>,
{
    type Out = B::Out;
    type Err = A::Err;

    #[inline]
    fn push_sync<F>(&mut self, val: In, mut on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
    {
        if self.first_done || self.second_done {
            return Ok(StepFlow::SourceDone);
        }
        let mut second_flow = StepFlow::Continue;
        let first_flow = self.first.push_sync(val, |mid| {
            let flow = self.second.push_sync(mid, &mut on_item)?;
            second_flow = flow;
            Ok(flow.into_control_flow())
        })?;
        match second_flow {
            StepFlow::Continue => {
                if matches!(first_flow, StepFlow::SourceDone) {
                    self.first_done = true;
                }
                Ok(first_flow)
            }
            StepFlow::SourceDone => {
                self.second_done = true;
                Ok(StepFlow::SourceDone)
            }
            StepFlow::SinkClosed => Ok(StepFlow::SinkClosed),
        }
    }

    #[inline]
    fn flush_sync<F>(&mut self, mut on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
    {
        if !self.second_done {
            let mut second_flow = StepFlow::Continue;
            let first_flush_flow = self.first.flush_sync(|mid| {
                let flow = self.second.push_sync(mid, &mut on_item)?;
                second_flow = flow;
                Ok(flow.into_control_flow())
            })?;
            match second_flow {
                StepFlow::Continue => {
                    if matches!(first_flush_flow, StepFlow::SinkClosed) {
                        return Ok(StepFlow::SinkClosed);
                    }
                }
                StepFlow::SourceDone => {
                    self.second_done = true;
                }
                StepFlow::SinkClosed => {
                    return Ok(StepFlow::SinkClosed);
                }
            }
        }
        self.second.flush_sync(on_item)
    }

    #[inline]
    fn into_iter_sync<I>(self, upstream: I) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
    where
        I: IntoIterator<Item = In>,
    {
        let Self {
            first,
            second,
            first_done,
            second_done,
        } = self;
        let gated_up = GatedIter {
            iter: upstream.into_iter(),
            closed: first_done || second_done,
        };
        let mut first_iter = first.into_iter_sync(gated_up);
        let gated_mid =
            core::iter::from_fn(move || if second_done { None } else { first_iter.next() });
        second.__into_try_iter_sync(gated_mid)
    }

    #[doc(hidden)]
    #[inline]
    fn __into_try_iter_sync<I>(
        self,
        upstream: I,
    ) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
    where
        I: IntoIterator<Item = Result<In, Self::Err>>,
    {
        let Self {
            first,
            second,
            first_done,
            second_done,
        } = self;
        let gated_up = GatedIter {
            iter: upstream.into_iter(),
            closed: first_done || second_done,
        };
        let mut first_iter = first.__into_try_iter_sync(gated_up);
        let gated_mid =
            core::iter::from_fn(move || if second_done { None } else { first_iter.next() });
        second.__into_try_iter_sync(gated_mid)
    }
}

struct GatedIter<I> {
    iter: I,
    closed: bool,
}

impl<I: Iterator> Iterator for GatedIter<I> {
    type Item = I::Item;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.closed { None } else { self.iter.next() }
    }
}

struct ThenAsyncSink<'a, B, S> {
    second: &'a mut B,
    sink: &'a mut S,
    flow: StepFlow,
}

impl<Mid: Send, B, S> AsyncSink<Mid> for ThenAsyncSink<'_, B, S>
where
    B: AsyncTransducer<Mid>,
    S: AsyncSink<B::Out, Err = B::Err>,
{
    type Err = B::Err;

    #[inline]
    async fn emit(&mut self, mid: Mid) -> Result<ControlFlow<()>, Self::Err> {
        let flow = self.second.__push_sink_async(mid, self.sink).await?;
        self.flow = flow;
        Ok(flow.into_control_flow())
    }
}

#[allow(clippy::manual_async_fn)]
impl<In: Send, A, B> AsyncTransducer<In> for Then<A, B>
where
    A: AsyncTransducer<In>,
    B: AsyncTransducer<A::Out, Err = A::Err>,
{
    type Out = B::Out;
    type Err = A::Err;

    #[inline]
    fn push_async<F, Fut>(
        &mut self,
        val: In,
        on_item: F,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
    {
        async move {
            let mut sink = FnSink::new(on_item);
            self.__push_sink_async(val, &mut sink).await
        }
    }

    #[inline]
    fn flush_async<F, Fut>(
        &mut self,
        on_item: F,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
    {
        async move {
            let mut sink = FnSink::new(on_item);
            self.__flush_sink_async(&mut sink).await
        }
    }

    #[doc(hidden)]
    #[inline]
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
            if self.first_done || self.second_done {
                return Ok(StepFlow::SourceDone);
            }
            let mut mid_sink = ThenAsyncSink {
                second: &mut self.second,
                sink,
                flow: StepFlow::Continue,
            };
            let first_flow = self.first.__push_sink_async(val, &mut mid_sink).await?;
            match mid_sink.flow {
                StepFlow::Continue => {
                    if matches!(first_flow, StepFlow::SourceDone) {
                        self.first_done = true;
                    }
                    Ok(first_flow)
                }
                StepFlow::SourceDone => {
                    self.second_done = true;
                    Ok(StepFlow::SourceDone)
                }
                StepFlow::SinkClosed => Ok(StepFlow::SinkClosed),
            }
        }
    }

    #[doc(hidden)]
    #[inline]
    fn __flush_sink_async<S>(
        &mut self,
        sink: &mut S,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        S: AsyncSink<Self::Out, Err = Self::Err>,
    {
        async move {
            if !self.second_done {
                let mut mid_sink = ThenAsyncSink {
                    second: &mut self.second,
                    sink,
                    flow: StepFlow::Continue,
                };
                let first_flush_flow = self.first.__flush_sink_async(&mut mid_sink).await?;
                match mid_sink.flow {
                    StepFlow::Continue => {
                        if matches!(first_flush_flow, StepFlow::SinkClosed) {
                            return Ok(StepFlow::SinkClosed);
                        }
                    }
                    StepFlow::SourceDone => {
                        self.second_done = true;
                    }
                    StepFlow::SinkClosed => {
                        return Ok(StepFlow::SinkClosed);
                    }
                }
            }
            self.second.__flush_sink_async(sink).await
        }
    }

    #[cfg(feature = "std")]
    #[inline]
    fn next_deadline(&self) -> Option<std::time::Instant> {
        let a = if self.first_done || self.second_done {
            None
        } else {
            self.first.next_deadline()
        };
        let b = self.second.next_deadline();
        match (a, b) {
            (Some(da), Some(db)) => Some(if da <= db { da } else { db }),
            (Some(da), None) => Some(da),
            (None, Some(db)) => Some(db),
            (None, None) => None,
        }
    }

    #[cfg(feature = "std")]
    #[inline]
    fn poll_timeout_async<F, Fut>(
        &mut self,
        now: std::time::Instant,
        on_item: F,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
    {
        async move {
            let mut sink = FnSink::new(on_item);
            self.__poll_timeout_sink_async(now, &mut sink).await
        }
    }

    #[cfg(feature = "std")]
    #[doc(hidden)]
    #[inline]
    fn __poll_timeout_sink_async<S>(
        &mut self,
        now: std::time::Instant,
        sink: &mut S,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        S: AsyncSink<Self::Out, Err = Self::Err>,
    {
        async move {
            let mut source_done = self.first_done || self.second_done;
            if !self.first_done && !self.second_done {
                let mut mid_sink = ThenAsyncSink {
                    second: &mut self.second,
                    sink,
                    flow: StepFlow::Continue,
                };
                let first_flow = self
                    .first
                    .__poll_timeout_sink_async(now, &mut mid_sink)
                    .await?;
                match mid_sink.flow {
                    StepFlow::Continue => {
                        if matches!(first_flow, StepFlow::SourceDone) {
                            self.first_done = true;
                            source_done = true;
                        }
                        if matches!(first_flow, StepFlow::SinkClosed) {
                            return Ok(StepFlow::SinkClosed);
                        }
                    }
                    StepFlow::SourceDone => {
                        self.second_done = true;
                        source_done = true;
                    }
                    StepFlow::SinkClosed => {
                        return Ok(StepFlow::SinkClosed);
                    }
                }
            }
            let second_flow = self.second.__poll_timeout_sink_async(now, sink).await?;
            match second_flow {
                StepFlow::SinkClosed => Ok(StepFlow::SinkClosed),
                StepFlow::SourceDone => {
                    self.second_done = true;
                    Ok(StepFlow::SourceDone)
                }
                StepFlow::Continue => {
                    if source_done {
                        Ok(StepFlow::SourceDone)
                    } else {
                        Ok(StepFlow::Continue)
                    }
                }
            }
        }
    }
}

impl<A, B> Describe for Then<A, B>
where
    A: Describe,
    B: Describe,
{
    fn describe(&self) -> PipelineDescriptor {
        let first = self.first.describe();
        let second = self.second.describe();
        let mut stages = Vec::new();
        append_composed_stages(&mut stages, first.name, first.stages);
        append_composed_stages(&mut stages, second.name, second.stages);
        PipelineDescriptor {
            name: None,
            input_type: first.input_type,
            output_type: second.output_type,
            error_type: first.error_type,
            is_async: first.is_async || second.is_async,
            stages,
        }
    }
}

fn append_composed_stages(
    out: &mut Vec<StageDescriptor>,
    name: Option<Cow<'static, str>>,
    stages: Vec<StageDescriptor>,
) {
    if let Some(name) = name {
        out.push(StageDescriptor {
            operator: Cow::Borrowed("then"),
            label: Some(name),
            kind: StageKind::Composite,
            detail: None,
            children: stages,
        });
    } else {
        out.extend(stages);
    }
}

/// Transparent wrapper marking a sub-transducer spliced via `pipe(sub)` inside [`xform!`](crate::xform).
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct Piped<Sub> {
    sub: Sub,
    operator: &'static str,
    label: Option<&'static str>,
}

impl<Sub> Piped<Sub> {
    #[inline]
    #[must_use]
    pub const fn new(sub: Sub) -> Self {
        Self {
            sub,
            operator: "pipe",
            label: None,
        }
    }

    #[inline]
    #[must_use]
    pub const fn with_meta(sub: Sub, operator: &'static str, label: Option<&'static str>) -> Self {
        Self {
            sub,
            operator,
            label,
        }
    }
}

impl<Sub: Describe> Describe for Piped<Sub> {
    fn describe(&self) -> PipelineDescriptor {
        let sub_desc = self.sub.describe();
        let stage = StageDescriptor {
            operator: Cow::Borrowed(self.operator),
            label: self.label.map(Cow::Borrowed),
            kind: StageKind::Composite,
            detail: sub_desc.name.map(Cow::into_owned),
            children: sub_desc.stages,
        };
        PipelineDescriptor {
            name: None,
            input_type: sub_desc.input_type,
            output_type: sub_desc.output_type,
            error_type: sub_desc.error_type,
            is_async: sub_desc.is_async,
            stages: alloc::vec![stage],
        }
    }
}

impl<In, Sub> SyncTransducer<In> for Piped<Sub>
where
    Sub: SyncTransducer<In>,
{
    type Out = Sub::Out;
    type Err = Sub::Err;

    #[inline]
    fn push_sync<F>(&mut self, val: In, on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
    {
        if let Some(lbl) = self.label {
            trace_stage_enter(lbl, self.operator);
        }
        self.sub.push_sync(val, on_item)
    }

    #[inline]
    fn flush_sync<F>(&mut self, on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
    {
        self.sub.flush_sync(on_item)
    }

    #[inline]
    fn drive_sync<I, F>(&mut self, upstream: I, on_item: F) -> Result<(), Self::Err>
    where
        I: IntoIterator<Item = In>,
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
    {
        if let Some(lbl) = self.label {
            let op = self.operator;
            let traced = upstream.into_iter().inspect(move |_| {
                trace_stage_enter(lbl, op);
            });
            self.sub.drive_sync(traced, on_item)
        } else {
            self.sub.drive_sync(upstream, on_item)
        }
    }

    #[inline]
    fn into_iter_sync<I>(self, upstream: I) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
    where
        I: IntoIterator<Item = In>,
    {
        let label = self.label;
        let op = self.operator;
        let traced = upstream.into_iter().inspect(move |_| {
            if let Some(lbl) = label {
                trace_stage_enter(lbl, op);
            }
        });
        self.sub.into_iter_sync(traced)
    }

    #[inline]
    fn collect_sync<I>(self, upstream: I) -> Result<alloc::vec::Vec<Self::Out>, Self::Err>
    where
        I: IntoIterator<Item = In>,
    {
        let label = self.label;
        let op = self.operator;
        let traced = upstream.into_iter().inspect(move |_| {
            if let Some(lbl) = label {
                trace_stage_enter(lbl, op);
            }
        });
        self.sub.collect_sync(traced)
    }

    #[doc(hidden)]
    #[inline]
    fn __into_try_iter_sync<I>(
        self,
        upstream: I,
    ) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
    where
        I: IntoIterator<Item = Result<In, Self::Err>>,
    {
        let label = self.label;
        let op = self.operator;
        let traced = upstream.into_iter().inspect(move |res| {
            if res.is_ok()
                && let Some(lbl) = label
            {
                trace_stage_enter(lbl, op);
            }
        });
        self.sub.__into_try_iter_sync(traced)
    }
}

impl<In, Sub> AsyncTransducer<In> for Piped<Sub>
where
    Sub: AsyncTransducer<In>,
{
    type Out = Sub::Out;
    type Err = Sub::Err;

    #[inline]
    fn push_async<F, Fut>(
        &mut self,
        val: In,
        on_item: F,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
    {
        if let Some(lbl) = self.label {
            trace_stage_enter(lbl, self.operator);
        }
        self.sub.push_async(val, on_item)
    }

    #[inline]
    fn flush_async<F, Fut>(
        &mut self,
        on_item: F,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
    {
        self.sub.flush_async(on_item)
    }

    #[doc(hidden)]
    #[inline]
    fn __push_sink_async<S>(
        &mut self,
        val: In,
        sink: &mut S,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        In: Send,
        S: AsyncSink<Self::Out, Err = Self::Err>,
    {
        if let Some(lbl) = self.label {
            trace_stage_enter(lbl, self.operator);
        }
        self.sub.__push_sink_async(val, sink)
    }

    #[doc(hidden)]
    #[inline]
    fn __flush_sink_async<S>(
        &mut self,
        sink: &mut S,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        S: AsyncSink<Self::Out, Err = Self::Err>,
    {
        self.sub.__flush_sink_async(sink)
    }

    #[cfg(feature = "std")]
    #[inline]
    fn next_deadline(&self) -> Option<std::time::Instant> {
        self.sub.next_deadline()
    }

    #[cfg(feature = "std")]
    #[inline]
    fn poll_timeout_async<F, Fut>(
        &mut self,
        now: std::time::Instant,
        on_item: F,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
    {
        self.sub.poll_timeout_async(now, on_item)
    }

    #[cfg(feature = "std")]
    #[doc(hidden)]
    #[inline]
    fn __poll_timeout_sink_async<S>(
        &mut self,
        now: std::time::Instant,
        sink: &mut S,
    ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        S: AsyncSink<Self::Out, Err = Self::Err>,
    {
        self.sub.__poll_timeout_sink_async(now, sink)
    }
}
