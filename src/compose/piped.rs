//! Transparent wrapper [`Piped`] for sub-transducers spliced via `pipe(sub)`.

use alloc::borrow::Cow;
use core::future::Future;
use core::ops::ControlFlow;

use crate::describe::{
    Describe, PipelineDescriptor, StageDescriptor, StageKind, trace_stage_enter,
};
use crate::traits::{AsyncSink, AsyncTransducer, StepFlow, SyncTransducer};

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
            trace_stage_enter(Some(lbl), self.operator);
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
                trace_stage_enter(Some(lbl), op);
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
                trace_stage_enter(Some(lbl), op);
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
                trace_stage_enter(Some(lbl), op);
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
                trace_stage_enter(Some(lbl), op);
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
            trace_stage_enter(Some(lbl), self.operator);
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
            trace_stage_enter(Some(lbl), self.operator);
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
