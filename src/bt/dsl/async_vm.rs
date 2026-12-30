//! Flat pre-order bytecode layout and inline-sync asynchronous Behavior Tree VM.

mod compile;
mod composites;
mod eval;
mod tokio_nodes;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::ops::ControlFlow;

use crate::bt::Tick;
use crate::describe::{Describe, PipelineDescriptor};
use crate::traits::{AsyncSink, AsyncTransducer, StepFlow};

#[cfg(feature = "tokio")]
use super::registry::JoinBox;
use super::registry::{ActionAsyncFn, AsyncSubtreeBox, TryActionAsyncFn};
use super::sync_vm::{ErrorContext, ErrorHook, EvalFrame, StateSlot, SyncInstrKind, VmInstrSlot};

#[cfg(feature = "tokio")]
pub(super) use compile::compile_async_subtree;
pub(super) use compile::compile_async_tree;

pub(super) struct AsyncInstr<B, Err> {
    pub(super) label: Option<Box<str>>,
    pub(super) subtree_end: u16,
    pub(super) kind: AsyncInstrKind<B, Err>,
}

pub(super) enum AsyncInstrKind<B, Err> {
    Sync(SyncInstrKind<B, Err>),
    ActionAsync(ActionAsyncFn<B>),
    TryActionAsync(TryActionAsyncFn<B, Err>),
    RegisteredSubAsync(AsyncSubtreeBox<B, Err>),
    #[cfg(feature = "tokio")]
    DelayAsync {
        duration: core::time::Duration,
    },
    #[cfg(feature = "tokio")]
    Timeout {
        duration: core::time::Duration,
        clone_fn: fn(&B) -> B,
        child: Box<CompiledAsyncBt<B, Err>>,
    },
    #[cfg(feature = "tokio")]
    ParallelRace {
        clone_fn: fn(&B) -> B,
        branches: Box<[CompiledAsyncBt<B, Err>]>,
    },
    #[cfg(feature = "tokio")]
    ParallelJoin(JoinBox<B, Err>),
}

impl<B, Err> AsyncInstrKind<B, Err> {
    pub(super) const fn operator_name(&self) -> &'static str {
        match self {
            Self::Sync(s) => s.operator_name(),
            Self::ActionAsync(_) => "action_async",
            Self::TryActionAsync(_) => "try_action_async",
            Self::RegisteredSubAsync(_) => "sub",
            #[cfg(feature = "tokio")]
            Self::DelayAsync { .. } => "delay_async",
            #[cfg(feature = "tokio")]
            Self::Timeout { .. } => "timeout",
            #[cfg(feature = "tokio")]
            Self::ParallelRace { .. } => "parallel_race",
            #[cfg(feature = "tokio")]
            Self::ParallelJoin(_) => "parallel_join",
        }
    }
}

impl<B, Err> VmInstrSlot<B, Err> for AsyncInstr<B, Err> {
    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn subtree_end(&self) -> u16 {
        self.subtree_end
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn sync_kind(&self) -> &SyncInstrKind<B, Err> {
        let AsyncInstrKind::Sync(kind) = &self.kind else {
            unreachable!("bt-dsl async VM expected SyncInstrKind slot");
        };
        kind
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn sync_kind_mut(&mut self) -> &mut SyncInstrKind<B, Err> {
        let AsyncInstrKind::Sync(kind) = &mut self.kind else {
            unreachable!("bt-dsl async VM expected SyncInstrKind slot");
        };
        kind
    }
}

/// Flat pre-order bytecode asynchronous Behavior Tree transducer compiled from a
/// [`BtSpec`](crate::bt::dsl::BtSpec).
///
/// Evaluates all synchronous instructions inline over a pre-allocated iterative control stack
/// without allocating futures, suspending and boxing only at asynchronous leaves (`action_async`,
/// `try_action_async`, async `sub`) and Tokio timing/concurrency nodes (`delay_async`, `timeout`,
/// `parallel_race`, `parallel_join`).
pub struct CompiledAsyncBt<B, Err = Infallible> {
    pub(super) instrs: Box<[AsyncInstr<B, Err>]>,
    pub(super) state: Box<[StateSlot]>,
    pub(super) stack: Vec<EvalFrame>,
    pub(super) descriptor: PipelineDescriptor,
    pub(super) on_error: Option<ErrorHook<Err>>,
}

impl<B, Err> CompiledAsyncBt<B, Err> {
    /// Registers a hook called on every operator failure with context.
    /// Zero cost when not set — the `None` branch is predicted-not-taken on the success path.
    #[must_use]
    pub fn on_error<F>(mut self, hook: F) -> Self
    where
        F: Fn(&ErrorContext<'_>, &Err) + Send + Sync + 'static,
    {
        self.on_error = Some(Box::new(hook));
        self
    }
}

impl<B, Err> fmt::Debug for CompiledAsyncBt<B, Err> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompiledAsyncBt")
            .field("instr_count", &self.instrs.len())
            .field("state_slots", &self.state.len())
            .field("stack_capacity", &self.stack.capacity())
            .field("descriptor", &self.descriptor)
            .field("on_error", &self.on_error.is_some())
            .finish()
    }
}

impl<B, Err> Describe for CompiledAsyncBt<B, Err> {
    fn describe(&self) -> PipelineDescriptor {
        self.descriptor.clone()
    }
}

impl<B: Send, Err: Send> AsyncTransducer<B> for CompiledAsyncBt<B, Err> {
    type Out = Tick<B>;
    type Err = Err;

    #[inline]
    async fn push_async<F, Fut>(&mut self, val: B, mut on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: core::future::Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
    {
        let tick = self.tick_async(val).await?;
        match on_item(tick).await? {
            ControlFlow::Continue(()) => Ok(StepFlow::Continue),
            ControlFlow::Break(()) => Ok(StepFlow::SinkClosed),
        }
    }

    #[inline]
    fn flush_async<F, Fut>(
        &mut self,
        _on_item: F,
    ) -> impl core::future::Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: core::future::Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
    {
        core::future::ready(Ok(StepFlow::Continue))
    }

    #[doc(hidden)]
    #[inline]
    async fn __push_sink_async<S>(&mut self, val: B, sink: &mut S) -> Result<StepFlow, Self::Err>
    where
        B: Send,
        S: AsyncSink<Self::Out, Err = Self::Err>,
    {
        let tick = self.tick_async(val).await?;
        match sink.emit(tick).await? {
            ControlFlow::Continue(()) => Ok(StepFlow::Continue),
            ControlFlow::Break(()) => Ok(StepFlow::SinkClosed),
        }
    }

    #[doc(hidden)]
    #[inline]
    fn __flush_sink_async<S>(
        &mut self,
        _sink: &mut S,
    ) -> impl core::future::Future<Output = Result<StepFlow, Self::Err>> + Send
    where
        S: AsyncSink<Self::Out, Err = Self::Err>,
    {
        core::future::ready(Ok(StepFlow::Continue))
    }
}
