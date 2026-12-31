//! Flat pre-order bytecode layout and iterative explicit-stack synchronous Behavior Tree VM.

mod compile;
mod composites;
mod eval;
mod unwind;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::ops::ControlFlow;

use crate::bt::{BtStatus, Tick};
use crate::describe::{Describe, PipelineDescriptor};
use crate::traits::{AsyncSink, AsyncTransducer, StepFlow, SyncTransducer};

use super::ast::DslKey;
use super::registry::{ActionFn, CondFn, KeyFn, RngFn, SubtreeBox, TryActionFn};

pub(super) use compile::{
    check_no_outer_with, compile_sync_tree, resolve_inner_with, stage_desc, to_u16,
};
pub(super) use eval::{VmMode, enter_sync_kind};
pub(super) use unwind::{VmInstrSlot, unwind_frame};

pub(super) enum StateSlot {
    Usize(usize),
    Once(Option<BtStatus>),
    #[cfg(feature = "std")]
    Cooldown(Option<std::time::Instant>),
}

#[derive(Clone, Copy)]
pub(super) enum EvalFrame {
    Invert,
    ForceSuccess,
    ForceFailure,
    RunOnce {
        state_idx: u16,
    },
    #[cfg(feature = "std")]
    Cooldown {
        state_idx: u16,
    },
    Retry {
        child_pc: u16,
        remaining: usize,
    },
    RetryTicks {
        max_attempts: usize,
        state_idx: u16,
    },
    RetryUntilSuccess {
        child_pc: u16,
    },
    RetryUntilFailure {
        child_pc: u16,
    },
    RepeatN {
        child_pc: u16,
        remaining: usize,
    },
    RepeatWhile {
        instr_pc: u16,
    },
    RepeatUntil {
        instr_pc: u16,
    },
    DoWhile {
        instr_pc: u16,
    },
    Sequence {
        next_pc: u16,
        end_pc: u16,
    },
    Fallback {
        next_pc: u16,
        end_pc: u16,
    },
    SequenceMem {
        instr_pc: u16,
        idx: u16,
    },
    FallbackMem {
        instr_pc: u16,
        idx: u16,
    },
    SequenceThreshold {
        next_pc: u16,
        end_pc: u16,
        k: u16,
        succ: u16,
        rem: u16,
    },
    RandomFallback {
        instr_pc: u16,
        step: u16,
    },
}

pub(super) struct SyncInstr<B, Err> {
    pub(super) label: Option<Box<str>>,
    pub(super) subtree_end: u16,
    pub(super) kind: SyncInstrKind<B, Err>,
}

pub(super) enum SyncInstrKind<B, Err> {
    Condition(CondFn<B>),
    Action(ActionFn<B>),
    TryAction(TryActionFn<B, Err>),
    RegisteredSub(SubtreeBox<B, Err>),
    SubScope,
    Sequence,
    Fallback,
    SequenceMem {
        state_idx: u16,
        child_pcs: Box<[u16]>,
    },
    FallbackMem {
        state_idx: u16,
        child_pcs: Box<[u16]>,
    },
    SequenceThreshold {
        k: u16,
        total: u16,
    },
    RandomFallback {
        rng: RngFn,
        child_pcs: Box<[u16]>,
        shuffled_pcs: Box<[u16]>,
    },
    Decision {
        cond: CondFn<B>,
        else_pc: u16,
    },
    Guard {
        cond: CondFn<B>,
    },
    Switch {
        key_fn: KeyFn<B>,
        cases: Box<[(DslKey, u16)]>,
        default_pc: u16,
    },
    Invert,
    ForceSuccess,
    ForceFailure,
    RunOnce {
        state_idx: u16,
    },
    #[cfg(feature = "std")]
    Cooldown {
        duration: core::time::Duration,
        state_idx: u16,
    },
    Retry {
        max_attempts: usize,
    },
    RetryTicks {
        max_attempts: usize,
        state_idx: u16,
    },
    RetryUntilSuccess,
    RetryUntilFailure,
    RepeatN {
        count: usize,
    },
    RepeatWhile {
        cond: CondFn<B>,
    },
    RepeatUntil {
        cond: CondFn<B>,
    },
    DoWhile {
        cond: CondFn<B>,
    },
}

impl<B, Err> SyncInstrKind<B, Err> {
    pub(super) const fn operator_name(&self) -> &'static str {
        match self {
            Self::Condition(_) => "condition",
            Self::Action(_) => "action",
            Self::TryAction(_) => "try_action",
            Self::RegisteredSub(_) | Self::SubScope => "sub",
            Self::Sequence => "sequence",
            Self::Fallback => "fallback",
            Self::SequenceMem { .. } => "sequence_mem",
            Self::FallbackMem { .. } => "fallback_mem",
            Self::SequenceThreshold { .. } => "sequence_threshold",
            Self::RandomFallback { .. } => "random_fallback",
            Self::Decision { .. } => "decision",
            Self::Guard { .. } => "guard",
            Self::Switch { .. } => "switch",
            Self::Invert => "invert",
            Self::ForceSuccess => "force_success",
            Self::ForceFailure => "force_failure",
            Self::RunOnce { .. } => "run_once",
            #[cfg(feature = "std")]
            Self::Cooldown { .. } => "cooldown",
            Self::Retry { .. } => "retry",
            Self::RetryTicks { .. } => "retry_ticks",
            Self::RetryUntilSuccess => "retry_until_success",
            Self::RetryUntilFailure => "retry_until_failure",
            Self::RepeatN { .. } => "repeat_n",
            Self::RepeatWhile { .. } => "repeat_while",
            Self::RepeatUntil { .. } => "repeat_until",
            Self::DoWhile { .. } => "do_while",
        }
    }
}

/// Context passed to the `on_error` hook on operator failure.
#[derive(Debug, Clone)]
pub struct ErrorContext<'a> {
    /// Operator kind: `"try_action"`, `"try_action_async"`, `"sub"`, etc.
    pub operator: &'static str,
    /// Effective label: user-supplied `["label"]` if present, otherwise the registered
    /// operator name (for leaves) or operator kind name (for structural nodes).
    /// Always `Some` for BTs compiled via `BtRegistry`.
    pub label: Option<&'a str>,
}

pub(super) type ErrorHook<Err> = Box<dyn Fn(&ErrorContext<'_>, &Err) + Send + Sync>;

/// Flat pre-order bytecode synchronous Behavior Tree transducer compiled from a
/// [`BtSpec`](crate::bt::dsl::BtSpec).
///
/// Stores all expanded instructions in a single boxed slice, mutable node state in a single boxed
/// slice, and evaluates ticks iteratively over a pre-allocated control stack so **zero heap
/// allocations and zero Rust call-stack recursion occur per tick**.
pub struct CompiledSyncBt<B, Err = Infallible> {
    pub(super) instrs: Box<[SyncInstr<B, Err>]>,
    pub(super) state: Box<[StateSlot]>,
    pub(super) stack: Vec<EvalFrame>,
    pub(super) descriptor: PipelineDescriptor,
    pub(super) on_error: Option<ErrorHook<Err>>,
}

impl<B, Err> CompiledSyncBt<B, Err> {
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

impl<B, Err> fmt::Debug for CompiledSyncBt<B, Err> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompiledSyncBt")
            .field("instr_count", &self.instrs.len())
            .field("state_slots", &self.state.len())
            .field("stack_capacity", &self.stack.capacity())
            .field("descriptor", &self.descriptor)
            .field("on_error", &self.on_error.is_some())
            .finish()
    }
}

impl<B, Err> Describe for CompiledSyncBt<B, Err> {
    fn describe(&self) -> PipelineDescriptor {
        self.descriptor.clone()
    }
}

impl<B, Err> SyncTransducer<B> for CompiledSyncBt<B, Err> {
    type Out = Tick<B>;
    type Err = Err;

    #[inline]
    fn push_sync<F>(&mut self, val: B, mut on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
    {
        let tick = self.tick_sync(val)?;
        match on_item(tick)? {
            ControlFlow::Continue(()) => Ok(StepFlow::Continue),
            ControlFlow::Break(()) => Ok(StepFlow::SinkClosed),
        }
    }

    #[inline]
    fn flush_sync<F>(&mut self, _on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
    {
        Ok(StepFlow::Continue)
    }

    #[inline]
    fn into_iter_sync<I>(self, upstream: I) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
    where
        I: IntoIterator<Item = B>,
    {
        self.__into_try_iter_sync(upstream.into_iter().map(Ok))
    }

    #[doc(hidden)]
    #[inline]
    fn __into_try_iter_sync<I>(
        mut self,
        upstream: I,
    ) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
    where
        I: IntoIterator<Item = Result<B, Self::Err>>,
    {
        let mut up = upstream.into_iter();
        let mut done = false;
        core::iter::from_fn(move || {
            if done {
                return None;
            }
            match up.next()? {
                Ok(bb) => match self.tick_sync(bb) {
                    Ok(tick) => Some(Ok(tick)),
                    Err(err) => {
                        done = true;
                        Some(Err(err))
                    }
                },
                Err(err) => {
                    done = true;
                    Some(Err(err))
                }
            }
        })
    }
}

impl<B: Send, Err: Send> AsyncTransducer<B> for CompiledSyncBt<B, Err> {
    type Out = Tick<B>;
    type Err = Err;

    #[inline]
    async fn push_async<F, Fut>(&mut self, val: B, mut on_item: F) -> Result<StepFlow, Self::Err>
    where
        F: FnMut(Self::Out) -> Fut + Send,
        Fut: core::future::Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
    {
        let tick = self.tick_sync(val)?;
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
        let tick = self.tick_sync(val)?;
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

#[cfg(test)]
impl<B, Err> CompiledSyncBt<B, Err> {
    pub(crate) fn instr_labels(&self) -> Vec<Option<&str>> {
        self.instrs.iter().map(|i| i.label.as_deref()).collect()
    }
}

#[cfg(test)]
mod tests {
    use alloc::borrow::ToOwned as _;
    use alloc::boxed::Box;
    use alloc::collections::BTreeMap;
    use alloc::vec;

    use crate::bt::BtStatus;

    use super::super::ast::{BtNodeKind, BtNodeSpec, BtSpec};
    use super::super::registry::BtRegistry;
    use super::super::validate::SPEC_VERSION;

    #[test]
    fn effective_label_fallback_for_leaf_and_structural_nodes() {
        let mut reg = BtRegistry::<u32, &'static str>::new();
        reg.register_condition("battery_ok", |(): ()| |x: &u32| *x > 0)
            .register_action("arm_motors", |(): ()| |_: &mut u32| BtStatus::Success);

        let spec = BtSpec {
            version: SPEC_VERSION.to_owned(),
            name: None,
            definitions: BTreeMap::new(),
            root: BtNodeSpec {
                label: None,
                with: None,
                kind: BtNodeKind::Sequence(vec![
                    BtNodeSpec {
                        label: None,
                        with: None,
                        kind: BtNodeKind::Condition("battery_ok".to_owned()),
                    },
                    BtNodeSpec {
                        label: Some("arm".to_owned()),
                        with: None,
                        kind: BtNodeKind::Action("arm_motors".to_owned()),
                    },
                    BtNodeSpec {
                        label: None,
                        with: None,
                        kind: BtNodeKind::Invert(Box::new(BtNodeSpec {
                            label: None,
                            with: None,
                            kind: BtNodeKind::Condition("battery_ok".to_owned()),
                        })),
                    },
                ]),
            },
        };

        let compiled = reg.compile_sync(&spec).unwrap();
        assert_eq!(
            compiled.instr_labels(),
            vec![
                Some("sequence"),
                Some("battery_ok"),
                Some("arm"),
                Some("invert"),
                Some("battery_ok"),
            ]
        );
    }
}
