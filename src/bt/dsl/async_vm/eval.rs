//! Inline-sync iterative bytecode evaluator with async leaf and Tokio concurrency dispatch.

#[cfg(feature = "tokio")]
use alloc::boxed::Box;

use core::future::Future;

#[cfg(feature = "tokio")]
use crate::bt::BtStatus;
use crate::bt::Tick;
use crate::describe::{trace_stage_enter, trace_stage_error};

#[cfg(feature = "tokio")]
use super::super::registry::BoxFuture;
use super::super::sync_vm::{ErrorContext, VmMode, enter_sync_kind, unwind_frame};
use super::{AsyncInstrKind, CompiledAsyncBt};

#[cfg(feature = "tokio")]
fn race_branches<'a, B, Err>(
    branches: &'a mut [CompiledAsyncBt<B, Err>],
    bb: B,
    clone_fn: fn(&B) -> B,
) -> BoxFuture<'a, Result<Tick<B>, Err>>
where
    B: Send + 'a,
    Err: Send + 'a,
{
    let Some((first, rest)) = branches.split_first_mut() else {
        return Box::pin(core::future::ready(Ok(Tick::fail(bb))));
    };
    if rest.is_empty() {
        return Box::pin(first.tick_async(bb));
    }
    let first_bb = clone_fn(&bb);
    Box::pin(async move {
        crate::bt::bt_race_2(
            first.tick_async(first_bb),
            race_branches(rest, bb, clone_fn),
        )
        .await
    })
}

impl<B: Send, Err: Send> CompiledAsyncBt<B, Err> {
    // Explicit `+ Send` return bound breaks the coinductive auto-trait cycle across recursive
    // `Timeout` and `ParallelRace` branch evaluations.
    #[allow(clippy::manual_async_fn, clippy::too_many_lines)]
    pub(super) fn tick_async(
        &mut self,
        mut bb: B,
    ) -> impl Future<Output = Result<Tick<B>, Err>> + Send {
        async move {
            let Self {
                instrs,
                state,
                stack,
                on_error,
                ..
            } = self;

            stack.clear();
            let mut mode = VmMode::Enter(0);

            loop {
                match mode {
                    VmMode::Enter(pc) => {
                        let subtree_end = instrs[pc].subtree_end;
                        let next_end = instrs.get(pc + 1).map_or(0, |i| i.subtree_end);
                        let op = instrs[pc].kind.operator_name();
                        trace_stage_enter(instrs[pc].label.as_deref(), op);

                        mode = match &mut instrs[pc].kind {
                            AsyncInstrKind::Sync(sync_kind) => {
                                let (next_bb, next_mode) = enter_sync_kind(
                                    pc,
                                    subtree_end,
                                    next_end,
                                    instrs[pc].label.as_deref(),
                                    sync_kind,
                                    bb,
                                    state,
                                    stack,
                                )
                                .inspect_err(|err| {
                                    if let Some(hook) = on_error {
                                        hook(
                                            &ErrorContext {
                                                operator: op,
                                                label: instrs[pc].label.as_deref(),
                                            },
                                            err,
                                        );
                                    }
                                })?;
                                bb = next_bb;
                                next_mode
                            }
                            AsyncInstrKind::ActionAsync(f) => {
                                let fut = f(bb);
                                let tick = fut.await;
                                bb = tick.ctx;
                                VmMode::Return(tick.status)
                            }
                            AsyncInstrKind::TryActionAsync(f) => {
                                let fut = f(bb);
                                match fut.await {
                                    Ok(tick) => {
                                        bb = tick.ctx;
                                        VmMode::Return(tick.status)
                                    }
                                    Err(err) => {
                                        trace_stage_error(
                                            instrs[pc].label.as_deref(),
                                            "try_action_async",
                                        );
                                        if let Some(hook) = on_error {
                                            hook(
                                                &ErrorContext {
                                                    operator: "try_action_async",
                                                    label: instrs[pc].label.as_deref(),
                                                },
                                                &err,
                                            );
                                        }
                                        return Err(err);
                                    }
                                }
                            }
                            AsyncInstrKind::RegisteredSubAsync(sub) => {
                                let tick = sub.tick_subtree_async(bb).await.inspect_err(|err| {
                                    if let Some(hook) = on_error {
                                        hook(
                                            &ErrorContext {
                                                operator: op,
                                                label: instrs[pc].label.as_deref(),
                                            },
                                            err,
                                        );
                                    }
                                })?;
                                bb = tick.ctx;
                                VmMode::Return(tick.status)
                            }
                            #[cfg(feature = "tokio")]
                            AsyncInstrKind::DelayAsync { duration } => {
                                let dur = *duration;
                                crate::bt::bt_sleep(dur).await;
                                VmMode::Enter(pc + 1)
                            }
                            #[cfg(feature = "tokio")]
                            AsyncInstrKind::Timeout {
                                duration,
                                clone_fn,
                                child,
                            } => {
                                let dur = *duration;
                                let snapshot = (*clone_fn)(&bb);
                                let fut: BoxFuture<'_, Result<Tick<B>, Err>> =
                                    Box::pin(child.tick_async(bb));
                                match crate::bt::bt_timeout(dur, fut).await {
                                    Some(Ok(tick)) => {
                                        bb = tick.ctx;
                                        VmMode::Return(tick.status)
                                    }
                                    Some(Err(err)) => {
                                        if let Some(hook) = on_error {
                                            hook(
                                                &ErrorContext {
                                                    operator: op,
                                                    label: instrs[pc].label.as_deref(),
                                                },
                                                &err,
                                            );
                                        }
                                        return Err(err);
                                    }
                                    None => {
                                        bb = snapshot;
                                        VmMode::Return(BtStatus::Failure)
                                    }
                                }
                            }
                            #[cfg(feature = "tokio")]
                            AsyncInstrKind::ParallelRace { clone_fn, branches } => {
                                let cfn = *clone_fn;
                                let tick =
                                    race_branches(branches, bb, cfn).await.inspect_err(|err| {
                                        if let Some(hook) = on_error {
                                            hook(
                                                &ErrorContext {
                                                    operator: op,
                                                    label: instrs[pc].label.as_deref(),
                                                },
                                                err,
                                            );
                                        }
                                    })?;
                                bb = tick.ctx;
                                VmMode::Return(tick.status)
                            }
                            #[cfg(feature = "tokio")]
                            AsyncInstrKind::ParallelJoin(join) => {
                                let tick = join.tick_join(bb).await.inspect_err(|err| {
                                    if let Some(hook) = on_error {
                                        hook(
                                            &ErrorContext {
                                                operator: op,
                                                label: instrs[pc].label.as_deref(),
                                            },
                                            err,
                                        );
                                    }
                                })?;
                                bb = tick.ctx;
                                VmMode::Return(tick.status)
                            }
                        };
                    }

                    VmMode::Return(status) => {
                        let Some(next_mode) = unwind_frame(&bb, status, instrs, state, stack)
                        else {
                            return Ok(Tick::new(bb, status));
                        };
                        mode = next_mode;
                    }
                }
            }
        }
    }
}
