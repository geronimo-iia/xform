//! Non-recursive explicit-stack synchronous bytecode evaluator (`Enter` dispatch).

use alloc::vec::Vec;

use crate::bt::{BtStatus, Tick};
use crate::describe::{trace_stage_enter, trace_stage_error};

use super::unwind::unwind_frame;
use super::{CompiledSyncBt, EvalFrame, StateSlot, SyncInstrKind};

pub(super) enum VmMode {
    Enter(usize),
    Return(BtStatus),
}

pub(super) fn state_usize(slot: &StateSlot) -> usize {
    let StateSlot::Usize(val) = slot else {
        unreachable!("bt-dsl VM state slot mismatch: expected Usize");
    };
    *val
}

pub(super) fn state_usize_mut(slot: &mut StateSlot) -> &mut usize {
    let StateSlot::Usize(val) = slot else {
        unreachable!("bt-dsl VM state slot mismatch: expected Usize");
    };
    val
}

fn enter_mem_list(
    pc: usize,
    state_idx: u16,
    child_pcs: &[u16],
    is_sequence: bool,
    state: &mut [StateSlot],
    stack: &mut Vec<EvalFrame>,
) -> VmMode {
    let sidx = usize::from(state_idx);
    let start = state_usize(&state[sidx]);
    if start >= child_pcs.len() {
        *state_usize_mut(&mut state[sidx]) = 0;
        return VmMode::Return(if is_sequence {
            BtStatus::Success
        } else {
            BtStatus::Failure
        });
    }
    let instr_pc = u16::try_from(pc).expect("validated pc");
    let idx = u16::try_from(start).expect("validated child idx");
    stack.push(if is_sequence {
        EvalFrame::SequenceMem { instr_pc, idx }
    } else {
        EvalFrame::FallbackMem { instr_pc, idx }
    });
    VmMode::Enter(usize::from(child_pcs[start]))
}

impl<B, Err> CompiledSyncBt<B, Err> {
    #[allow(clippy::too_many_lines)]
    pub(super) fn tick_sync(&mut self, mut bb: B) -> Result<Tick<B>, Err> {
        let Self {
            instrs,
            state,
            stack,
            ..
        } = self;

        stack.clear();
        let mut mode = VmMode::Enter(0);

        loop {
            match mode {
                VmMode::Enter(pc) => {
                    let subtree_end = instrs[pc].subtree_end;
                    if let Some(lbl) = instrs[pc].label.as_deref() {
                        trace_stage_enter(lbl, instrs[pc].kind.operator_name());
                    }

                    mode = match &mut instrs[pc].kind {
                        SyncInstrKind::Condition(f) => VmMode::Return(if f(&bb) {
                            BtStatus::Success
                        } else {
                            BtStatus::Failure
                        }),
                        SyncInstrKind::Action(f) => VmMode::Return(f(&mut bb)),
                        SyncInstrKind::TryAction(f) => match f(&mut bb) {
                            Ok(status) => VmMode::Return(status),
                            Err(err) => {
                                trace_stage_error(instrs[pc].label.as_deref(), "try_action");
                                return Err(err);
                            }
                        },
                        SyncInstrKind::RegisteredSub(sub) => {
                            let tick = sub.tick_subtree(bb)?;
                            bb = tick.ctx;
                            VmMode::Return(tick.status)
                        }
                        SyncInstrKind::SubScope => VmMode::Enter(pc + 1),

                        SyncInstrKind::Sequence => {
                            if usize::from(subtree_end) == pc + 1 {
                                VmMode::Return(BtStatus::Success)
                            } else {
                                stack.push(EvalFrame::Sequence {
                                    next_pc: instrs[pc + 1].subtree_end,
                                    end_pc: subtree_end,
                                });
                                VmMode::Enter(pc + 1)
                            }
                        }
                        SyncInstrKind::Fallback => {
                            if usize::from(subtree_end) == pc + 1 {
                                VmMode::Return(BtStatus::Failure)
                            } else {
                                stack.push(EvalFrame::Fallback {
                                    next_pc: instrs[pc + 1].subtree_end,
                                    end_pc: subtree_end,
                                });
                                VmMode::Enter(pc + 1)
                            }
                        }
                        SyncInstrKind::SequenceMem {
                            state_idx,
                            child_pcs,
                        } => enter_mem_list(pc, *state_idx, child_pcs, true, state, stack),
                        SyncInstrKind::FallbackMem {
                            state_idx,
                            child_pcs,
                        } => enter_mem_list(pc, *state_idx, child_pcs, false, state, stack),

                        SyncInstrKind::SequenceThreshold { k, total } => {
                            let (k, total) = (*k, *total);
                            stack.push(EvalFrame::SequenceThreshold {
                                next_pc: instrs[pc + 1].subtree_end,
                                end_pc: subtree_end,
                                k,
                                succ: 0,
                                rem: total,
                            });
                            VmMode::Enter(pc + 1)
                        }

                        SyncInstrKind::RandomFallback {
                            rng,
                            child_pcs,
                            shuffled_pcs,
                        } => {
                            let n = child_pcs.len();
                            if n == 0 {
                                VmMode::Return(BtStatus::Failure)
                            } else if n == 1 {
                                VmMode::Enter(usize::from(child_pcs[0]))
                            } else {
                                shuffled_pcs.copy_from_slice(child_pcs);
                                let mut i = n;
                                while i > 1 {
                                    let j = rng(i) % i;
                                    i -= 1;
                                    shuffled_pcs.swap(i, j);
                                }
                                stack.push(EvalFrame::RandomFallback {
                                    instr_pc: u16::try_from(pc).expect("validated pc"),
                                    step: 0,
                                });
                                VmMode::Enter(usize::from(shuffled_pcs[0]))
                            }
                        }

                        SyncInstrKind::Decision { cond, else_pc } => {
                            let target = if cond(&bb) {
                                pc + 1
                            } else {
                                usize::from(*else_pc)
                            };
                            VmMode::Enter(target)
                        }
                        SyncInstrKind::Guard { cond } => {
                            if cond(&bb) {
                                VmMode::Enter(pc + 1)
                            } else {
                                VmMode::Return(BtStatus::Success)
                            }
                        }
                        SyncInstrKind::Switch {
                            key_fn,
                            cases,
                            default_pc,
                        } => {
                            let key = key_fn(&bb);
                            let target = match cases.binary_search_by(|(k, _)| k.cmp(&key)) {
                                Ok(idx) => usize::from(cases[idx].1),
                                Err(_) => usize::from(*default_pc),
                            };
                            VmMode::Enter(target)
                        }

                        SyncInstrKind::Invert => {
                            stack.push(EvalFrame::Invert);
                            VmMode::Enter(pc + 1)
                        }
                        SyncInstrKind::ForceSuccess => {
                            stack.push(EvalFrame::ForceSuccess);
                            VmMode::Enter(pc + 1)
                        }
                        SyncInstrKind::ForceFailure => {
                            stack.push(EvalFrame::ForceFailure);
                            VmMode::Enter(pc + 1)
                        }
                        SyncInstrKind::RunOnce { state_idx } => {
                            let sidx = *state_idx;
                            let StateSlot::Once(cached) = &state[usize::from(sidx)] else {
                                unreachable!("expected Once state slot");
                            };
                            if let Some(st) = *cached {
                                VmMode::Return(st)
                            } else {
                                stack.push(EvalFrame::RunOnce { state_idx: sidx });
                                VmMode::Enter(pc + 1)
                            }
                        }
                        #[cfg(feature = "std")]
                        SyncInstrKind::Cooldown {
                            duration,
                            state_idx,
                        } => {
                            let (sidx, dur) = (*state_idx, *duration);
                            let StateSlot::Cooldown(last) = &state[usize::from(sidx)] else {
                                unreachable!("expected Cooldown state slot");
                            };
                            let ready = last.is_none_or(|t| {
                                crate::__private::now_instant().saturating_duration_since(t) >= dur
                            });
                            if ready {
                                stack.push(EvalFrame::Cooldown { state_idx: sidx });
                                VmMode::Enter(pc + 1)
                            } else {
                                VmMode::Return(BtStatus::Failure)
                            }
                        }

                        SyncInstrKind::Retry { max_attempts } => {
                            if *max_attempts == 0 {
                                VmMode::Return(BtStatus::Failure)
                            } else {
                                stack.push(EvalFrame::Retry {
                                    child_pc: u16::try_from(pc + 1).expect("validated pc"),
                                    remaining: *max_attempts - 1,
                                });
                                VmMode::Enter(pc + 1)
                            }
                        }
                        SyncInstrKind::RetryTicks {
                            max_attempts,
                            state_idx,
                        } => {
                            if *max_attempts == 0 {
                                VmMode::Return(BtStatus::Failure)
                            } else {
                                stack.push(EvalFrame::RetryTicks {
                                    max_attempts: *max_attempts,
                                    state_idx: *state_idx,
                                });
                                VmMode::Enter(pc + 1)
                            }
                        }
                        SyncInstrKind::RetryUntilSuccess => {
                            stack.push(EvalFrame::RetryUntilSuccess {
                                child_pc: u16::try_from(pc + 1).expect("validated pc"),
                            });
                            VmMode::Enter(pc + 1)
                        }
                        SyncInstrKind::RetryUntilFailure => {
                            stack.push(EvalFrame::RetryUntilFailure {
                                child_pc: u16::try_from(pc + 1).expect("validated pc"),
                            });
                            VmMode::Enter(pc + 1)
                        }
                        SyncInstrKind::RepeatN { count } => {
                            if *count == 0 {
                                VmMode::Return(BtStatus::Success)
                            } else {
                                stack.push(EvalFrame::RepeatN {
                                    child_pc: u16::try_from(pc + 1).expect("validated pc"),
                                    remaining: *count - 1,
                                });
                                VmMode::Enter(pc + 1)
                            }
                        }
                        SyncInstrKind::RepeatWhile { cond } => {
                            if cond(&bb) {
                                stack.push(EvalFrame::RepeatWhile {
                                    instr_pc: u16::try_from(pc).expect("validated pc"),
                                });
                                VmMode::Enter(pc + 1)
                            } else {
                                VmMode::Return(BtStatus::Success)
                            }
                        }
                        SyncInstrKind::RepeatUntil { cond } => {
                            if cond(&bb) {
                                VmMode::Return(BtStatus::Success)
                            } else {
                                stack.push(EvalFrame::RepeatUntil {
                                    instr_pc: u16::try_from(pc).expect("validated pc"),
                                });
                                VmMode::Enter(pc + 1)
                            }
                        }
                        SyncInstrKind::DoWhile { .. } => {
                            stack.push(EvalFrame::DoWhile {
                                instr_pc: u16::try_from(pc).expect("validated pc"),
                            });
                            VmMode::Enter(pc + 1)
                        }
                    };
                }

                VmMode::Return(status) => {
                    let Some(next_mode) = unwind_frame(&bb, status, instrs, state, stack) else {
                        return Ok(Tick::new(bb, status));
                    };
                    mode = next_mode;
                }
            }
        }
    }
}
