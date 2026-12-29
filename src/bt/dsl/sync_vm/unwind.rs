//! Explicit control-stack `EvalFrame` unwinding (`Return` phase) shared by [`CompiledSyncBt`]
//! and [`CompiledAsyncBt`](crate::bt::dsl::CompiledAsyncBt).

use alloc::vec::Vec;

use crate::bt::BtStatus;

use super::eval::{VmMode, state_usize_mut};
use super::{EvalFrame, StateSlot, SyncInstr, SyncInstrKind};

pub(in crate::bt::dsl) trait VmInstrSlot<B, Err> {
    fn subtree_end(&self) -> u16;
    fn sync_kind(&self) -> &SyncInstrKind<B, Err>;
    fn sync_kind_mut(&mut self) -> &mut SyncInstrKind<B, Err>;
}

impl<B, Err> VmInstrSlot<B, Err> for SyncInstr<B, Err> {
    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn subtree_end(&self) -> u16 {
        self.subtree_end
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn sync_kind(&self) -> &SyncInstrKind<B, Err> {
        &self.kind
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn sync_kind_mut(&mut self) -> &mut SyncInstrKind<B, Err> {
        &mut self.kind
    }
}

fn unwind_mem_list(
    cur_idx: usize,
    state_idx: u16,
    child_pcs: &[u16],
    is_sequence: bool,
    status: BtStatus,
    state: &mut [StateSlot],
) -> Result<usize, BtStatus> {
    let sidx = usize::from(state_idx);
    let keep_going = if is_sequence {
        BtStatus::Success
    } else {
        BtStatus::Failure
    };
    if status == BtStatus::Running {
        *state_usize_mut(&mut state[sidx]) = cur_idx;
        return Err(BtStatus::Running);
    }
    if status != keep_going {
        *state_usize_mut(&mut state[sidx]) = 0;
        return Err(status);
    }
    let next_idx = cur_idx + 1;
    if next_idx < child_pcs.len() {
        Ok(next_idx)
    } else {
        *state_usize_mut(&mut state[sidx]) = 0;
        Err(keep_going)
    }
}

#[allow(clippy::too_many_lines)]
pub(in crate::bt::dsl) fn unwind_frame<B, Err, I>(
    bb: &B,
    status: BtStatus,
    instrs: &mut [I],
    state: &mut [StateSlot],
    stack: &mut Vec<EvalFrame>,
) -> Option<VmMode>
where
    I: VmInstrSlot<B, Err>,
{
    let frame = stack.last_mut()?;
    let next = match frame {
        EvalFrame::Invert => {
            stack.pop();
            VmMode::Return(status.invert())
        }
        EvalFrame::ForceSuccess => {
            stack.pop();
            VmMode::Return(match status {
                BtStatus::Running => BtStatus::Running,
                BtStatus::Success | BtStatus::Failure => BtStatus::Success,
            })
        }
        EvalFrame::ForceFailure => {
            stack.pop();
            VmMode::Return(match status {
                BtStatus::Running => BtStatus::Running,
                BtStatus::Success | BtStatus::Failure => BtStatus::Failure,
            })
        }
        EvalFrame::RunOnce { state_idx } => {
            let sidx = usize::from(*state_idx);
            stack.pop();
            if !matches!(status, BtStatus::Running) {
                state[sidx] = StateSlot::Once(Some(status));
            }
            VmMode::Return(status)
        }
        #[cfg(feature = "std")]
        EvalFrame::Cooldown { state_idx } => {
            let sidx = usize::from(*state_idx);
            stack.pop();
            if matches!(status, BtStatus::Success) {
                state[sidx] = StateSlot::Cooldown(Some(crate::__private::now_instant()));
            }
            VmMode::Return(status)
        }
        EvalFrame::Retry {
            child_pc,
            remaining,
        } => {
            if matches!(status, BtStatus::Failure) && *remaining > 0 {
                *remaining -= 1;
                VmMode::Enter(usize::from(*child_pc))
            } else {
                stack.pop();
                VmMode::Return(status)
            }
        }
        EvalFrame::RetryTicks {
            max_attempts,
            state_idx,
        } => {
            let (max_a, sidx) = (*max_attempts, usize::from(*state_idx));
            stack.pop();
            let out = match status {
                BtStatus::Success => {
                    *state_usize_mut(&mut state[sidx]) = 0;
                    BtStatus::Success
                }
                BtStatus::Running => BtStatus::Running,
                BtStatus::Failure => {
                    let attempts = state_usize_mut(&mut state[sidx]);
                    *attempts += 1;
                    if *attempts >= max_a {
                        *attempts = 0;
                        BtStatus::Failure
                    } else {
                        BtStatus::Running
                    }
                }
            };
            VmMode::Return(out)
        }
        EvalFrame::RetryUntilSuccess { child_pc } => {
            if matches!(status, BtStatus::Failure) {
                VmMode::Enter(usize::from(*child_pc))
            } else {
                stack.pop();
                VmMode::Return(status)
            }
        }
        EvalFrame::RetryUntilFailure { child_pc } => {
            if matches!(status, BtStatus::Success) {
                VmMode::Enter(usize::from(*child_pc))
            } else {
                stack.pop();
                VmMode::Return(status)
            }
        }
        EvalFrame::RepeatN {
            child_pc,
            remaining,
        } => {
            if matches!(status, BtStatus::Success) && *remaining > 0 {
                *remaining -= 1;
                VmMode::Enter(usize::from(*child_pc))
            } else {
                stack.pop();
                VmMode::Return(status)
            }
        }
        EvalFrame::RepeatWhile { instr_pc } => {
            let ipc = usize::from(*instr_pc);
            if matches!(status, BtStatus::Success) {
                let SyncInstrKind::RepeatWhile { cond } = instrs[ipc].sync_kind_mut() else {
                    unreachable!("expected RepeatWhile");
                };
                if cond(bb) {
                    VmMode::Enter(ipc + 1)
                } else {
                    stack.pop();
                    VmMode::Return(BtStatus::Success)
                }
            } else {
                stack.pop();
                VmMode::Return(status)
            }
        }
        EvalFrame::RepeatUntil { instr_pc } => {
            let ipc = usize::from(*instr_pc);
            if matches!(status, BtStatus::Success) {
                let SyncInstrKind::RepeatUntil { cond } = instrs[ipc].sync_kind_mut() else {
                    unreachable!("expected RepeatUntil");
                };
                if cond(bb) {
                    stack.pop();
                    VmMode::Return(BtStatus::Success)
                } else {
                    VmMode::Enter(ipc + 1)
                }
            } else {
                stack.pop();
                VmMode::Return(status)
            }
        }
        EvalFrame::DoWhile { instr_pc } => {
            let ipc = usize::from(*instr_pc);
            if matches!(status, BtStatus::Success) {
                let SyncInstrKind::DoWhile { cond } = instrs[ipc].sync_kind_mut() else {
                    unreachable!("expected DoWhile");
                };
                if cond(bb) {
                    VmMode::Enter(ipc + 1)
                } else {
                    stack.pop();
                    VmMode::Return(BtStatus::Success)
                }
            } else {
                stack.pop();
                VmMode::Return(status)
            }
        }
        EvalFrame::Sequence { next_pc, end_pc } => {
            if matches!(status, BtStatus::Success) && *next_pc < *end_pc {
                let cur = usize::from(*next_pc);
                *next_pc = instrs[cur].subtree_end();
                VmMode::Enter(cur)
            } else {
                stack.pop();
                VmMode::Return(status)
            }
        }
        EvalFrame::Fallback { next_pc, end_pc } => {
            if matches!(status, BtStatus::Failure) && *next_pc < *end_pc {
                let cur = usize::from(*next_pc);
                *next_pc = instrs[cur].subtree_end();
                VmMode::Enter(cur)
            } else {
                stack.pop();
                VmMode::Return(status)
            }
        }
        EvalFrame::SequenceMem { instr_pc, idx } => {
            let SyncInstrKind::SequenceMem {
                state_idx,
                child_pcs,
            } = instrs[usize::from(*instr_pc)].sync_kind()
            else {
                unreachable!("expected SequenceMem");
            };
            match unwind_mem_list(
                usize::from(*idx),
                *state_idx,
                child_pcs,
                true,
                status,
                state,
            ) {
                Ok(next_idx) => {
                    let target = usize::from(child_pcs[next_idx]);
                    *idx = u16::try_from(next_idx).expect("validated child idx");
                    VmMode::Enter(target)
                }
                Err(done_status) => {
                    stack.pop();
                    VmMode::Return(done_status)
                }
            }
        }
        EvalFrame::FallbackMem { instr_pc, idx } => {
            let SyncInstrKind::FallbackMem {
                state_idx,
                child_pcs,
            } = instrs[usize::from(*instr_pc)].sync_kind()
            else {
                unreachable!("expected FallbackMem");
            };
            match unwind_mem_list(
                usize::from(*idx),
                *state_idx,
                child_pcs,
                false,
                status,
                state,
            ) {
                Ok(next_idx) => {
                    let target = usize::from(child_pcs[next_idx]);
                    *idx = u16::try_from(next_idx).expect("validated child idx");
                    VmMode::Enter(target)
                }
                Err(done_status) => {
                    stack.pop();
                    VmMode::Return(done_status)
                }
            }
        }
        EvalFrame::SequenceThreshold {
            next_pc,
            end_pc,
            k,
            succ,
            rem,
        } => {
            *rem -= 1;
            match status {
                BtStatus::Success => {
                    *succ += 1;
                    if *succ >= *k {
                        stack.pop();
                        return Some(VmMode::Return(BtStatus::Success));
                    }
                }
                BtStatus::Failure => {
                    if *succ + *rem < *k {
                        stack.pop();
                        return Some(VmMode::Return(BtStatus::Failure));
                    }
                }
                BtStatus::Running => {
                    stack.pop();
                    return Some(VmMode::Return(BtStatus::Running));
                }
            }
            if *next_pc < *end_pc {
                let cur = usize::from(*next_pc);
                *next_pc = instrs[cur].subtree_end();
                VmMode::Enter(cur)
            } else {
                stack.pop();
                VmMode::Return(BtStatus::Failure)
            }
        }
        EvalFrame::RandomFallback { instr_pc, step } => {
            if matches!(status, BtStatus::Failure) {
                let SyncInstrKind::RandomFallback { shuffled_pcs, .. } =
                    instrs[usize::from(*instr_pc)].sync_kind()
                else {
                    unreachable!("expected RandomFallback");
                };
                let next_step = usize::from(*step) + 1;
                if next_step < shuffled_pcs.len() {
                    let target = usize::from(shuffled_pcs[next_step]);
                    *step = u16::try_from(next_step).expect("validated step");
                    VmMode::Enter(target)
                } else {
                    stack.pop();
                    VmMode::Return(BtStatus::Failure)
                }
            } else {
                stack.pop();
                VmMode::Return(status)
            }
        }
    };
    Some(next)
}
