//! Pre-order AST-to-bytecode compiler and `PipelineDescriptor` builder for [`CompiledAsyncBt`].

use alloc::borrow::Cow;
use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::{String, ToString as _};
use alloc::vec;
use alloc::vec::Vec;

use crate::bt::Tick;
use crate::describe::{PipelineDescriptor, StageDescriptor, StageKind};

use super::super::ast::{BtNodeKind, BtNodeSpec, BtSpec};
use super::super::error::DslError;
use super::super::registry::{BtRegistry, SubtreeTarget};
use super::super::sync_vm::{
    StateSlot, SyncInstrKind, check_no_outer_with, resolve_inner_with, stage_desc, to_u16,
};
use super::super::validate::CompileLimits;
use super::{AsyncInstr, AsyncInstrKind, CompiledAsyncBt};

pub(in crate::bt::dsl) fn compile_async_tree<B, Err>(
    reg: &BtRegistry<B, Err>,
    spec: &BtSpec,
    limits: &CompileLimits,
) -> Result<CompiledAsyncBt<B, Err>, DslError> {
    spec.validate(limits)?;
    compile_async_subtree_named(
        reg,
        &spec.root,
        &spec.definitions,
        "root",
        spec.name.as_deref(),
    )
}

#[cfg(feature = "tokio")]
pub(in crate::bt::dsl) fn compile_async_subtree<B, Err>(
    reg: &BtRegistry<B, Err>,
    root: &BtNodeSpec,
    definitions: &BTreeMap<String, BtNodeSpec>,
    root_path: &str,
) -> Result<CompiledAsyncBt<B, Err>, DslError> {
    compile_async_subtree_named(reg, root, definitions, root_path, None)
}

fn compile_async_subtree_named<B, Err>(
    reg: &BtRegistry<B, Err>,
    root: &BtNodeSpec,
    definitions: &BTreeMap<String, BtNodeSpec>,
    root_path: &str,
    name: Option<&str>,
) -> Result<CompiledAsyncBt<B, Err>, DslError> {
    let mut compiler = AsyncCompiler {
        reg,
        definitions,
        instrs: Vec::new(),
        state: Vec::new(),
        max_frames: 0,
    };
    let root_stage = compiler.compile_node(root, root_path, 0)?;
    let descriptor = PipelineDescriptor {
        name: name.map(|s| Cow::Owned(s.to_string())),
        input_type: Cow::Borrowed(core::any::type_name::<B>()),
        output_type: Cow::Borrowed(core::any::type_name::<Tick<B>>()),
        error_type: Cow::Borrowed(core::any::type_name::<Err>()),
        is_async: true,
        stages: vec![root_stage],
    };
    Ok(CompiledAsyncBt {
        instrs: compiler.instrs.into_boxed_slice(),
        state: compiler.state.into_boxed_slice(),
        stack: Vec::with_capacity(compiler.max_frames),
        descriptor,
        on_error: None,
    })
}

pub(super) struct AsyncCompiler<'a, B, Err> {
    pub(super) reg: &'a BtRegistry<B, Err>,
    pub(super) definitions: &'a BTreeMap<String, BtNodeSpec>,
    pub(super) instrs: Vec<AsyncInstr<B, Err>>,
    pub(super) state: Vec<StateSlot>,
    pub(super) max_frames: usize,
}

impl<B, Err> AsyncCompiler<'_, B, Err> {
    pub(super) fn bump_depth(&mut self, depth: usize) -> usize {
        let next = depth + 1;
        if next > self.max_frames {
            self.max_frames = next;
        }
        next
    }

    pub(super) fn push_state(&mut self, slot: StateSlot, path: &str) -> Result<u16, DslError> {
        let idx = to_u16(self.state.len(), path)?;
        self.state.push(slot);
        Ok(idx)
    }

    pub(super) fn emit_leaf(
        &mut self,
        label: Option<&str>,
        kind: AsyncInstrKind<B, Err>,
        path: &str,
    ) -> Result<(), DslError> {
        let end = to_u16(self.instrs.len() + 1, path)?;
        self.instrs.push(AsyncInstr {
            label: label.map(Box::from),
            subtree_end: end,
            kind,
        });
        Ok(())
    }

    pub(super) fn reserve_instr(
        &mut self,
        label: Option<&str>,
        placeholder: AsyncInstrKind<B, Err>,
        path: &str,
    ) -> Result<usize, DslError> {
        let idx = self.instrs.len();
        let _ = to_u16(idx, path)?;
        self.instrs.push(AsyncInstr {
            label: label.map(Box::from),
            subtree_end: 0,
            kind: placeholder,
        });
        Ok(idx)
    }

    pub(super) fn patch_end(&mut self, idx: usize, path: &str) -> Result<(), DslError> {
        self.instrs[idx].subtree_end = to_u16(self.instrs.len(), path)?;
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn compile_node(
        &mut self,
        node: &BtNodeSpec,
        path: &str,
        depth: usize,
    ) -> Result<StageDescriptor, DslError> {
        let lbl = node.label.as_deref();
        let op = node.kind.operator_name();

        match &node.kind {
            BtNodeKind::Condition(name) => {
                let f = self.reg.build_condition(name, node.with.as_ref(), path)?;
                let effective = lbl.or(Some(name.as_str()));
                self.emit_leaf(
                    effective,
                    AsyncInstrKind::Sync(SyncInstrKind::Condition(f)),
                    path,
                )?;
                Ok(stage_desc(op, lbl, StageKind::Stateless, None, Vec::new()))
            }
            BtNodeKind::Action(name) => {
                let f = self.reg.build_action(name, node.with.as_ref(), path)?;
                let effective = lbl.or(Some(name.as_str()));
                self.emit_leaf(
                    effective,
                    AsyncInstrKind::Sync(SyncInstrKind::Action(f)),
                    path,
                )?;
                Ok(stage_desc(op, lbl, StageKind::Stateless, None, Vec::new()))
            }
            BtNodeKind::TryAction(name) => {
                let f = self.reg.build_try_action(name, node.with.as_ref(), path)?;
                let effective = lbl.or(Some(name.as_str()));
                self.emit_leaf(
                    effective,
                    AsyncInstrKind::Sync(SyncInstrKind::TryAction(f)),
                    path,
                )?;
                Ok(stage_desc(op, lbl, StageKind::Fallible, None, Vec::new()))
            }
            BtNodeKind::ActionAsync(name) => {
                let f = self
                    .reg
                    .build_action_async(name, node.with.as_ref(), path)?;
                let effective = lbl.or(Some(name.as_str()));
                self.emit_leaf(effective, AsyncInstrKind::ActionAsync(f), path)?;
                Ok(stage_desc(op, lbl, StageKind::Async, None, Vec::new()))
            }
            BtNodeKind::TryActionAsync(name) => {
                let f = self
                    .reg
                    .build_try_action_async(name, node.with.as_ref(), path)?;
                let effective = lbl.or(Some(name.as_str()));
                self.emit_leaf(effective, AsyncInstrKind::TryActionAsync(f), path)?;
                Ok(stage_desc(op, lbl, StageKind::Async, None, Vec::new()))
            }
            BtNodeKind::Sub(name) => self.compile_sub(node, name, lbl, path, depth),

            BtNodeKind::Sequence(_)
            | BtNodeKind::Fallback(_)
            | BtNodeKind::SequenceMem(_)
            | BtNodeKind::FallbackMem(_)
            | BtNodeKind::SequenceThreshold(_)
            | BtNodeKind::RandomFallback(_)
            | BtNodeKind::Decision(_)
            | BtNodeKind::Guard(_)
            | BtNodeKind::Switch(_) => self.compile_composite(node, lbl, op, path, depth),

            BtNodeKind::Invert(c) => {
                check_no_outer_with(node, path)?;
                self.compile_sync_unary(lbl, op, SyncInstrKind::Invert, None, c, path, depth)
            }
            BtNodeKind::ForceSuccess(c) => {
                check_no_outer_with(node, path)?;
                self.compile_sync_unary(lbl, op, SyncInstrKind::ForceSuccess, None, c, path, depth)
            }
            BtNodeKind::ForceFailure(c) => {
                check_no_outer_with(node, path)?;
                self.compile_sync_unary(lbl, op, SyncInstrKind::ForceFailure, None, c, path, depth)
            }
            BtNodeKind::RunOnce(c) => {
                check_no_outer_with(node, path)?;
                let state_idx = self.push_state(StateSlot::Once(None), path)?;
                let kind = SyncInstrKind::RunOnce { state_idx };
                self.compile_sync_unary(lbl, op, kind, None, c, path, depth)
            }
            BtNodeKind::Cooldown(s) => self.compile_cooldown(node, s, lbl, op, path, depth),
            BtNodeKind::Retry(s) => {
                check_no_outer_with(node, path)?;
                let detail = Some(format!("n = {}", s.n));
                let kind = SyncInstrKind::Retry { max_attempts: s.n };
                self.compile_sync_unary(lbl, op, kind, detail, &s.child, path, depth)
            }
            BtNodeKind::RetryTicks(s) => {
                check_no_outer_with(node, path)?;
                let state_idx = self.push_state(StateSlot::Usize(0), path)?;
                let detail = Some(format!("n = {}", s.n));
                let kind = SyncInstrKind::RetryTicks {
                    max_attempts: s.n,
                    state_idx,
                };
                self.compile_sync_unary(lbl, op, kind, detail, &s.child, path, depth)
            }
            BtNodeKind::RetryUntilSuccess(c) => {
                check_no_outer_with(node, path)?;
                let kind = SyncInstrKind::RetryUntilSuccess;
                self.compile_sync_unary(lbl, op, kind, None, c, path, depth)
            }
            BtNodeKind::RetryUntilFailure(c) => {
                check_no_outer_with(node, path)?;
                let kind = SyncInstrKind::RetryUntilFailure;
                self.compile_sync_unary(lbl, op, kind, None, c, path, depth)
            }
            BtNodeKind::RepeatN(s) => {
                check_no_outer_with(node, path)?;
                let detail = Some(format!("n = {}", s.n));
                let kind = SyncInstrKind::RepeatN { count: s.n };
                self.compile_sync_unary(lbl, op, kind, detail, &s.child, path, depth)
            }
            BtNodeKind::RepeatWhile(s) => {
                let params = resolve_inner_with(node, s.with.as_ref(), path)?;
                let cond = self.reg.build_condition(&s.cond, params, path)?;
                let kind = SyncInstrKind::RepeatWhile { cond };
                self.compile_sync_unary(lbl, op, kind, None, &s.child, path, depth)
            }
            BtNodeKind::RepeatUntil(s) => {
                let params = resolve_inner_with(node, s.with.as_ref(), path)?;
                let cond = self.reg.build_condition(&s.cond, params, path)?;
                let kind = SyncInstrKind::RepeatUntil { cond };
                self.compile_sync_unary(lbl, op, kind, None, &s.child, path, depth)
            }
            BtNodeKind::DoWhile(s) => {
                let params = resolve_inner_with(node, s.with.as_ref(), path)?;
                let cond = self.reg.build_condition(&s.cond, params, path)?;
                let kind = SyncInstrKind::DoWhile { cond };
                self.compile_sync_unary(lbl, op, kind, None, &s.child, path, depth)
            }
            BtNodeKind::DelayAsync(s) => self.compile_delay_async(node, s, lbl, op, path, depth),
            BtNodeKind::Timeout(s) => self.compile_timeout(node, s, lbl, op, path),
            BtNodeKind::ParallelRace(children) => {
                self.compile_parallel_race(node, children, lbl, op, path)
            }
            BtNodeKind::ParallelJoin(s) => self.compile_parallel_join(node, s, lbl, op, path),
        }
    }

    fn compile_sub(
        &mut self,
        node: &BtNodeSpec,
        name: &str,
        lbl: Option<&str>,
        path: &str,
        depth: usize,
    ) -> Result<StageDescriptor, DslError> {
        if let Some(def) = self.definitions.get(name) {
            check_no_outer_with(node, path)?;
            let sub_path = format!("{path}.sub[{name}]");
            let def_desc = if lbl.is_some() {
                let idx =
                    self.reserve_instr(lbl, AsyncInstrKind::Sync(SyncInstrKind::SubScope), path)?;
                let d = self.compile_node(def, &sub_path, depth)?;
                self.patch_end(idx, path)?;
                d
            } else {
                self.compile_node(def, &sub_path, depth)?
            };
            Ok(stage_desc(
                "sub",
                lbl,
                StageKind::Composite,
                Some(name.to_string()),
                vec![def_desc],
            ))
        } else {
            match self.reg.build_any_subtree(name, node.with.as_ref(), path)? {
                SubtreeTarget::Sync(sub) => {
                    let sub_desc = sub.describe_subtree();
                    let effective = lbl.or(Some(name));
                    self.emit_leaf(
                        effective,
                        AsyncInstrKind::Sync(SyncInstrKind::RegisteredSub(sub)),
                        path,
                    )?;
                    Ok(stage_desc(
                        "sub",
                        lbl,
                        StageKind::Composite,
                        sub_desc.name.map(Cow::into_owned),
                        sub_desc.stages,
                    ))
                }
                SubtreeTarget::Async(sub) => {
                    let sub_desc = sub.describe_subtree();
                    let effective = lbl.or(Some(name));
                    self.emit_leaf(effective, AsyncInstrKind::RegisteredSubAsync(sub), path)?;
                    Ok(stage_desc(
                        "sub",
                        lbl,
                        StageKind::Composite,
                        sub_desc.name.map(Cow::into_owned),
                        sub_desc.stages,
                    ))
                }
            }
        }
    }
}
