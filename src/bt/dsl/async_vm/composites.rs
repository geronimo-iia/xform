//! Composite, branching, multi-way `switch`, and unary sync decorator lowering for
//! [`AsyncCompiler`].

use alloc::format;
use alloc::string::{String, ToString as _};
use alloc::vec;
use alloc::vec::Vec;

use crate::describe::{StageDescriptor, StageKind};

use super::super::ast::{BtNodeKind, BtNodeSpec, DslKey, DurationChildSpec};
use super::super::error::DslError;
use super::super::sync_vm::{
    StateSlot, SyncInstrKind, check_no_outer_with, resolve_inner_with, stage_desc, to_u16,
};
use super::AsyncInstrKind;
use super::compile::AsyncCompiler;

impl<B, Err> AsyncCompiler<'_, B, Err> {
    #[allow(clippy::too_many_lines)]
    pub(super) fn compile_composite(
        &mut self,
        node: &BtNodeSpec,
        lbl: Option<&str>,
        op: &'static str,
        path: &str,
        depth: usize,
    ) -> Result<StageDescriptor, DslError> {
        match &node.kind {
            BtNodeKind::Sequence(children) => {
                check_no_outer_with(node, path)?;
                self.compile_seq_or_fallback(
                    lbl,
                    op,
                    SyncInstrKind::Sequence,
                    children,
                    path,
                    depth,
                )
            }
            BtNodeKind::Fallback(children) => {
                check_no_outer_with(node, path)?;
                self.compile_seq_or_fallback(
                    lbl,
                    op,
                    SyncInstrKind::Fallback,
                    children,
                    path,
                    depth,
                )
            }
            BtNodeKind::SequenceMem(children) => {
                check_no_outer_with(node, path)?;
                self.compile_mem_list(lbl, op, true, children, path, depth)
            }
            BtNodeKind::FallbackMem(children) => {
                check_no_outer_with(node, path)?;
                self.compile_mem_list(lbl, op, false, children, path, depth)
            }
            BtNodeKind::SequenceThreshold(s) => {
                check_no_outer_with(node, path)?;
                let k_u16 = to_u16(s.k, path)?;
                let total_u16 = to_u16(s.children.len(), path)?;
                let idx = self.reserve_instr(
                    lbl.or(Some(op)),
                    AsyncInstrKind::Sync(SyncInstrKind::SequenceThreshold {
                        k: k_u16,
                        total: total_u16,
                    }),
                    path,
                )?;
                let next_d = self.bump_depth(depth);
                let mut child_descs = Vec::with_capacity(s.children.len());
                for (i, c) in s.children.iter().enumerate() {
                    let c_path = format!("{path}.sequence_threshold[{i}]");
                    child_descs.push(self.compile_node(c, &c_path, next_d)?);
                }
                self.patch_end(idx, path)?;
                Ok(stage_desc(
                    op,
                    lbl,
                    StageKind::Composite,
                    Some(format!("k = {}", s.k)),
                    child_descs,
                ))
            }
            BtNodeKind::RandomFallback(s) => {
                let params = resolve_inner_with(node, s.with.as_ref(), path)?;
                let rng = self.reg.build_rng(&s.rng, params, path)?;
                let idx = self.reserve_instr(
                    lbl.or(Some(op)),
                    AsyncInstrKind::Sync(SyncInstrKind::Fallback),
                    path,
                )?;
                let next_d = if s.children.len() > 1 {
                    self.bump_depth(depth)
                } else {
                    depth
                };
                let mut child_pcs = Vec::with_capacity(s.children.len());
                let mut child_descs = Vec::with_capacity(s.children.len());
                for (i, c) in s.children.iter().enumerate() {
                    let c_path = format!("{path}.random_fallback[{i}]");
                    child_pcs.push(to_u16(self.instrs.len(), &c_path)?);
                    child_descs.push(self.compile_node(c, &c_path, next_d)?);
                }
                let shuffled_pcs = child_pcs.clone().into_boxed_slice();
                self.instrs[idx].kind = AsyncInstrKind::Sync(SyncInstrKind::RandomFallback {
                    rng,
                    child_pcs: child_pcs.into_boxed_slice(),
                    shuffled_pcs,
                });
                self.patch_end(idx, path)?;
                Ok(stage_desc(op, lbl, StageKind::Composite, None, child_descs))
            }
            BtNodeKind::Decision(s) => {
                let params = resolve_inner_with(node, s.with.as_ref(), path)?;
                let cond = self.reg.build_condition(&s.cond, params, path)?;
                let idx = self.reserve_instr(
                    lbl.or(Some(op)),
                    AsyncInstrKind::Sync(SyncInstrKind::Sequence),
                    path,
                )?;
                let then_desc =
                    self.compile_node(&s.then, &format!("{path}.decision.then"), depth)?;
                let else_pc = to_u16(self.instrs.len(), path)?;
                let else_desc =
                    self.compile_node(&s.otherwise, &format!("{path}.decision.else"), depth)?;
                self.instrs[idx].kind =
                    AsyncInstrKind::Sync(SyncInstrKind::Decision { cond, else_pc });
                self.patch_end(idx, path)?;
                Ok(stage_desc(
                    op,
                    lbl,
                    StageKind::Composite,
                    None,
                    vec![then_desc, else_desc],
                ))
            }
            BtNodeKind::Guard(s) => {
                let params = resolve_inner_with(node, s.with.as_ref(), path)?;
                let cond = self.reg.build_condition(&s.cond, params, path)?;
                let idx = self.reserve_instr(
                    lbl.or(Some(op)),
                    AsyncInstrKind::Sync(SyncInstrKind::Guard { cond }),
                    path,
                )?;
                let child_desc = self.compile_node(&s.child, &format!("{path}.guard"), depth)?;
                self.patch_end(idx, path)?;
                Ok(stage_desc(
                    op,
                    lbl,
                    StageKind::Composite,
                    None,
                    vec![child_desc],
                ))
            }
            BtNodeKind::Switch(s) => {
                check_no_outer_with(node, path)?;
                let key_fn = self.reg.build_key(&s.key, path)?;
                let idx = self.reserve_instr(
                    lbl.or(Some(op)),
                    AsyncInstrKind::Sync(SyncInstrKind::Sequence),
                    path,
                )?;
                let mut cases = Vec::with_capacity(s.cases.len());
                let mut child_descs = Vec::with_capacity(s.cases.len() + 1);
                for (key, c) in &s.cases {
                    let c_path = format!("{path}.switch[{key}]");
                    let case_pc = to_u16(self.instrs.len(), &c_path)?;
                    cases.push((key.clone(), case_pc));
                    if let DslKey::String(raw) = key {
                        if raw == "true" && !s.cases.contains_key(&DslKey::Bool(true)) {
                            cases.push((DslKey::Bool(true), case_pc));
                        } else if raw == "false" && !s.cases.contains_key(&DslKey::Bool(false)) {
                            cases.push((DslKey::Bool(false), case_pc));
                        } else if let Ok(n) = raw.parse::<i64>()
                            && n.to_string() == *raw
                            && !s.cases.contains_key(&DslKey::I64(n))
                        {
                            cases.push((DslKey::I64(n), case_pc));
                        }
                    }
                    child_descs.push(self.compile_node(c, &c_path, depth)?);
                }
                cases.sort_by(|(a, _), (b, _)| a.cmp(b));
                let def_path = format!("{path}.switch.default");
                let default_pc = to_u16(self.instrs.len(), &def_path)?;
                child_descs.push(self.compile_node(&s.default, &def_path, depth)?);
                self.instrs[idx].kind = AsyncInstrKind::Sync(SyncInstrKind::Switch {
                    key_fn,
                    cases: cases.into_boxed_slice(),
                    default_pc,
                });
                self.patch_end(idx, path)?;
                Ok(stage_desc(op, lbl, StageKind::Composite, None, child_descs))
            }
            _ => unreachable!("non-composite passed to compile_composite"),
        }
    }

    pub(super) fn compile_cooldown(
        &mut self,
        node: &BtNodeSpec,
        s: &DurationChildSpec,
        lbl: Option<&str>,
        op: &'static str,
        path: &str,
        depth: usize,
    ) -> Result<StageDescriptor, DslError> {
        #[cfg(feature = "std")]
        {
            check_no_outer_with(node, path)?;
            let duration = s.duration.as_duration();
            let state_idx = self.push_state(StateSlot::Cooldown(None), path)?;
            let detail = Some(format!("cooldown = {duration:?}"));
            self.compile_sync_unary(
                lbl,
                op,
                SyncInstrKind::Cooldown {
                    duration,
                    state_idx,
                },
                detail,
                &s.child,
                path,
                depth,
            )
        }
        #[cfg(not(feature = "std"))]
        {
            let _ = (node, s, lbl, op, depth);
            Err(DslError::FeatureRequired {
                path: String::from(path),
                operator: "cooldown",
                feature: "std",
            })
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn compile_sync_unary(
        &mut self,
        lbl: Option<&str>,
        op: &'static str,
        kind: SyncInstrKind<B, Err>,
        detail: Option<String>,
        child: &BtNodeSpec,
        path: &str,
        depth: usize,
    ) -> Result<StageDescriptor, DslError> {
        let idx = self.reserve_instr(lbl.or(Some(op)), AsyncInstrKind::Sync(kind), path)?;
        let next_d = self.bump_depth(depth);
        let child_desc = self.compile_node(child, &format!("{path}.{op}"), next_d)?;
        self.patch_end(idx, path)?;
        Ok(stage_desc(
            op,
            lbl,
            StageKind::Composite,
            detail,
            vec![child_desc],
        ))
    }

    fn compile_seq_or_fallback(
        &mut self,
        lbl: Option<&str>,
        op: &'static str,
        kind: SyncInstrKind<B, Err>,
        children: &[BtNodeSpec],
        path: &str,
        depth: usize,
    ) -> Result<StageDescriptor, DslError> {
        let idx = self.reserve_instr(lbl.or(Some(op)), AsyncInstrKind::Sync(kind), path)?;
        let next_d = if children.is_empty() {
            depth
        } else {
            self.bump_depth(depth)
        };
        let mut child_descs = Vec::with_capacity(children.len());
        for (i, c) in children.iter().enumerate() {
            let c_path = format!("{path}.{op}[{i}]");
            child_descs.push(self.compile_node(c, &c_path, next_d)?);
        }
        self.patch_end(idx, path)?;
        Ok(stage_desc(op, lbl, StageKind::Composite, None, child_descs))
    }

    fn compile_mem_list(
        &mut self,
        lbl: Option<&str>,
        op: &'static str,
        is_sequence: bool,
        children: &[BtNodeSpec],
        path: &str,
        depth: usize,
    ) -> Result<StageDescriptor, DslError> {
        let state_idx = self.push_state(StateSlot::Usize(0), path)?;
        let idx = self.reserve_instr(
            lbl.or(Some(op)),
            AsyncInstrKind::Sync(SyncInstrKind::Sequence),
            path,
        )?;
        let next_d = if children.is_empty() {
            depth
        } else {
            self.bump_depth(depth)
        };
        let mut child_pcs = Vec::with_capacity(children.len());
        let mut child_descs = Vec::with_capacity(children.len());
        for (i, c) in children.iter().enumerate() {
            let c_path = format!("{path}.{op}[{i}]");
            child_pcs.push(to_u16(self.instrs.len(), &c_path)?);
            child_descs.push(self.compile_node(c, &c_path, next_d)?);
        }
        let child_pcs = child_pcs.into_boxed_slice();
        self.instrs[idx].kind = AsyncInstrKind::Sync(if is_sequence {
            SyncInstrKind::SequenceMem {
                state_idx,
                child_pcs,
            }
        } else {
            SyncInstrKind::FallbackMem {
                state_idx,
                child_pcs,
            }
        });
        self.patch_end(idx, path)?;
        Ok(stage_desc(op, lbl, StageKind::Composite, None, child_descs))
    }
}
