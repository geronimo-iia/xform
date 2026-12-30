//! Tokio timer and concurrent composite (`delay_async`, `timeout`, `parallel_race`,
//! `parallel_join`) lowering for [`AsyncCompiler`].

#[cfg(feature = "tokio")]
use alloc::boxed::Box;
#[cfg(feature = "tokio")]
use alloc::format;
#[cfg(not(feature = "tokio"))]
use alloc::string::String;
#[cfg(feature = "tokio")]
use alloc::string::ToString as _;
#[cfg(feature = "tokio")]
use alloc::vec;
#[cfg(feature = "tokio")]
use alloc::vec::Vec;

use crate::describe::StageDescriptor;
#[cfg(feature = "tokio")]
use crate::describe::StageKind;

use super::super::ast::{BtNodeSpec, DurationChildSpec, ParallelJoinSpec};
use super::super::error::DslError;
#[cfg(feature = "tokio")]
use super::super::sync_vm::{check_no_outer_with, stage_desc};
#[cfg(feature = "tokio")]
use super::AsyncInstrKind;
use super::compile::AsyncCompiler;
#[cfg(feature = "tokio")]
use super::compile::compile_async_subtree;

impl<B, Err> AsyncCompiler<'_, B, Err> {
    pub(super) fn compile_delay_async(
        &mut self,
        node: &BtNodeSpec,
        s: &DurationChildSpec,
        lbl: Option<&str>,
        op: &'static str,
        path: &str,
        depth: usize,
    ) -> Result<StageDescriptor, DslError> {
        #[cfg(feature = "tokio")]
        {
            check_no_outer_with(node, path)?;
            let duration = s.duration.as_duration();
            let detail = Some(format!("delay = {duration:?}"));
            let idx = self.reserve_instr(
                lbl.or(Some(op)),
                AsyncInstrKind::DelayAsync { duration },
                path,
            )?;
            let child_desc = self.compile_node(&s.child, &format!("{path}.delay_async"), depth)?;
            self.patch_end(idx, path)?;
            Ok(stage_desc(
                op,
                lbl,
                StageKind::Composite,
                detail,
                vec![child_desc],
            ))
        }
        #[cfg(not(feature = "tokio"))]
        {
            let _ = (node, s, lbl, op, depth);
            Err(DslError::FeatureRequired {
                path: String::from(path),
                operator: "delay_async",
                feature: "tokio",
            })
        }
    }

    pub(super) fn compile_timeout(
        &mut self,
        node: &BtNodeSpec,
        s: &DurationChildSpec,
        lbl: Option<&str>,
        op: &'static str,
        path: &str,
    ) -> Result<StageDescriptor, DslError> {
        #[cfg(feature = "tokio")]
        {
            check_no_outer_with(node, path)?;
            let Some(clone_fn) = self.reg.clone_fn() else {
                return Err(DslError::CloneRequired {
                    path: path.to_string(),
                    operator: "timeout",
                });
            };
            let duration = s.duration.as_duration();
            let child_path = format!("{path}.timeout");
            let child_bt =
                compile_async_subtree(self.reg, &s.child, self.definitions, &child_path)?;
            let child_descs = child_bt.descriptor.stages.clone();
            self.emit_leaf(
                lbl.or(Some(op)),
                AsyncInstrKind::Timeout {
                    duration,
                    clone_fn,
                    child: Box::new(child_bt),
                },
                path,
            )?;
            Ok(stage_desc(
                op,
                lbl,
                StageKind::Composite,
                Some(format!("timeout = {duration:?}")),
                child_descs,
            ))
        }
        #[cfg(not(feature = "tokio"))]
        {
            let _ = (node, s, lbl, op);
            Err(DslError::FeatureRequired {
                path: String::from(path),
                operator: "timeout",
                feature: "tokio",
            })
        }
    }

    pub(super) fn compile_parallel_race(
        &mut self,
        node: &BtNodeSpec,
        children: &[BtNodeSpec],
        lbl: Option<&str>,
        op: &'static str,
        path: &str,
    ) -> Result<StageDescriptor, DslError> {
        #[cfg(feature = "tokio")]
        {
            check_no_outer_with(node, path)?;
            let Some(clone_fn) = self.reg.clone_fn() else {
                return Err(DslError::CloneRequired {
                    path: path.to_string(),
                    operator: "parallel_race",
                });
            };
            let mut branches = Vec::with_capacity(children.len());
            let mut child_descs = Vec::with_capacity(children.len());
            for (i, c) in children.iter().enumerate() {
                let c_path = format!("{path}.parallel_race[{i}]");
                let branch = compile_async_subtree(self.reg, c, self.definitions, &c_path)?;
                child_descs.extend(branch.descriptor.stages.iter().cloned());
                branches.push(branch);
            }
            self.emit_leaf(
                lbl.or(Some(op)),
                AsyncInstrKind::ParallelRace {
                    clone_fn,
                    branches: branches.into_boxed_slice(),
                },
                path,
            )?;
            Ok(stage_desc(op, lbl, StageKind::Composite, None, child_descs))
        }
        #[cfg(not(feature = "tokio"))]
        {
            let _ = (node, children, lbl, op);
            Err(DslError::FeatureRequired {
                path: String::from(path),
                operator: "parallel_race",
                feature: "tokio",
            })
        }
    }

    pub(super) fn compile_parallel_join(
        &mut self,
        node: &BtNodeSpec,
        s: &ParallelJoinSpec,
        lbl: Option<&str>,
        op: &'static str,
        path: &str,
    ) -> Result<StageDescriptor, DslError> {
        #[cfg(feature = "tokio")]
        {
            check_no_outer_with(node, path)?;
            let join =
                self.reg
                    .build_join(&s.join, s.k, &s.left, &s.right, self.definitions, path)?;
            let child_descs = join.describe_children();
            self.emit_leaf(lbl.or(Some(op)), AsyncInstrKind::ParallelJoin(join), path)?;
            Ok(stage_desc(
                op,
                lbl,
                StageKind::Composite,
                Some(format!("k = {}", s.k)),
                child_descs,
            ))
        }
        #[cfg(not(feature = "tokio"))]
        {
            let _ = (node, s, lbl, op);
            Err(DslError::FeatureRequired {
                path: String::from(path),
                operator: "parallel_join",
                feature: "tokio",
            })
        }
    }
}
