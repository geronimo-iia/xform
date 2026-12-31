//! Internal operator lookup and typed parameter instantiation helpers on [`BtRegistry`].

#[cfg(feature = "tokio")]
use alloc::boxed::Box;
#[cfg(feature = "tokio")]
use alloc::collections::BTreeMap;
#[cfg(feature = "tokio")]
use alloc::format;
#[cfg(feature = "tokio")]
use alloc::string::String;
use alloc::string::ToString as _;

#[cfg(feature = "tokio")]
use super::super::ast::BtNodeSpec;
#[cfg(feature = "tokio")]
use super::super::async_vm::compile_async_subtree;
use super::super::error::DslError;
use super::super::param::ParamValue;
#[cfg(feature = "tokio")]
use super::JoinBox;
use super::{
    ActionAsyncFn, ActionFn, AsyncSubtreeBox, BtRegistry, CondFn, KeyFn, RngFn, SubtreeBox,
    TryActionAsyncFn, TryActionFn,
};

pub(in crate::bt::dsl) enum SubtreeTarget<B, Err> {
    Sync(SubtreeBox<B, Err>),
    Async(AsyncSubtreeBox<B, Err>),
}

impl<B, Err> BtRegistry<B, Err> {
    #[cfg(feature = "tokio")]
    pub(super) fn register_join_impl<B1, B2, S, M>(
        &mut self,
        name: String,
        split: S,
        merge: M,
        left_reg: BtRegistry<B1, Err>,
        right_reg: BtRegistry<B2, Err>,
    ) where
        B: Send + 'static,
        Err: Send + 'static,
        B1: Send + 'static,
        B2: Send + 'static,
        S: FnMut(B) -> (B1, B2) + Clone + Send + 'static,
        M: FnMut(B1, B2) -> B + Clone + Send + 'static,
    {
        self.joins.insert(
            name,
            Box::new(move |k, left_spec, right_spec, definitions, path| {
                let left_path = format!("{path}.parallel_join.left");
                let right_path = format!("{path}.parallel_join.right");
                let left_bt = compile_async_subtree(&left_reg, left_spec, definitions, &left_path)?;
                let right_bt =
                    compile_async_subtree(&right_reg, right_spec, definitions, &right_path)?;
                Ok(Box::new(crate::bt::BtParallelJoin::new(
                    k,
                    split.clone(),
                    merge.clone(),
                    left_bt,
                    right_bt,
                )))
            }),
        );
    }

    #[cfg(feature = "tokio")]
    pub(in crate::bt::dsl) const fn clone_fn(&self) -> Option<fn(&B) -> B> {
        self.clone_fn
    }

    pub(in crate::bt::dsl) fn build_condition(
        &self,
        name: &str,
        with: Option<&ParamValue>,
        path: &str,
    ) -> Result<CondFn<B>, DslError> {
        let Some(factory) = self.conditions.get(name) else {
            return Err(DslError::UnknownOperator {
                path: path.to_string(),
                kind: "condition",
                name: name.to_string(),
            });
        };
        factory(with.unwrap_or(&ParamValue::Null)).map_err(|error| DslError::InvalidParams {
            path: path.to_string(),
            operator: name.to_string(),
            error,
        })
    }

    pub(in crate::bt::dsl) fn build_action(
        &self,
        name: &str,
        with: Option<&ParamValue>,
        path: &str,
    ) -> Result<ActionFn<B>, DslError> {
        let Some(factory) = self.actions.get(name) else {
            return Err(DslError::UnknownOperator {
                path: path.to_string(),
                kind: "action",
                name: name.to_string(),
            });
        };
        factory(with.unwrap_or(&ParamValue::Null)).map_err(|error| DslError::InvalidParams {
            path: path.to_string(),
            operator: name.to_string(),
            error,
        })
    }

    pub(in crate::bt::dsl) fn build_try_action(
        &self,
        name: &str,
        with: Option<&ParamValue>,
        path: &str,
    ) -> Result<TryActionFn<B, Err>, DslError> {
        let Some(factory) = self.try_actions.get(name) else {
            return Err(DslError::UnknownOperator {
                path: path.to_string(),
                kind: "try_action",
                name: name.to_string(),
            });
        };
        factory(with.unwrap_or(&ParamValue::Null)).map_err(|error| DslError::InvalidParams {
            path: path.to_string(),
            operator: name.to_string(),
            error,
        })
    }

    pub(in crate::bt::dsl) fn build_action_async(
        &self,
        name: &str,
        with: Option<&ParamValue>,
        path: &str,
    ) -> Result<ActionAsyncFn<B>, DslError> {
        let Some(factory) = self.actions_async.get(name) else {
            return Err(DslError::UnknownOperator {
                path: path.to_string(),
                kind: "action_async",
                name: name.to_string(),
            });
        };
        factory(with.unwrap_or(&ParamValue::Null)).map_err(|error| DslError::InvalidParams {
            path: path.to_string(),
            operator: name.to_string(),
            error,
        })
    }

    pub(in crate::bt::dsl) fn build_try_action_async(
        &self,
        name: &str,
        with: Option<&ParamValue>,
        path: &str,
    ) -> Result<TryActionAsyncFn<B, Err>, DslError> {
        let Some(factory) = self.try_actions_async.get(name) else {
            return Err(DslError::UnknownOperator {
                path: path.to_string(),
                kind: "try_action_async",
                name: name.to_string(),
            });
        };
        factory(with.unwrap_or(&ParamValue::Null)).map_err(|error| DslError::InvalidParams {
            path: path.to_string(),
            operator: name.to_string(),
            error,
        })
    }

    pub(in crate::bt::dsl) fn build_subtree(
        &self,
        name: &str,
        with: Option<&ParamValue>,
        path: &str,
    ) -> Result<SubtreeBox<B, Err>, DslError> {
        if let Some(factory) = self.subtrees.get(name) {
            return factory(with.unwrap_or(&ParamValue::Null)).map_err(|error| {
                DslError::InvalidParams {
                    path: path.to_string(),
                    operator: name.to_string(),
                    error,
                }
            });
        }
        if self.subtrees_async.contains_key(name) {
            return Err(DslError::AsyncInSyncCompile {
                path: path.to_string(),
                operator: "sub",
            });
        }
        Err(DslError::UnknownOperator {
            path: path.to_string(),
            kind: "sub",
            name: name.to_string(),
        })
    }

    pub(in crate::bt::dsl) fn build_any_subtree(
        &self,
        name: &str,
        with: Option<&ParamValue>,
        path: &str,
    ) -> Result<SubtreeTarget<B, Err>, DslError> {
        if let Some(factory) = self.subtrees.get(name) {
            let sub = factory(with.unwrap_or(&ParamValue::Null)).map_err(|error| {
                DslError::InvalidParams {
                    path: path.to_string(),
                    operator: name.to_string(),
                    error,
                }
            })?;
            return Ok(SubtreeTarget::Sync(sub));
        }
        if let Some(factory) = self.subtrees_async.get(name) {
            let sub = factory(with.unwrap_or(&ParamValue::Null)).map_err(|error| {
                DslError::InvalidParams {
                    path: path.to_string(),
                    operator: name.to_string(),
                    error,
                }
            })?;
            return Ok(SubtreeTarget::Async(sub));
        }
        Err(DslError::UnknownOperator {
            path: path.to_string(),
            kind: "sub",
            name: name.to_string(),
        })
    }

    pub(in crate::bt::dsl) fn build_key(
        &self,
        name: &str,
        path: &str,
    ) -> Result<KeyFn<B>, DslError> {
        let Some(factory) = self.keys.get(name) else {
            return Err(DslError::UnknownOperator {
                path: path.to_string(),
                kind: "key",
                name: name.to_string(),
            });
        };
        Ok(factory())
    }

    pub(in crate::bt::dsl) fn build_rng(
        &self,
        name: &str,
        with: Option<&ParamValue>,
        path: &str,
    ) -> Result<RngFn, DslError> {
        let Some(factory) = self.rngs.get(name) else {
            return Err(DslError::UnknownOperator {
                path: path.to_string(),
                kind: "rng",
                name: name.to_string(),
            });
        };
        factory(with.unwrap_or(&ParamValue::Null)).map_err(|error| DslError::InvalidParams {
            path: path.to_string(),
            operator: name.to_string(),
            error,
        })
    }

    #[cfg(feature = "tokio")]
    pub(in crate::bt::dsl) fn build_join(
        &self,
        name: &str,
        k: usize,
        left: &BtNodeSpec,
        right: &BtNodeSpec,
        definitions: &BTreeMap<String, BtNodeSpec>,
        path: &str,
    ) -> Result<JoinBox<B, Err>, DslError> {
        let Some(factory) = self.joins.get(name) else {
            return Err(DslError::UnknownOperator {
                path: path.to_string(),
                kind: "join",
                name: name.to_string(),
            });
        };
        factory(k, left, right, definitions, path)
    }
}
