//! Host operator, subtree, key-projector, and RNG registry for compiling [`BtSpec`] documents.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::string::{String, ToString as _};
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::ops::ControlFlow;

use serde::de::DeserializeOwned;

use crate::bt::{BtStatus, Tick};
use crate::describe::{Describe, PipelineDescriptor};
use crate::traits::SyncTransducer;

use super::ast::{BtSpec, DslKey};
use super::error::DslError;
use super::param::{ParamError, ParamValue};
use super::sync_vm::{CompiledSyncBt, compile_sync_tree};
use super::validate::CompileLimits;

pub(super) trait SyncSubtree<B, Err>: Send {
    fn tick_subtree(&mut self, bb: B) -> Result<Tick<B>, Err>;
    fn describe_subtree(&self) -> PipelineDescriptor;
}

impl<B, Err, T> SyncSubtree<B, Err> for T
where
    T: SyncTransducer<B, Out = Tick<B>, Err = Err> + Describe + Send,
{
    fn tick_subtree(&mut self, bb: B) -> Result<Tick<B>, Err> {
        let mut out: Option<Tick<B>> = None;
        let _ = self.push_sync(bb, |tick| {
            out = Some(tick);
            Ok(ControlFlow::Continue(()))
        })?;
        let Some(tick) = out else {
            panic!("bt-dsl: registered `sub` transducer must emit one Tick<B> per input");
        };
        Ok(tick)
    }

    fn describe_subtree(&self) -> PipelineDescriptor {
        self.describe()
    }
}

pub(super) type CondFn<B> = Box<dyn FnMut(&B) -> bool + Send>;
pub(super) type ActionFn<B> = Box<dyn FnMut(&mut B) -> BtStatus + Send>;
pub(super) type TryActionFn<B, Err> = Box<dyn FnMut(&mut B) -> Result<BtStatus, Err> + Send>;
pub(super) type SubtreeBox<B, Err> = Box<dyn SyncSubtree<B, Err>>;
pub(super) type KeyFn<B> = Box<dyn FnMut(&B) -> DslKey + Send>;
pub(super) type RngFn = Box<dyn FnMut(usize) -> usize + Send>;

type CondFactory<B> = Box<dyn Fn(&ParamValue) -> Result<CondFn<B>, ParamError> + Send>;
type ActionFactory<B> = Box<dyn Fn(&ParamValue) -> Result<ActionFn<B>, ParamError> + Send>;
type TryActionFactory<B, Err> =
    Box<dyn Fn(&ParamValue) -> Result<TryActionFn<B, Err>, ParamError> + Send>;
type SubtreeFactory<B, Err> =
    Box<dyn Fn(&ParamValue) -> Result<SubtreeBox<B, Err>, ParamError> + Send>;
type KeyFactory<B> = Box<dyn Fn() -> KeyFn<B> + Send>;
type RngFactory = Box<dyn Fn(&ParamValue) -> Result<RngFn, ParamError> + Send>;

/// Typed host factory registry binding external [`BtSpec`] leaf, subtree, `switch` key, and
/// `random_fallback` RNG names to native Rust closures over blackboard `B`.
///
/// Each registered factory deserializes its typed configuration `P: DeserializeOwned` **once**
/// during [`compile_sync`](Self::compile_sync), producing flat closures and subtrees with zero
/// parameter parsing overhead at tick time.
pub struct BtRegistry<B, Err = Infallible> {
    conditions: BTreeMap<String, CondFactory<B>>,
    actions: BTreeMap<String, ActionFactory<B>>,
    try_actions: BTreeMap<String, TryActionFactory<B, Err>>,
    subtrees: BTreeMap<String, SubtreeFactory<B, Err>>,
    keys: BTreeMap<String, KeyFactory<B>>,
    rngs: BTreeMap<String, RngFactory>,
}

impl<B, Err> Default for BtRegistry<B, Err> {
    fn default() -> Self {
        Self::new()
    }
}

impl<B, Err> fmt::Debug for BtRegistry<B, Err> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BtRegistry")
            .field("conditions", &self.conditions.keys().collect::<Vec<_>>())
            .field("actions", &self.actions.keys().collect::<Vec<_>>())
            .field("try_actions", &self.try_actions.keys().collect::<Vec<_>>())
            .field("subtrees", &self.subtrees.keys().collect::<Vec<_>>())
            .field("keys", &self.keys.keys().collect::<Vec<_>>())
            .field("rngs", &self.rngs.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl<B, Err> BtRegistry<B, Err> {
    /// Creates an empty [`BtRegistry`] for blackboard `B` and error type `Err`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            conditions: BTreeMap::new(),
            actions: BTreeMap::new(),
            try_actions: BTreeMap::new(),
            subtrees: BTreeMap::new(),
            keys: BTreeMap::new(),
            rngs: BTreeMap::new(),
        }
    }

    /// Registers a typed synchronous condition factory (`condition`, `decision`, `guard`,
    /// `repeat_while`, `repeat_until`, `do_while`).
    pub fn register_condition<P, F, Op>(&mut self, name: impl Into<String>, factory: F) -> &mut Self
    where
        P: DeserializeOwned,
        F: Fn(P) -> Op + Send + 'static,
        Op: FnMut(&B) -> bool + Send + 'static,
    {
        self.conditions.insert(
            name.into(),
            Box::new(move |raw| {
                let params = raw.deserialize_into::<P>()?;
                Ok(Box::new(factory(params)))
            }),
        );
        self
    }

    /// Registers a typed synchronous infallible action factory (`action`).
    pub fn register_action<P, F, Op>(&mut self, name: impl Into<String>, factory: F) -> &mut Self
    where
        P: DeserializeOwned,
        F: Fn(P) -> Op + Send + 'static,
        Op: FnMut(&mut B) -> BtStatus + Send + 'static,
    {
        self.actions.insert(
            name.into(),
            Box::new(move |raw| {
                let params = raw.deserialize_into::<P>()?;
                Ok(Box::new(factory(params)))
            }),
        );
        self
    }

    /// Registers a typed synchronous fallible action factory (`try_action`).
    pub fn register_try_action<P, F, Op>(
        &mut self,
        name: impl Into<String>,
        factory: F,
    ) -> &mut Self
    where
        P: DeserializeOwned,
        F: Fn(P) -> Op + Send + 'static,
        Op: FnMut(&mut B) -> Result<BtStatus, Err> + Send + 'static,
    {
        self.try_actions.insert(
            name.into(),
            Box::new(move |raw| {
                let params = raw.deserialize_into::<P>()?;
                Ok(Box::new(factory(params)))
            }),
        );
        self
    }

    /// Registers a typed synchronous subtree factory (`sub`), accepting any [`SyncTransducer`]
    /// (including compile-time fused [`bt!`](crate::bt!) and [`define_btree!`](crate::define_btree)
    /// subtrees).
    pub fn register_subtree<P, F, T>(&mut self, name: impl Into<String>, factory: F) -> &mut Self
    where
        P: DeserializeOwned,
        F: Fn(P) -> T + Send + 'static,
        T: SyncTransducer<B, Out = Tick<B>, Err = Err> + Describe + Send + 'static,
    {
        self.subtrees.insert(
            name.into(),
            Box::new(move |raw| {
                let params = raw.deserialize_into::<P>()?;
                Ok(Box::new(factory(params)))
            }),
        );
        self
    }

    /// Registers a discrete `switch` key projector mapping `&B` to [`DslKey`].
    pub fn register_key<F>(&mut self, name: impl Into<String>, projector: F) -> &mut Self
    where
        F: FnMut(&B) -> DslKey + Clone + Send + 'static,
    {
        self.keys
            .insert(name.into(), Box::new(move || Box::new(projector.clone())));
        self
    }

    /// Registers a typed bounded index RNG factory (`FnMut(usize) -> usize`) for
    /// `random_fallback`.
    pub fn register_rng<P, F, Op>(&mut self, name: impl Into<String>, factory: F) -> &mut Self
    where
        P: DeserializeOwned,
        F: Fn(P) -> Op + Send + 'static,
        Op: FnMut(usize) -> usize + Send + 'static,
    {
        self.rngs.insert(
            name.into(),
            Box::new(move |raw| {
                let params = raw.deserialize_into::<P>()?;
                Ok(Box::new(factory(params)))
            }),
        );
        self
    }

    /// Validates `spec` against [`CompileLimits::default`] and lowers it into a flat,
    /// zero-per-tick-allocation [`CompiledSyncBt`].
    ///
    /// # Errors
    ///
    /// Returns [`DslError`] if validation fails, an async-only or disabled-feature operator is
    /// encountered, an operator name is unregistered, or a `with` payload fails typed
    /// deserialization.
    pub fn compile_sync(&self, spec: &BtSpec) -> Result<CompiledSyncBt<B, Err>, DslError> {
        self.compile_sync_with_limits(spec, &CompileLimits::default())
    }

    /// Validates `spec` against `limits` and lowers it into a flat [`CompiledSyncBt`].
    ///
    /// # Errors
    ///
    /// Returns [`DslError`] if validation fails, an async-only or disabled-feature operator is
    /// encountered, an operator name is unregistered, or a `with` payload fails typed
    /// deserialization.
    pub fn compile_sync_with_limits(
        &self,
        spec: &BtSpec,
        limits: &CompileLimits,
    ) -> Result<CompiledSyncBt<B, Err>, DslError> {
        compile_sync_tree(self, spec, limits)
    }

    pub(super) fn build_condition(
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

    pub(super) fn build_action(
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

    pub(super) fn build_try_action(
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

    pub(super) fn build_subtree(
        &self,
        name: &str,
        with: Option<&ParamValue>,
        path: &str,
    ) -> Result<SubtreeBox<B, Err>, DslError> {
        let Some(factory) = self.subtrees.get(name) else {
            return Err(DslError::UnknownOperator {
                path: path.to_string(),
                kind: "sub",
                name: name.to_string(),
            });
        };
        factory(with.unwrap_or(&ParamValue::Null)).map_err(|error| DslError::InvalidParams {
            path: path.to_string(),
            operator: name.to_string(),
            error,
        })
    }

    pub(super) fn build_key(&self, name: &str, path: &str) -> Result<KeyFn<B>, DslError> {
        let Some(factory) = self.keys.get(name) else {
            return Err(DslError::UnknownOperator {
                path: path.to_string(),
                kind: "key",
                name: name.to_string(),
            });
        };
        Ok(factory())
    }

    pub(super) fn build_rng(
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
}
