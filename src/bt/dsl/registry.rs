//! Host operator, subtree, key-projector, RNG, and Tokio `parallel_join` registry for compiling
//! [`BtSpec`] documents into [`CompiledSyncBt`] and [`CompiledAsyncBt`].

mod build;
mod types;

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;

use serde::de::DeserializeOwned;

use super::ast::{BtSpec, DslKey};
use super::async_vm::{CompiledAsyncBt, compile_async_tree};
use super::error::DslError;
use super::sync_vm::{CompiledSyncBt, compile_sync_tree};
use super::validate::CompileLimits;
use crate::bt::{BtStatus, Tick};
use crate::describe::Describe;
use crate::traits::{AsyncTransducer, SyncTransducer};

pub(super) use build::SubtreeTarget;
#[cfg(feature = "tokio")]
use types::JoinFactory;
use types::{
    ActionAsyncFactory, ActionFactory, AsyncSubtreeFactory, CondFactory, KeyFactory, RngFactory,
    SubtreeFactory, TryActionAsyncFactory, TryActionFactory,
};
pub(super) use types::{
    ActionAsyncFn, ActionFn, AsyncSubtreeBox, CondFn, KeyFn, RngFn, SubtreeBox, TryActionAsyncFn,
    TryActionFn,
};
#[cfg(feature = "tokio")]
pub(super) use types::{BoxFuture, JoinBox};

/// Typed host factory registry binding external [`BtSpec`] leaf, subtree, `switch` key,
/// `random_fallback` RNG, and Tokio `parallel_join` names to native Rust closures over
/// blackboard `B`.
///
/// Each registered factory deserializes its typed configuration `P: DeserializeOwned` **once**
/// during [`compile_sync`](Self::compile_sync) or [`compile_async`](Self::compile_async),
/// producing flat closures and subtrees with zero parameter parsing overhead at tick time.
pub struct BtRegistry<B, Err = Infallible> {
    clone_fn: Option<fn(&B) -> B>,
    conditions: BTreeMap<String, CondFactory<B>>,
    actions: BTreeMap<String, ActionFactory<B>>,
    try_actions: BTreeMap<String, TryActionFactory<B, Err>>,
    actions_async: BTreeMap<String, ActionAsyncFactory<B>>,
    try_actions_async: BTreeMap<String, TryActionAsyncFactory<B, Err>>,
    subtrees: BTreeMap<String, SubtreeFactory<B, Err>>,
    subtrees_async: BTreeMap<String, AsyncSubtreeFactory<B, Err>>,
    keys: BTreeMap<String, KeyFactory<B>>,
    rngs: BTreeMap<String, RngFactory>,
    #[cfg(feature = "tokio")]
    joins: BTreeMap<String, JoinFactory<B, Err>>,
}

impl<B, Err> Default for BtRegistry<B, Err> {
    fn default() -> Self {
        Self::new()
    }
}

impl<B, Err> fmt::Debug for BtRegistry<B, Err> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("BtRegistry");
        s.field("clonable", &self.clone_fn.is_some())
            .field("conditions", &self.conditions.keys().collect::<Vec<_>>())
            .field("actions", &self.actions.keys().collect::<Vec<_>>())
            .field("try_actions", &self.try_actions.keys().collect::<Vec<_>>())
            .field(
                "actions_async",
                &self.actions_async.keys().collect::<Vec<_>>(),
            )
            .field(
                "try_actions_async",
                &self.try_actions_async.keys().collect::<Vec<_>>(),
            )
            .field("subtrees", &self.subtrees.keys().collect::<Vec<_>>())
            .field(
                "subtrees_async",
                &self.subtrees_async.keys().collect::<Vec<_>>(),
            )
            .field("keys", &self.keys.keys().collect::<Vec<_>>())
            .field("rngs", &self.rngs.keys().collect::<Vec<_>>());
        #[cfg(feature = "tokio")]
        s.field("joins", &self.joins.keys().collect::<Vec<_>>());
        s.finish()
    }
}

impl<B: Clone, Err> BtRegistry<B, Err> {
    /// Creates an empty [`BtRegistry`] recording `B::clone`, unlocking `timeout` snapshot
    /// rollback and `parallel_race` branch cloning in [`compile_async`](Self::compile_async).
    #[must_use]
    pub fn new_clonable() -> Self {
        Self::new().with_clone()
    }

    /// Enables `B::clone` on an existing [`BtRegistry`], unlocking `timeout` and `parallel_race`
    /// in [`compile_async`](Self::compile_async).
    #[must_use]
    pub fn with_clone(mut self) -> Self {
        self.clone_fn = Some(B::clone);
        self
    }
}

impl<B, Err> BtRegistry<B, Err> {
    /// Creates an empty [`BtRegistry`] for blackboard `B` and error type `Err` without requiring
    /// `B: Clone`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            clone_fn: None,
            conditions: BTreeMap::new(),
            actions: BTreeMap::new(),
            try_actions: BTreeMap::new(),
            actions_async: BTreeMap::new(),
            try_actions_async: BTreeMap::new(),
            subtrees: BTreeMap::new(),
            subtrees_async: BTreeMap::new(),
            keys: BTreeMap::new(),
            rngs: BTreeMap::new(),
            #[cfg(feature = "tokio")]
            joins: BTreeMap::new(),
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
            Box::new(move |raw| Ok(Box::new(factory(raw.deserialize_into::<P>()?)))),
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
            Box::new(move |raw| Ok(Box::new(factory(raw.deserialize_into::<P>()?)))),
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
            Box::new(move |raw| Ok(Box::new(factory(raw.deserialize_into::<P>()?)))),
        );
        self
    }

    /// Registers a typed asynchronous infallible action factory (`action_async`).
    pub fn register_action_async<P, Out, Fut, Op, F>(
        &mut self,
        name: impl Into<String>,
        factory: F,
    ) -> &mut Self
    where
        B: 'static,
        P: DeserializeOwned,
        F: Fn(P) -> Op + Send + 'static,
        Op: FnMut(B) -> Fut + Send + 'static,
        Fut: Future<Output = Out> + Send + 'static,
        Out: Into<Tick<B>> + 'static,
    {
        self.actions_async.insert(
            name.into(),
            Box::new(move |raw| {
                let mut op = factory(raw.deserialize_into::<P>()?);
                Ok(Box::new(move |bb| {
                    let fut = op(bb);
                    Box::pin(async move { fut.await.into() })
                }))
            }),
        );
        self
    }

    /// Registers a typed asynchronous fallible action factory (`try_action_async`).
    pub fn register_try_action_async<P, Out, Fut, Op, F>(
        &mut self,
        name: impl Into<String>,
        factory: F,
    ) -> &mut Self
    where
        B: 'static,
        Err: 'static,
        P: DeserializeOwned,
        F: Fn(P) -> Op + Send + 'static,
        Op: FnMut(B) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
        Out: Into<Tick<B>> + 'static,
    {
        self.try_actions_async.insert(
            name.into(),
            Box::new(move |raw| {
                let mut op = factory(raw.deserialize_into::<P>()?);
                Ok(Box::new(move |bb| {
                    let fut = op(bb);
                    Box::pin(async move { fut.await.map(Into::into) })
                }))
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
        let key = name.into();
        self.subtrees_async.remove(&key);
        self.subtrees.insert(
            key,
            Box::new(move |raw| Ok(Box::new(factory(raw.deserialize_into::<P>()?)))),
        );
        self
    }

    /// Registers a typed asynchronous subtree factory (`sub`), accepting any [`AsyncTransducer`]
    /// (including async [`bt!`](crate::bt!), [`define_btree!`](crate::define_btree), and
    /// [`CompiledAsyncBt`] subtrees).
    pub fn register_subtree_async<P, F, T>(
        &mut self,
        name: impl Into<String>,
        factory: F,
    ) -> &mut Self
    where
        B: Send + 'static,
        Err: Send + 'static,
        P: DeserializeOwned,
        F: Fn(P) -> T + Send + 'static,
        T: AsyncTransducer<B, Out = Tick<B>, Err = Err> + Describe + 'static,
    {
        let key = name.into();
        self.subtrees.remove(&key);
        self.subtrees_async.insert(
            key,
            Box::new(move |raw| Ok(Box::new(factory(raw.deserialize_into::<P>()?)))),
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
            Box::new(move |raw| Ok(Box::new(factory(raw.deserialize_into::<P>()?)))),
        );
        self
    }

    /// Registers a typed lock-free `parallel_join` split/merge codec pairing `B -> (B1, B2)` and
    /// `(B1, B2) -> B` with dedicated [`BtRegistry`] instances for the left (`B1`) and right
    /// (`B2`) branches.
    #[cfg(feature = "tokio")]
    pub fn register_join<B1, B2, S, M>(
        &mut self,
        name: impl Into<String>,
        split: S,
        merge: M,
        left_reg: BtRegistry<B1, Err>,
        right_reg: BtRegistry<B2, Err>,
    ) -> &mut Self
    where
        B: Send + 'static,
        Err: Send + 'static,
        B1: Send + 'static,
        B2: Send + 'static,
        S: FnMut(B) -> (B1, B2) + Clone + Send + 'static,
        M: FnMut(B1, B2) -> B + Clone + Send + 'static,
    {
        self.register_join_impl(name.into(), split, merge, left_reg, right_reg);
        self
    }

    /// Validates `spec` against [`CompileLimits::default`] and lowers it into a flat,
    /// zero-per-tick-allocation [`CompiledSyncBt`].
    ///
    /// # Errors
    ///
    /// Returns [`DslError`] if validation fails, an async-only or disabled-feature operator is
    /// encountered, an operator name is unregistered, or a `with` payload fails deserialization.
    pub fn compile_sync(&self, spec: &BtSpec) -> Result<CompiledSyncBt<B, Err>, DslError> {
        self.compile_sync_with_limits(spec, &CompileLimits::default())
    }

    /// Validates `spec` against `limits` and lowers it into a flat [`CompiledSyncBt`].
    ///
    /// # Errors
    ///
    /// Returns [`DslError`] if validation fails, an async-only or disabled-feature operator is
    /// encountered, an operator name is unregistered, or a `with` payload fails deserialization.
    pub fn compile_sync_with_limits(
        &self,
        spec: &BtSpec,
        limits: &CompileLimits,
    ) -> Result<CompiledSyncBt<B, Err>, DslError> {
        compile_sync_tree(self, spec, limits)
    }

    /// Validates `spec` against [`CompileLimits::default`] and lowers it into a
    /// [`CompiledAsyncBt`] running synchronous nodes inline and async/Tokio nodes on demand.
    ///
    /// # Errors
    ///
    /// Returns [`DslError`] if validation fails, a required Cargo feature or clonable blackboard
    /// is missing, an operator name is unregistered, or a `with` payload fails deserialization.
    pub fn compile_async(&self, spec: &BtSpec) -> Result<CompiledAsyncBt<B, Err>, DslError> {
        self.compile_async_with_limits(spec, &CompileLimits::default())
    }

    /// Validates `spec` against `limits` and lowers it into a [`CompiledAsyncBt`].
    ///
    /// # Errors
    ///
    /// Returns [`DslError`] if validation fails, a required Cargo feature or clonable blackboard
    /// is missing, an operator name is unregistered, or a `with` payload fails deserialization.
    pub fn compile_async_with_limits(
        &self,
        spec: &BtSpec,
        limits: &CompileLimits,
    ) -> Result<CompiledAsyncBt<B, Err>, DslError> {
        compile_async_tree(self, spec, limits)
    }
}
