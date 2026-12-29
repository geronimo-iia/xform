//! Internal boxed closure, subtree, and `parallel_join` traits and factory aliases for
//! [`BtRegistry`](super::BtRegistry).

use alloc::boxed::Box;
#[cfg(feature = "tokio")]
use alloc::collections::BTreeMap;
#[cfg(feature = "tokio")]
use alloc::string::String;
#[cfg(feature = "tokio")]
use alloc::vec::Vec;
use core::future::Future;
use core::ops::ControlFlow;
use core::pin::Pin;

#[cfg(feature = "tokio")]
use super::super::ast::BtNodeSpec;
use super::super::ast::DslKey;
#[cfg(feature = "tokio")]
use super::super::error::DslError;
use super::super::param::{ParamError, ParamValue};
use crate::bt::{BtStatus, Tick};
#[cfg(feature = "tokio")]
use crate::describe::StageDescriptor;
use crate::describe::{Describe, PipelineDescriptor};
use crate::traits::{AsyncTransducer, SyncTransducer};

pub(in crate::bt::dsl) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub(in crate::bt::dsl) trait SyncSubtree<B, Err>: Send {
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

pub(in crate::bt::dsl) trait AsyncSubtree<B, Err>: Send {
    fn tick_subtree_async(&mut self, bb: B) -> BoxFuture<'_, Result<Tick<B>, Err>>;
    fn describe_subtree(&self) -> PipelineDescriptor;
}

impl<B, Err, T> AsyncSubtree<B, Err> for T
where
    B: Send + 'static,
    Err: Send + 'static,
    T: AsyncTransducer<B, Out = Tick<B>, Err = Err> + Describe + Send,
{
    fn tick_subtree_async(&mut self, bb: B) -> BoxFuture<'_, Result<Tick<B>, Err>> {
        Box::pin(async move {
            let mut out: Option<Tick<B>> = None;
            let _ = self
                .push_async(bb, |tick| {
                    out = Some(tick);
                    core::future::ready(Ok(ControlFlow::Continue(())))
                })
                .await?;
            let Some(tick) = out else {
                panic!("bt-dsl: registered async `sub` transducer must emit one Tick<B> per input");
            };
            Ok(tick)
        })
    }

    fn describe_subtree(&self) -> PipelineDescriptor {
        self.describe()
    }
}

#[cfg(feature = "tokio")]
pub(in crate::bt::dsl) trait DynParallelJoin<B, Err>: Send {
    fn describe_children(&self) -> Vec<StageDescriptor>;
    fn tick_join(&mut self, bb: B) -> BoxFuture<'_, Result<Tick<B>, Err>>;
}

#[cfg(feature = "tokio")]
impl<B, Err, T> DynParallelJoin<B, Err> for T
where
    B: 'static,
    Err: 'static,
    T: crate::bt::BtParallelJoinDispatch<B, Err>,
{
    fn describe_children(&self) -> Vec<StageDescriptor> {
        crate::bt::BtParallelJoinDispatch::describe_children(self)
    }

    fn tick_join(&mut self, bb: B) -> BoxFuture<'_, Result<Tick<B>, Err>> {
        Box::pin(crate::bt::BtParallelJoinDispatch::run_join(self, bb))
    }
}

pub(in crate::bt::dsl) type CondFn<B> = Box<dyn FnMut(&B) -> bool + Send>;
pub(in crate::bt::dsl) type ActionFn<B> = Box<dyn FnMut(&mut B) -> BtStatus + Send>;
pub(in crate::bt::dsl) type TryActionFn<B, Err> =
    Box<dyn FnMut(&mut B) -> Result<BtStatus, Err> + Send>;
pub(in crate::bt::dsl) type ActionAsyncFn<B> =
    Box<dyn FnMut(B) -> BoxFuture<'static, Tick<B>> + Send>;
pub(in crate::bt::dsl) type TryActionAsyncFn<B, Err> =
    Box<dyn FnMut(B) -> BoxFuture<'static, Result<Tick<B>, Err>> + Send>;
pub(in crate::bt::dsl) type SubtreeBox<B, Err> = Box<dyn SyncSubtree<B, Err>>;
pub(in crate::bt::dsl) type AsyncSubtreeBox<B, Err> = Box<dyn AsyncSubtree<B, Err>>;
pub(in crate::bt::dsl) type KeyFn<B> = Box<dyn FnMut(&B) -> DslKey + Send>;
pub(in crate::bt::dsl) type RngFn = Box<dyn FnMut(usize) -> usize + Send>;
#[cfg(feature = "tokio")]
pub(in crate::bt::dsl) type JoinBox<B, Err> = Box<dyn DynParallelJoin<B, Err>>;

pub(super) type CondFactory<B> = Box<dyn Fn(&ParamValue) -> Result<CondFn<B>, ParamError> + Send>;
pub(super) type ActionFactory<B> =
    Box<dyn Fn(&ParamValue) -> Result<ActionFn<B>, ParamError> + Send>;
pub(super) type TryActionFactory<B, Err> =
    Box<dyn Fn(&ParamValue) -> Result<TryActionFn<B, Err>, ParamError> + Send>;
pub(super) type ActionAsyncFactory<B> =
    Box<dyn Fn(&ParamValue) -> Result<ActionAsyncFn<B>, ParamError> + Send>;
pub(super) type TryActionAsyncFactory<B, Err> =
    Box<dyn Fn(&ParamValue) -> Result<TryActionAsyncFn<B, Err>, ParamError> + Send>;
pub(super) type SubtreeFactory<B, Err> =
    Box<dyn Fn(&ParamValue) -> Result<SubtreeBox<B, Err>, ParamError> + Send>;
pub(super) type AsyncSubtreeFactory<B, Err> =
    Box<dyn Fn(&ParamValue) -> Result<AsyncSubtreeBox<B, Err>, ParamError> + Send>;
pub(super) type KeyFactory<B> = Box<dyn Fn() -> KeyFn<B> + Send>;
pub(super) type RngFactory = Box<dyn Fn(&ParamValue) -> Result<RngFn, ParamError> + Send>;
#[cfg(feature = "tokio")]
pub(super) type JoinFactory<B, Err> = Box<
    dyn Fn(
            usize,
            &BtNodeSpec,
            &BtNodeSpec,
            &BTreeMap<String, BtNodeSpec>,
            &str,
        ) -> Result<JoinBox<B, Err>, DslError>
        + Send,
>;
