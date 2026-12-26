//! `tracing` instrumentation wrappers: `Traced<N>`, `AsyncTraced<N>`, and `TracedReducer<R>`
//! (feature `tracing`).

use alloc::borrow::Cow;
#[cfg(feature = "async-nodes")]
use core::future::Future;

#[cfg(feature = "async-nodes")]
use tracing::Instrument as _;

#[cfg(feature = "async-nodes")]
use crate::async_node::AsyncNode;
use crate::node::{Node, Outcome};
use crate::reducer::{Reducer, Step};

const fn outcome_label<S>(outcome: &Outcome<S>) -> &'static str {
    match outcome {
        Outcome::Running(_) => "running",
        Outcome::Success(_) => "success",
        Outcome::Failure(_) => "failure",
        Outcome::Interrupted(_) => "interrupted",
    }
}

const fn step_label<R>(step: &Step<R>) -> &'static str {
    match step {
        Step::Continue(_) => "continue",
        Step::Done(_) => "done",
    }
}

/// Wraps a synchronous [`Node`] with `tracing` spans and trace events on `init`, `step`,
/// `reset`, and `interrupt`.
#[derive(Debug, Clone)]
pub struct Traced<N> {
    name: Cow<'static, str>,
    inner: N,
}

impl<N> Traced<N> {
    /// Wrap `inner` with tracing label `name`.
    #[must_use]
    pub fn new(name: impl Into<Cow<'static, str>>, inner: N) -> Self {
        Self {
            name: name.into(),
            inner,
        }
    }

    /// Return the tracing label attached to this wrapper.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Consume the wrapper and return the inner node.
    #[must_use]
    pub fn into_inner(self) -> N {
        self.inner
    }
}

impl<Stim, N: Node<Stim>> Node<Stim> for Traced<N> {
    type State = N::State;

    fn init(&self) -> N::State {
        tracing::trace!(node = %self.name, "init");
        self.inner.init()
    }

    fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        let span = tracing::debug_span!("xform.node.step", node = %self.name);
        let _enter = span.enter();
        let outcome = self.inner.step(state, input);
        tracing::trace!(node = %self.name, outcome = outcome_label(&outcome), "step");
        outcome
    }

    fn reset(&mut self) {
        tracing::trace!(node = %self.name, "reset");
        self.inner.reset();
    }

    fn interrupt(&mut self) {
        tracing::trace!(node = %self.name, "interrupt");
        self.inner.interrupt();
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("Traced", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.inner.describe_node()])
    }
}

/// Wraps an [`AsyncNode`] with `tracing` spans (via `Instrument`) and trace events on
/// `init`, `step`, `reset`, and `interrupt` (requires both `tracing` and `async-nodes`).
#[cfg(feature = "async-nodes")]
#[derive(Debug, Clone)]
pub struct AsyncTraced<N> {
    name: Cow<'static, str>,
    inner: N,
}

#[cfg(feature = "async-nodes")]
impl<N> AsyncTraced<N> {
    /// Wrap `inner` with tracing label `name`.
    #[must_use]
    pub fn new(name: impl Into<Cow<'static, str>>, inner: N) -> Self {
        Self {
            name: name.into(),
            inner,
        }
    }

    /// Return the tracing label attached to this wrapper.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Consume the wrapper and return the inner async node.
    #[must_use]
    pub fn into_inner(self) -> N {
        self.inner
    }
}

#[cfg(feature = "async-nodes")]
impl<Stim, N> AsyncNode<Stim> for AsyncTraced<N>
where
    Stim: Send,
    N: AsyncNode<Stim>,
{
    type State = N::State;

    fn init(&self) -> impl Future<Output = N::State> + Send {
        let span = tracing::debug_span!("xform.async_node.init", node = %self.name);
        let fut = self.inner.init();
        async move {
            tracing::trace!("init");
            fut.await
        }
        .instrument(span)
    }

    async fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        let span = tracing::debug_span!("xform.async_node.step", node = %self.name);
        let outcome = self.inner.step(state, input).instrument(span).await;
        tracing::trace!(node = %self.name, outcome = outcome_label(&outcome), "step");
        outcome
    }

    async fn reset(&mut self) {
        let span = tracing::debug_span!("xform.async_node.reset", node = %self.name);
        self.inner.reset().instrument(span).await;
        tracing::trace!(node = %self.name, "reset");
    }

    async fn interrupt(&mut self) {
        let span = tracing::debug_span!("xform.async_node.interrupt", node = %self.name);
        self.inner.interrupt().instrument(span).await;
        tracing::trace!(node = %self.name, "interrupt");
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("AsyncTraced", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.inner.describe_node()])
    }
}

/// Wraps a [`Reducer`] with `tracing` spans and trace events on `init`, `step`, and `complete`.
#[derive(Debug, Clone)]
pub struct TracedReducer<R> {
    name: Cow<'static, str>,
    inner: R,
}

impl<R> TracedReducer<R> {
    /// Wrap `inner` with tracing label `name`.
    #[must_use]
    pub fn new(name: impl Into<Cow<'static, str>>, inner: R) -> Self {
        Self {
            name: name.into(),
            inner,
        }
    }

    /// Return the tracing label attached to this wrapper.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Consume the wrapper and return the inner reducer.
    #[must_use]
    pub fn into_inner(self) -> R {
        self.inner
    }
}

impl<A, R: Reducer<A>> Reducer<A> for TracedReducer<R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        tracing::trace!(reducer = %self.name, "init");
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        let span = tracing::debug_span!("xform.reducer.step", reducer = %self.name);
        let _enter = span.enter();
        let step = self.inner.step(acc, input);
        tracing::trace!(reducer = %self.name, step = step_label(&step), "step");
        step
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        let span = tracing::debug_span!("xform.reducer.complete", reducer = %self.name);
        let _enter = span.enter();
        tracing::trace!(reducer = %self.name, "complete");
        self.inner.complete(acc)
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;

    #[cfg(feature = "async-nodes")]
    use super::AsyncTraced;
    use super::{Traced, TracedReducer};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<N: Describe> Describe for Traced<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Traced", NodeKind::Decorator)
                .with_children(vec![self.inner.describe()])
        }
    }

    #[cfg(feature = "async-nodes")]
    impl<N: Describe> Describe for AsyncTraced<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncTraced", NodeKind::Decorator)
                .with_children(vec![self.inner.describe()])
        }
    }

    impl<R: Describe> Describe for TracedReducer<R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("TracedReducer", NodeKind::Decorator)
                .with_children(vec![self.inner.describe()])
        }
    }
}
