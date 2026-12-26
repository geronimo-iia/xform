use core::future::Future;

use crate::async_node::AsyncNode;
use crate::node::Outcome;

/// Async counterpart of [`Inverter`](crate::decorator::Inverter): flips `Success` ↔ `Failure`
/// and preserves `Running` and `Interrupted`.
#[derive(Debug, Clone)]
pub struct AsyncInverter<N>(pub N);

impl<N> AsyncInverter<N> {
    /// Wrap `inner`, inverting its `Success`/`Failure` outcomes.
    #[must_use]
    pub fn new(inner: N) -> Self {
        Self(inner)
    }
}

impl<Stim, N> AsyncNode<Stim> for AsyncInverter<N>
where
    Stim: Send,
    N: AsyncNode<Stim>,
{
    type State = N::State;

    fn init(&self) -> impl Future<Output = N::State> + Send {
        self.0.init()
    }

    async fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        match self.0.step(state, input).await {
            Outcome::Success(s) => Outcome::Failure(s),
            Outcome::Failure(s) => Outcome::Success(s),
            other => other,
        }
    }

    async fn reset(&mut self) {
        self.0.reset().await;
    }

    async fn interrupt(&mut self) {
        self.0.interrupt().await;
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("AsyncInverter", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.0.describe_node()])
    }
}

/// Async counterpart of [`ForceSuccess`](crate::decorator::ForceSuccess): maps `Failure` → `Success`
/// while preserving `Success`, `Running`, and `Interrupted`.
#[derive(Debug, Clone)]
pub struct AsyncForceSuccess<N>(pub N);

impl<N> AsyncForceSuccess<N> {
    /// Wrap `inner`, turning any `Failure` outcome into `Success`.
    #[must_use]
    pub fn new(inner: N) -> Self {
        Self(inner)
    }
}

impl<Stim, N> AsyncNode<Stim> for AsyncForceSuccess<N>
where
    Stim: Send,
    N: AsyncNode<Stim>,
{
    type State = N::State;

    fn init(&self) -> impl Future<Output = N::State> + Send {
        self.0.init()
    }

    async fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        match self.0.step(state, input).await {
            Outcome::Failure(s) => Outcome::Success(s),
            other => other,
        }
    }

    async fn reset(&mut self) {
        self.0.reset().await;
    }

    async fn interrupt(&mut self) {
        self.0.interrupt().await;
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("AsyncForceSuccess", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.0.describe_node()])
    }
}

/// Async counterpart of [`ForceFailure`](crate::decorator::ForceFailure): maps `Success` → `Failure`
/// while preserving `Failure`, `Running`, and `Interrupted`.
#[derive(Debug, Clone)]
pub struct AsyncForceFailure<N>(pub N);

impl<N> AsyncForceFailure<N> {
    /// Wrap `inner`, turning any `Success` outcome into `Failure`.
    #[must_use]
    pub fn new(inner: N) -> Self {
        Self(inner)
    }
}

impl<Stim, N> AsyncNode<Stim> for AsyncForceFailure<N>
where
    Stim: Send,
    N: AsyncNode<Stim>,
{
    type State = N::State;

    fn init(&self) -> impl Future<Output = N::State> + Send {
        self.0.init()
    }

    async fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        match self.0.step(state, input).await {
            Outcome::Success(s) => Outcome::Failure(s),
            other => other,
        }
    }

    async fn reset(&mut self) {
        self.0.reset().await;
    }

    async fn interrupt(&mut self) {
        self.0.interrupt().await;
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("AsyncForceFailure", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.0.describe_node()])
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;

    use super::{AsyncForceFailure, AsyncForceSuccess, AsyncInverter};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<N: Describe> Describe for AsyncInverter<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncInverter", NodeKind::Decorator)
                .with_children(vec![self.0.describe()])
        }
    }

    impl<N: Describe> Describe for AsyncForceSuccess<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncForceSuccess", NodeKind::Decorator)
                .with_children(vec![self.0.describe()])
        }
    }

    impl<N: Describe> Describe for AsyncForceFailure<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncForceFailure", NodeKind::Decorator)
                .with_children(vec![self.0.describe()])
        }
    }
}
