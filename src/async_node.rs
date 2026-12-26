//! `AsyncNode` trait and its object-safe `DynAsyncNode` companion (feature `async-nodes`).
use alloc::boxed::Box;
use core::future::Future;

use crate::node::Outcome;

/// Leaf node trait for nodes whose `step` awaits internally (feature `async-nodes`).
///
/// Uses native RPITIT (`-> impl Future + Send`) for zero-allocation static dispatch.
/// `DynAsyncNode` is the object-safe companion — see `async_composite` for composites.
pub trait AsyncNode<Stimulus: Send>: Send {
    /// Owned state threaded through each async tick.
    type State: Send;

    /// Construct the initial state for this node.
    fn init(&self) -> impl Future<Output = Self::State> + Send;

    /// Advance one async tick; returns the updated state wrapped in an `Outcome`.
    fn step(
        &mut self,
        state: Self::State,
        input: Stimulus,
    ) -> impl Future<Output = Outcome<Self::State>> + Send;

    /// Reset internal position back to the start (default: no-op).
    fn reset(&mut self) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// Abort any running work mid-tick (default: no-op).
    fn interrupt(&mut self) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// Produce an introspection [`Descriptor`](crate::describe::Descriptor) for this async node
    /// (feature `describe`).
    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::fallback_node::<Self, Stimulus, Self::State>()
    }
}

/// Object-safe async companion for `AsyncNode`. Used by async composites.
///
/// `async-trait` rewrites async fns to `Pin<Box<dyn Future + Send>>` — object-safe.
/// Blanket impl covers all `N: AsyncNode<Stimulus>` automatically.
///
/// Requires `Sync` so that composites holding `&self` across await points remain `Send`.
#[async_trait::async_trait]
pub trait DynAsyncNode<Stimulus: Send, S: Send>: Send + Sync {
    /// Construct the initial state for this node.
    async fn dyn_async_init(&self) -> S;
    /// Advance one async tick; returns the updated state wrapped in an `Outcome`.
    async fn dyn_async_step(&mut self, state: S, input: Stimulus) -> Outcome<S>;
    /// Reset internal position back to the start (default: no-op).
    async fn dyn_async_reset(&mut self) {}
    /// Abort any running work mid-tick (default: no-op).
    async fn dyn_async_interrupt(&mut self) {}
    /// Object-safe introspection hook for async composite nodes (feature `describe`).
    #[cfg(feature = "describe")]
    fn dyn_async_describe(&self) -> crate::describe::Descriptor;
}

#[async_trait::async_trait]
impl<N, Stimulus> DynAsyncNode<Stimulus, N::State> for N
where
    N: AsyncNode<Stimulus> + Send + Sync,
    Stimulus: Send + 'static,
    N::State: 'static,
{
    async fn dyn_async_init(&self) -> N::State {
        self.init().await
    }

    async fn dyn_async_step(&mut self, state: N::State, input: Stimulus) -> Outcome<N::State> {
        self.step(state, input).await
    }

    async fn dyn_async_reset(&mut self) {
        self.reset().await;
    }

    async fn dyn_async_interrupt(&mut self) {
        self.interrupt().await;
    }

    #[cfg(feature = "describe")]
    fn dyn_async_describe(&self) -> crate::describe::Descriptor {
        self.describe_node()
    }
}
