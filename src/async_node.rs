//! `AsyncNode` trait and its object-safe `DynAsyncNode` companion (feature `async-nodes`).
use crate::node::Outcome;

/// Leaf node trait for nodes whose `step` awaits internally (feature `async-nodes`).
///
/// `DynAsyncNode` is the object-safe companion — see `async_composite` for composites.
#[async_trait::async_trait]
pub trait AsyncNode<Stimulus: Send>: Send {
    /// Owned state threaded through each async tick.
    type State: Send;

    /// Construct the initial state for this node.
    async fn init(&self) -> Self::State;
    /// Advance one async tick; returns the updated state wrapped in an `Outcome`.
    async fn step(&mut self, state: Self::State, input: Stimulus) -> Outcome<Self::State>;
    /// Reset internal position back to the start (default: no-op).
    async fn reset(&mut self) {}
    /// Abort any running work mid-tick (default: no-op).
    async fn interrupt(&mut self) {}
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
        self.reset().await
    }

    async fn dyn_async_interrupt(&mut self) {
        self.interrupt().await
    }
}
