use crate::node::Outcome;

/// Leaf node trait for nodes whose `step` awaits internally (feature `async-nodes`).
///
/// `DynAsyncNode` is the object-safe companion — see `async_composite` for composites.
#[async_trait::async_trait]
pub trait AsyncNode<Stimulus: Send>: Send {
    type State: Send;

    async fn init(&self) -> Self::State;
    async fn step(&mut self, state: Self::State, input: Stimulus) -> Outcome<Self::State>;
    async fn reset(&mut self) {}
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
    async fn dyn_async_init(&self) -> S;
    async fn dyn_async_step(&mut self, state: S, input: Stimulus) -> Outcome<S>;
    async fn dyn_async_reset(&mut self) {}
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
