use crate::node::Outcome;

/// Async variant of `Node<Stimulus>` for leaf nodes whose `step` awaits internally.
///
/// Only leaf nodes are supported. Async composites require `DynAsyncNode` — deferred to v0.3.
#[async_trait::async_trait]
pub trait AsyncNode<Stimulus: Send>: Send {
    type State: Send;

    async fn init(&self) -> Self::State;
    async fn step(&mut self, state: Self::State, input: Stimulus) -> Outcome<Self::State>;
    async fn reset(&mut self) {}
    async fn interrupt(&mut self) {}
}
