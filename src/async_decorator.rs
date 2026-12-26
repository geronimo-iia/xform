//! Async BT decorators and adapters: `SyncToAsync`, `AsyncInverter`, `AsyncForceSuccess`,
//! `AsyncForceFailure`, `AsyncRepeat`, `AsyncRetry`, `AsyncNodeMapState`, `AsyncIfThenElse`,
//! and `AsyncTimeout` (feature `async-nodes`).
use core::future::{Future, ready};

use crate::async_node::AsyncNode;
use crate::node::{Node, Outcome};

mod control;
mod loops;
mod outcome;

#[cfg(feature = "async")]
pub use control::AsyncTimeout;
pub use control::{AsyncIfThenElse, AsyncNodeMapState};
pub use loops::{AsyncRepeat, AsyncRetry};
pub use outcome::{AsyncForceFailure, AsyncForceSuccess, AsyncInverter};

/// Adapts any synchronous [`Node`] into an [`AsyncNode`].
///
/// When `N: Send + Sync`, `SyncToAsync<N>` is also `Send + Sync` and automatically
/// implements [`DynAsyncNode`](crate::async_node::DynAsyncNode) for use inside async composites.
#[derive(Debug, Clone)]
pub struct SyncToAsync<N>(pub N);

impl<N> SyncToAsync<N> {
    /// Wrap synchronous node `inner` as an [`AsyncNode`].
    #[must_use]
    pub fn new(inner: N) -> Self {
        Self(inner)
    }

    /// Consume the adapter and return the wrapped synchronous node.
    #[must_use]
    pub fn into_inner(self) -> N {
        self.0
    }
}

impl<Stim, N> AsyncNode<Stim> for SyncToAsync<N>
where
    Stim: Send,
    N: Node<Stim> + Send,
    N::State: Send,
{
    type State = N::State;

    fn init(&self) -> impl Future<Output = N::State> + Send {
        ready(self.0.init())
    }

    fn step(
        &mut self,
        state: N::State,
        input: Stim,
    ) -> impl Future<Output = Outcome<N::State>> + Send {
        ready(self.0.step(state, input))
    }

    fn reset(&mut self) -> impl Future<Output = ()> + Send {
        self.0.reset();
        ready(())
    }

    fn interrupt(&mut self) -> impl Future<Output = ()> + Send {
        self.0.interrupt();
        ready(())
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("SyncToAsync", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.0.describe_node()])
    }
}

#[cfg(feature = "describe")]
impl<N: crate::describe::Describe> crate::describe::Describe for SyncToAsync<N> {
    fn describe(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("SyncToAsync", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.0.describe()])
    }
}
