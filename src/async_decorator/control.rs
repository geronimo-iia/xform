use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
#[cfg(feature = "async")]
use core::time::Duration;

use crate::async_node::AsyncNode;
use crate::node::Outcome;

/// Async counterpart of [`NodeMapState`](crate::decorator::NodeMapState): adapts an
/// `AsyncNode`'s `State` type for use inside a composite expecting a different `State` type.
pub struct AsyncNodeMapState<N, S, ToInner, FromInner> {
    inner: N,
    to_inner: ToInner,
    from_inner: FromInner,
    _s: PhantomData<fn(S) -> S>,
}

impl<N: fmt::Debug, S, ToInner, FromInner> fmt::Debug
    for AsyncNodeMapState<N, S, ToInner, FromInner>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncNodeMapState")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<N, S, ToInner, FromInner> AsyncNodeMapState<N, S, ToInner, FromInner> {
    /// Wrap `inner` with `to_inner` (outer→inner state) and `from_inner` (inner→outer state).
    #[must_use]
    pub fn new(inner: N, to_inner: ToInner, from_inner: FromInner) -> Self {
        Self {
            inner,
            to_inner,
            from_inner,
            _s: PhantomData,
        }
    }
}

impl<Stim, N, S, ToInner, FromInner> AsyncNode<Stim> for AsyncNodeMapState<N, S, ToInner, FromInner>
where
    Stim: Send,
    S: Send,
    N: AsyncNode<Stim>,
    ToInner: Fn(S) -> N::State + Send,
    FromInner: Fn(N::State) -> S + Send + Sync,
{
    type State = S;

    fn init(&self) -> impl Future<Output = S> + Send {
        let fut = self.inner.init();
        let from_inner = &self.from_inner;
        async move { (from_inner)(fut.await) }
    }

    async fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        let inner_state = (self.to_inner)(state);
        self.inner
            .step(inner_state, input)
            .await
            .map_state(|s| (self.from_inner)(s))
    }

    async fn reset(&mut self) {
        self.inner.reset().await;
    }

    async fn interrupt(&mut self) {
        self.inner.interrupt().await;
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("AsyncNodeMapState", crate::describe::NodeKind::Decorator)
            .with_diagnostic_state(core::any::type_name::<S>())
            .with_children(alloc::vec![self.inner.describe_node()])
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AsyncBranchState {
    Idle,
    Then,
    Else,
}

/// Async counterpart of [`IfThenElse`](crate::decorator::IfThenElse): evaluates `condition`,
/// then ticks `then_branch` on `Success` or `else_branch` on `Failure`.
///
/// Tracks the active running branch across ticks so a `Running` branch is resumed directly
/// without re-evaluating `condition`.
#[derive(Debug, Clone)]
pub struct AsyncIfThenElse<C, T, E> {
    condition: C,
    then_branch: T,
    else_branch: E,
    active: AsyncBranchState,
}

impl<C, T, E> AsyncIfThenElse<C, T, E> {
    /// Construct an `AsyncIfThenElse` node from `condition`, `then_branch`, and `else_branch`.
    #[must_use]
    pub fn new(condition: C, then_branch: T, else_branch: E) -> Self {
        Self {
            condition,
            then_branch,
            else_branch,
            active: AsyncBranchState::Idle,
        }
    }

    async fn step_then<Stim, S>(&mut self, state: S, input: Stim) -> Outcome<S>
    where
        Stim: Send,
        S: Send,
        C: AsyncNode<Stim, State = S>,
        T: AsyncNode<Stim, State = S>,
        E: AsyncNode<Stim, State = S>,
    {
        match self.then_branch.step(state, input).await {
            Outcome::Running(s) => {
                self.active = AsyncBranchState::Then;
                Outcome::Running(s)
            }
            Outcome::Success(s) => {
                self.active = AsyncBranchState::Idle;
                Outcome::Success(s)
            }
            Outcome::Failure(s) => {
                self.active = AsyncBranchState::Idle;
                Outcome::Failure(s)
            }
            Outcome::Interrupted(s) => {
                self.active = AsyncBranchState::Idle;
                self.condition.reset().await;
                self.then_branch.reset().await;
                self.else_branch.reset().await;
                Outcome::Interrupted(s)
            }
        }
    }

    async fn step_else<Stim, S>(&mut self, state: S, input: Stim) -> Outcome<S>
    where
        Stim: Send,
        S: Send,
        C: AsyncNode<Stim, State = S>,
        T: AsyncNode<Stim, State = S>,
        E: AsyncNode<Stim, State = S>,
    {
        match self.else_branch.step(state, input).await {
            Outcome::Running(s) => {
                self.active = AsyncBranchState::Else;
                Outcome::Running(s)
            }
            Outcome::Success(s) => {
                self.active = AsyncBranchState::Idle;
                Outcome::Success(s)
            }
            Outcome::Failure(s) => {
                self.active = AsyncBranchState::Idle;
                Outcome::Failure(s)
            }
            Outcome::Interrupted(s) => {
                self.active = AsyncBranchState::Idle;
                self.condition.reset().await;
                self.then_branch.reset().await;
                self.else_branch.reset().await;
                Outcome::Interrupted(s)
            }
        }
    }
}

impl<Stim, S, C, T, E> AsyncNode<Stim> for AsyncIfThenElse<C, T, E>
where
    Stim: Send + Clone,
    S: Send,
    C: AsyncNode<Stim, State = S>,
    T: AsyncNode<Stim, State = S>,
    E: AsyncNode<Stim, State = S>,
{
    type State = S;

    fn init(&self) -> impl Future<Output = S> + Send {
        self.condition.init()
    }

    async fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        match self.active {
            AsyncBranchState::Then => self.step_then(state, input).await,
            AsyncBranchState::Else => self.step_else(state, input).await,
            AsyncBranchState::Idle => match self.condition.step(state, input.clone()).await {
                Outcome::Success(s) => {
                    self.condition.reset().await;
                    self.step_then(s, input).await
                }
                Outcome::Failure(s) => {
                    self.condition.reset().await;
                    self.step_else(s, input).await
                }
                Outcome::Running(s) => Outcome::Running(s),
                Outcome::Interrupted(s) => {
                    self.reset().await;
                    Outcome::Interrupted(s)
                }
            },
        }
    }

    async fn reset(&mut self) {
        self.active = AsyncBranchState::Idle;
        self.condition.reset().await;
        self.then_branch.reset().await;
        self.else_branch.reset().await;
    }

    async fn interrupt(&mut self) {
        match self.active {
            AsyncBranchState::Idle => self.condition.interrupt().await,
            AsyncBranchState::Then => self.then_branch.interrupt().await,
            AsyncBranchState::Else => self.else_branch.interrupt().await,
        }
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("AsyncIfThenElse", crate::describe::NodeKind::Composite)
            .with_children(alloc::vec![
                self.condition.describe_node(),
                self.then_branch.describe_node(),
                self.else_branch.describe_node(),
            ])
    }
}

/// Async decorator that bounds each `step` with a `tokio::time::timeout`.
///
/// Requires both `async-nodes` and `async` features.
/// Requires `N::State: Clone` so the pre-tick state snapshot can be preserved when a timed-out
/// inner future is dropped. On timeout, calls `inner.interrupt().await` and `inner.reset().await`,
/// then returns `Outcome::Failure(snapshot)`.
#[cfg(feature = "async")]
#[derive(Debug, Clone)]
pub struct AsyncTimeout<N> {
    inner: N,
    duration: Duration,
}

#[cfg(feature = "async")]
impl<N> AsyncTimeout<N> {
    /// Wrap `inner` with a per-tick timeout `duration`.
    #[must_use]
    pub fn new(inner: N, duration: Duration) -> Self {
        Self { inner, duration }
    }

    /// Return the configured timeout duration.
    #[must_use]
    pub fn duration(&self) -> Duration {
        self.duration
    }
}

#[cfg(feature = "async")]
impl<Stim, N> AsyncNode<Stim> for AsyncTimeout<N>
where
    Stim: Send,
    N: AsyncNode<Stim>,
    N::State: Clone,
{
    type State = N::State;

    fn init(&self) -> impl Future<Output = N::State> + Send {
        self.inner.init()
    }

    async fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        let backup = state.clone();
        match tokio::time::timeout(self.duration, self.inner.step(state, input)).await {
            Ok(outcome) => outcome,
            Err(_elapsed) => {
                self.inner.interrupt().await;
                self.inner.reset().await;
                Outcome::Failure(backup)
            }
        }
    }

    async fn reset(&mut self) {
        self.inner.reset().await;
    }

    async fn interrupt(&mut self) {
        self.inner.interrupt().await;
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("AsyncTimeout", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.inner.describe_node()])
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;
    use core::any::type_name;

    #[cfg(feature = "async")]
    use super::AsyncTimeout;
    use super::{AsyncIfThenElse, AsyncNodeMapState};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<N: Describe, S, ToInner, FromInner> Describe for AsyncNodeMapState<N, S, ToInner, FromInner> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncNodeMapState", NodeKind::Decorator)
                .with_diagnostic_state(type_name::<S>())
                .with_children(vec![self.inner.describe()])
        }
    }

    impl<C: Describe, T: Describe, E: Describe> Describe for AsyncIfThenElse<C, T, E> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncIfThenElse", NodeKind::Composite).with_children(vec![
                self.condition.describe(),
                self.then_branch.describe(),
                self.else_branch.describe(),
            ])
        }
    }

    #[cfg(feature = "async")]
    impl<N: Describe> Describe for AsyncTimeout<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncTimeout", NodeKind::Decorator)
                .with_children(vec![self.inner.describe()])
        }
    }
}
