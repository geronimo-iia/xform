//! Async BT decorators and adapters: `SyncToAsync`, `AsyncInverter`, `AsyncForceSuccess`,
//! `AsyncForceFailure`, `AsyncRepeat`, `AsyncRetry`, `AsyncNodeMapState`, `AsyncIfThenElse`,
//! and `AsyncTimeout` (feature `async-nodes`).
use core::fmt;
use core::future::{Future, ready};
use core::marker::PhantomData;
#[cfg(feature = "async")]
use core::time::Duration;

use crate::async_node::AsyncNode;
use crate::node::{Node, Outcome};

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

/// Async counterpart of [`Repeat`](crate::decorator::Repeat): re-runs `inner` up to `max` times
/// (`None` = infinite). Returns `Success` after `N` completions, or `Failure` immediately if
/// `inner` fails.
#[derive(Debug, Clone)]
pub struct AsyncRepeat<N> {
    /// The inner async node re-ticked each loop iteration.
    pub inner: N,
    /// Maximum repetitions before returning `Success`. `None` = repeat indefinitely until `Failure`.
    pub max: Option<usize>,
    count: usize,
}

impl<N> AsyncRepeat<N> {
    /// Wrap `inner`. Pass `None` for `max` to repeat indefinitely until `Failure`.
    #[must_use]
    pub fn new(inner: N, max: Option<usize>) -> Self {
        Self {
            inner,
            max,
            count: 0,
        }
    }

    /// Repeat `inner` exactly `n` times, returning `Success` on the `n`-th completion.
    ///
    /// If `n == 0`, succeeds immediately without ticking `inner`.
    #[must_use]
    pub fn times(inner: N, n: usize) -> Self {
        Self::new(inner, Some(n))
    }

    /// Repeat `inner` indefinitely until it returns `Failure` or `Interrupted`.
    #[must_use]
    pub fn forever(inner: N) -> Self {
        Self::new(inner, None)
    }
}

impl<Stim, N> AsyncNode<Stim> for AsyncRepeat<N>
where
    Stim: Send,
    N: AsyncNode<Stim>,
{
    type State = N::State;

    fn init(&self) -> impl Future<Output = N::State> + Send {
        self.inner.init()
    }

    async fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        if self.max == Some(0) {
            return Outcome::Success(state);
        }
        match self.inner.step(state, input).await {
            Outcome::Success(s) => {
                self.count += 1;
                self.inner.reset().await;
                if self.max.is_some_and(|m| self.count >= m) {
                    self.count = 0;
                    Outcome::Success(s)
                } else {
                    Outcome::Running(s)
                }
            }
            Outcome::Failure(s) => {
                self.count = 0;
                self.inner.reset().await;
                Outcome::Failure(s)
            }
            Outcome::Interrupted(s) => {
                self.count = 0;
                self.inner.reset().await;
                Outcome::Interrupted(s)
            }
            Outcome::Running(s) => Outcome::Running(s),
        }
    }

    async fn reset(&mut self) {
        self.count = 0;
        self.inner.reset().await;
    }

    async fn interrupt(&mut self) {
        self.inner.interrupt().await;
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("AsyncRepeat", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.inner.describe_node()])
    }
}

/// Async counterpart of [`Retry`](crate::decorator::Retry): retries `inner` after `Failure`
/// up to `max` total attempts (`None` = retry until `Success`).
#[derive(Debug, Clone)]
pub struct AsyncRetry<N> {
    /// The inner async node retried on each `Failure`.
    pub inner: N,
    /// Maximum total attempts before returning `Failure`. `None` = retry indefinitely until `Success`.
    pub max: Option<usize>,
    attempts: usize,
}

impl<N> AsyncRetry<N> {
    /// Wrap `inner` with an optional attempt limit (`None` = retry until `Success`).
    #[must_use]
    pub fn new(inner: N, max: Option<usize>) -> Self {
        Self {
            inner,
            max,
            attempts: 0,
        }
    }

    /// Retry `inner` for up to `n` total attempts before returning `Failure`.
    ///
    /// If `n == 0`, fails immediately without ticking `inner`.
    #[must_use]
    pub fn times(inner: N, n: usize) -> Self {
        Self::new(inner, Some(n))
    }

    /// Retry `inner` indefinitely until it returns `Success` or `Interrupted`.
    #[must_use]
    pub fn until_success(inner: N) -> Self {
        Self::new(inner, None)
    }
}

impl<Stim, N> AsyncNode<Stim> for AsyncRetry<N>
where
    Stim: Send,
    N: AsyncNode<Stim>,
{
    type State = N::State;

    fn init(&self) -> impl Future<Output = N::State> + Send {
        self.inner.init()
    }

    async fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        if self.max == Some(0) {
            return Outcome::Failure(state);
        }
        match self.inner.step(state, input).await {
            Outcome::Success(s) => {
                self.attempts = 0;
                self.inner.reset().await;
                Outcome::Success(s)
            }
            Outcome::Failure(s) => {
                self.attempts += 1;
                self.inner.reset().await;
                if self.max.is_some_and(|m| self.attempts >= m) {
                    self.attempts = 0;
                    Outcome::Failure(s)
                } else {
                    Outcome::Running(s)
                }
            }
            Outcome::Interrupted(s) => {
                self.attempts = 0;
                self.inner.reset().await;
                Outcome::Interrupted(s)
            }
            Outcome::Running(s) => Outcome::Running(s),
        }
    }

    async fn reset(&mut self) {
        self.attempts = 0;
        self.inner.reset().await;
    }

    async fn interrupt(&mut self) {
        self.inner.interrupt().await;
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("AsyncRetry", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.inner.describe_node()])
    }
}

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
    use super::{
        AsyncForceFailure, AsyncForceSuccess, AsyncIfThenElse, AsyncInverter, AsyncNodeMapState,
        AsyncRepeat, AsyncRetry, SyncToAsync,
    };
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<N: Describe> Describe for SyncToAsync<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("SyncToAsync", NodeKind::Decorator)
                .with_children(vec![self.0.describe()])
        }
    }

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

    impl<N: Describe> Describe for AsyncRepeat<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncRepeat", NodeKind::Decorator)
                .with_children(vec![self.inner.describe()])
        }
    }

    impl<N: Describe> Describe for AsyncRetry<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncRetry", NodeKind::Decorator)
                .with_children(vec![self.inner.describe()])
        }
    }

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
