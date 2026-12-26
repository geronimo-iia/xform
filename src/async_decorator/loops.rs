use core::future::Future;

use crate::async_node::AsyncNode;
use crate::node::Outcome;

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

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;

    use super::{AsyncRepeat, AsyncRetry};
    use crate::describe::{Describe, Descriptor, NodeKind};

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
}
