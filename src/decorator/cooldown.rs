use core::fmt;
use core::time::Duration;

use crate::node::{Node, Outcome};

/// Monotonic clock abstraction for time-based decorators such as [`Cooldown`].
///
/// Injectable so both synchronous and async tests can advance time deterministically.
pub trait Clock {
    /// Opaque monotonic timestamp value.
    type Instant: Copy;

    /// Capture the current timestamp.
    fn now(&self) -> Self::Instant;

    /// Duration elapsed since `since`.
    fn elapsed(&self, since: Self::Instant) -> Duration;
}

/// Standard monotonic clock backed by [`std::time::Instant`].
#[cfg(feature = "std")]
#[derive(Debug, Clone, Copy, Default)]
pub struct StdClock;

#[cfg(feature = "std")]
impl Clock for StdClock {
    type Instant = std::time::Instant;

    fn now(&self) -> Self::Instant {
        std::time::Instant::now()
    }

    fn elapsed(&self, since: Self::Instant) -> Duration {
        since.elapsed()
    }
}

/// Time-gated decorator that blocks re-execution of `inner` for `duration` after a
/// successful completion.
///
/// - When `inner` returns `Outcome::Success`, the cooldown window starts from `clock.now()`.
/// - Subsequent ticks while `clock.elapsed(last_finished) < duration` return
///   `Outcome::Failure(state)` without ticking `inner`.
/// - `Outcome::Running` and `Outcome::Failure` from `inner` do not start a cooldown window.
/// - [`Node::reset`] / `AsyncNode::reset` resets `inner`
///   while preserving the active cooldown timestamp so continuous tick loops (such as `Repeat`
///   or `BtReducer::continuous`) do not bypass the cooldown. Call [`Cooldown::reset_cooldown`]
///   to clear the cooldown timer explicitly.
#[cfg(feature = "std")]
pub struct Cooldown<N, C: Clock = StdClock> {
    inner: N,
    duration: Duration,
    clock: C,
    last_finished: Option<C::Instant>,
}

/// Time-gated decorator that blocks re-execution of `inner` for `duration` after a
/// successful completion.
///
/// - When `inner` returns `Outcome::Success`, the cooldown window starts from `clock.now()`.
/// - Subsequent ticks while `clock.elapsed(last_finished) < duration` return
///   `Outcome::Failure(state)` without ticking `inner`.
/// - `Outcome::Running` and `Outcome::Failure` from `inner` do not start a cooldown window.
/// - [`Node::reset`] / `AsyncNode::reset` resets `inner`
///   while preserving the active cooldown timestamp so continuous tick loops (such as `Repeat`
///   or `BtReducer::continuous`) do not bypass the cooldown. Call [`Cooldown::reset_cooldown`]
///   to clear the cooldown timer explicitly.
#[cfg(not(feature = "std"))]
pub struct Cooldown<N, C: Clock> {
    inner: N,
    duration: Duration,
    clock: C,
    last_finished: Option<C::Instant>,
}

#[cfg(feature = "std")]
impl<N> Cooldown<N, StdClock> {
    /// Wrap `inner` with a cooldown `duration` measured by [`StdClock`].
    #[must_use]
    pub fn new(inner: N, duration: Duration) -> Self {
        Self::with_clock(inner, duration, StdClock)
    }
}

impl<N: fmt::Debug, C: Clock + fmt::Debug> fmt::Debug for Cooldown<N, C>
where
    C::Instant: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cooldown")
            .field("inner", &self.inner)
            .field("duration", &self.duration)
            .field("clock", &self.clock)
            .field("last_finished", &self.last_finished)
            .finish()
    }
}

impl<N, C: Clock> Cooldown<N, C> {
    /// Wrap `inner` with a cooldown `duration` measured by an injectable [`Clock`].
    #[must_use]
    pub fn with_clock(inner: N, duration: Duration, clock: C) -> Self {
        Self {
            inner,
            duration,
            clock,
            last_finished: None,
        }
    }

    /// Return the configured cooldown duration.
    #[must_use]
    pub fn duration(&self) -> Duration {
        self.duration
    }

    /// Returns `true` if the node is currently within its cooldown window.
    #[must_use]
    pub fn is_cooling_down(&self) -> bool {
        self.last_finished
            .is_some_and(|since| self.clock.elapsed(since) < self.duration)
    }

    /// Clear any active cooldown timestamp so the next tick runs `inner` immediately.
    pub fn reset_cooldown(&mut self) {
        self.last_finished = None;
    }
}

impl<Stim, N, C> Node<Stim> for Cooldown<N, C>
where
    N: Node<Stim>,
    C: Clock,
{
    type State = N::State;

    fn init(&self) -> N::State {
        self.inner.init()
    }

    fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        if self.is_cooling_down() {
            return Outcome::Failure(state);
        }
        self.last_finished = None;
        match self.inner.step(state, input) {
            Outcome::Success(s) => {
                self.last_finished = Some(self.clock.now());
                Outcome::Success(s)
            }
            Outcome::Running(s) => Outcome::Running(s),
            Outcome::Failure(s) => Outcome::Failure(s),
            Outcome::Interrupted(s) => {
                self.inner.reset();
                Outcome::Interrupted(s)
            }
        }
    }

    fn reset(&mut self) {
        self.inner.reset();
    }

    fn interrupt(&mut self) {
        self.inner.interrupt();
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("Cooldown", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.inner.describe_node()])
    }
}

#[cfg(feature = "async-nodes")]
impl<Stim, N, C> crate::async_node::AsyncNode<Stim> for Cooldown<N, C>
where
    Stim: Send,
    N: crate::async_node::AsyncNode<Stim>,
    C: Clock + Send,
    C::Instant: Send,
{
    type State = N::State;

    fn init(&self) -> impl core::future::Future<Output = N::State> + Send {
        self.inner.init()
    }

    async fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        if self.is_cooling_down() {
            return Outcome::Failure(state);
        }
        self.last_finished = None;
        match self.inner.step(state, input).await {
            Outcome::Success(s) => {
                self.last_finished = Some(self.clock.now());
                Outcome::Success(s)
            }
            Outcome::Running(s) => Outcome::Running(s),
            Outcome::Failure(s) => Outcome::Failure(s),
            Outcome::Interrupted(s) => {
                self.inner.reset().await;
                Outcome::Interrupted(s)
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
        crate::describe::Descriptor::new("Cooldown", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.inner.describe_node()])
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;

    use super::{Clock, Cooldown};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<N: Describe, C: Clock> Describe for Cooldown<N, C> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Cooldown", NodeKind::Decorator)
                .with_children(vec![self.inner.describe()])
        }
    }
}
