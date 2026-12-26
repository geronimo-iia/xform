use crate::node::{Node, Outcome};

/// Re-runs inner node up to `max` times (`None` = infinite). Returns `Success` after `N` completions.
/// Returns `Failure` immediately if inner fails.
#[derive(Debug, Clone)]
pub struct Repeat<N> {
    /// The inner node re-ticked each loop iteration.
    pub inner: N,
    /// Maximum repetitions before returning `Success`. `None` = repeat indefinitely until `Failure`.
    pub max: Option<usize>,
    count: usize,
}

impl<N> Repeat<N> {
    /// Wrap `inner`. Pass `None` for `max` to repeat indefinitely until `Failure`.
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
    pub fn times(inner: N, n: usize) -> Self {
        Self::new(inner, Some(n))
    }

    /// Repeat `inner` indefinitely until it returns `Failure` or `Interrupted`.
    pub fn forever(inner: N) -> Self {
        Self::new(inner, None)
    }
}

impl<Stim, N: Node<Stim>> Node<Stim> for Repeat<N> {
    type State = N::State;

    fn init(&self) -> N::State {
        self.inner.init()
    }

    fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        if self.max == Some(0) {
            return Outcome::Success(state);
        }
        match self.inner.step(state, input) {
            Outcome::Success(s) => {
                self.count += 1;
                self.inner.reset();
                if self.max.is_some_and(|m| self.count >= m) {
                    self.count = 0;
                    Outcome::Success(s)
                } else {
                    Outcome::Running(s)
                }
            }
            Outcome::Failure(s) => {
                self.count = 0;
                self.inner.reset();
                Outcome::Failure(s)
            }
            Outcome::Interrupted(s) => {
                self.count = 0;
                self.inner.reset();
                Outcome::Interrupted(s)
            }
            Outcome::Running(s) => Outcome::Running(s),
        }
    }

    fn reset(&mut self) {
        self.count = 0;
        self.inner.reset();
    }

    fn interrupt(&mut self) {
        self.inner.interrupt();
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("Repeat", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.inner.describe_node()])
    }
}

/// Retries `inner` after `Failure` up to `max` total attempts (`None` = retry until `Success`).
///
/// Returns `Running` between failed attempts and resets `inner` before the next attempt,
/// keeping preemption and interruption responsive across ticks.
#[derive(Debug, Clone)]
pub struct Retry<N> {
    /// The inner node retried on each `Failure`.
    pub inner: N,
    /// Maximum total attempts before returning `Failure`. `None` = retry indefinitely until `Success`.
    pub max: Option<usize>,
    attempts: usize,
}

impl<N> Retry<N> {
    /// Wrap `inner` with an optional attempt limit (`None` = retry until `Success`).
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
    pub fn times(inner: N, n: usize) -> Self {
        Self::new(inner, Some(n))
    }

    /// Retry `inner` indefinitely until it returns `Success` or `Interrupted`.
    pub fn until_success(inner: N) -> Self {
        Self::new(inner, None)
    }
}

impl<Stim, N: Node<Stim>> Node<Stim> for Retry<N> {
    type State = N::State;

    fn init(&self) -> N::State {
        self.inner.init()
    }

    fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        if self.max == Some(0) {
            return Outcome::Failure(state);
        }
        match self.inner.step(state, input) {
            Outcome::Success(s) => {
                self.attempts = 0;
                self.inner.reset();
                Outcome::Success(s)
            }
            Outcome::Failure(s) => {
                self.attempts += 1;
                self.inner.reset();
                if self.max.is_some_and(|m| self.attempts >= m) {
                    self.attempts = 0;
                    Outcome::Failure(s)
                } else {
                    Outcome::Running(s)
                }
            }
            Outcome::Interrupted(s) => {
                self.attempts = 0;
                self.inner.reset();
                Outcome::Interrupted(s)
            }
            Outcome::Running(s) => Outcome::Running(s),
        }
    }

    fn reset(&mut self) {
        self.attempts = 0;
        self.inner.reset();
    }

    fn interrupt(&mut self) {
        self.inner.interrupt();
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("Retry", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.inner.describe_node()])
    }
}

/// Tick-per-iteration loop: evaluates `condition` before each iteration and ticks `body`
/// while `condition` succeeds.
///
/// - When `condition` returns `Failure`, the loop terminates with `Outcome::Success`.
/// - When `condition` returns `Success`, `body` is ticked; if `body` succeeds, the loop resets
///   `body` and returns `Outcome::Running` so the next iteration occurs on the next tick.
/// - If `body` returns `Running`, subsequent ticks resume `body` directly until it finishes.
/// - `Failure` from `body` and `Interrupted` from either child propagate immediately.
#[derive(Debug, Clone)]
pub struct RepeatWhile<C, N> {
    condition: C,
    body: N,
    in_body: bool,
}

impl<C, N> RepeatWhile<C, N> {
    /// Construct a `RepeatWhile` decorator from `condition` and `body`.
    pub fn new(condition: C, body: N) -> Self {
        Self {
            condition,
            body,
            in_body: false,
        }
    }

    fn step_body<Stim, S>(&mut self, state: S, input: Stim) -> Outcome<S>
    where
        C: Node<Stim, State = S>,
        N: Node<Stim, State = S>,
    {
        match self.body.step(state, input) {
            Outcome::Running(s) => {
                self.in_body = true;
                Outcome::Running(s)
            }
            Outcome::Success(s) => {
                self.in_body = false;
                self.body.reset();
                Outcome::Running(s)
            }
            Outcome::Failure(s) => {
                self.in_body = false;
                self.condition.reset();
                self.body.reset();
                Outcome::Failure(s)
            }
            Outcome::Interrupted(s) => {
                self.in_body = false;
                self.condition.reset();
                self.body.reset();
                Outcome::Interrupted(s)
            }
        }
    }
}

impl<Stim, S, C, N> Node<Stim> for RepeatWhile<C, N>
where
    Stim: Clone,
    C: Node<Stim, State = S>,
    N: Node<Stim, State = S>,
{
    type State = S;

    fn init(&self) -> S {
        self.body.init()
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        if self.in_body {
            return self.step_body(state, input);
        }
        match self.condition.step(state, input.clone()) {
            Outcome::Success(s) => {
                self.condition.reset();
                self.step_body(s, input)
            }
            Outcome::Failure(s) => {
                self.reset();
                Outcome::Success(s)
            }
            Outcome::Running(s) => Outcome::Running(s),
            Outcome::Interrupted(s) => {
                self.reset();
                Outcome::Interrupted(s)
            }
        }
    }

    fn reset(&mut self) {
        self.in_body = false;
        self.condition.reset();
        self.body.reset();
    }

    fn interrupt(&mut self) {
        if self.in_body {
            self.body.interrupt();
        } else {
            self.condition.interrupt();
        }
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("RepeatWhile", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![
                self.condition.describe_node(),
                self.body.describe_node(),
            ])
    }
}

/// Tick-per-iteration loop: evaluates `condition` before each iteration and ticks `body`
/// until `condition` succeeds.
///
/// - When `condition` returns `Success`, the loop terminates with `Outcome::Success`.
/// - When `condition` returns `Failure`, `body` is ticked; if `body` succeeds, the loop resets
///   `body` and returns `Outcome::Running` so the next iteration occurs on the next tick.
/// - If `body` returns `Running`, subsequent ticks resume `body` directly until it finishes.
/// - `Failure` from `body` and `Interrupted` from either child propagate immediately.
#[derive(Debug, Clone)]
pub struct RepeatUntil<C, N> {
    condition: C,
    body: N,
    in_body: bool,
}

impl<C, N> RepeatUntil<C, N> {
    /// Construct a `RepeatUntil` decorator from `condition` and `body`.
    pub fn new(condition: C, body: N) -> Self {
        Self {
            condition,
            body,
            in_body: false,
        }
    }

    fn step_body<Stim, S>(&mut self, state: S, input: Stim) -> Outcome<S>
    where
        C: Node<Stim, State = S>,
        N: Node<Stim, State = S>,
    {
        match self.body.step(state, input) {
            Outcome::Running(s) => {
                self.in_body = true;
                Outcome::Running(s)
            }
            Outcome::Success(s) => {
                self.in_body = false;
                self.body.reset();
                Outcome::Running(s)
            }
            Outcome::Failure(s) => {
                self.in_body = false;
                self.condition.reset();
                self.body.reset();
                Outcome::Failure(s)
            }
            Outcome::Interrupted(s) => {
                self.in_body = false;
                self.condition.reset();
                self.body.reset();
                Outcome::Interrupted(s)
            }
        }
    }
}

impl<Stim, S, C, N> Node<Stim> for RepeatUntil<C, N>
where
    Stim: Clone,
    C: Node<Stim, State = S>,
    N: Node<Stim, State = S>,
{
    type State = S;

    fn init(&self) -> S {
        self.body.init()
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        if self.in_body {
            return self.step_body(state, input);
        }
        match self.condition.step(state, input.clone()) {
            Outcome::Success(s) => {
                self.reset();
                Outcome::Success(s)
            }
            Outcome::Failure(s) => {
                self.condition.reset();
                self.step_body(s, input)
            }
            Outcome::Running(s) => Outcome::Running(s),
            Outcome::Interrupted(s) => {
                self.reset();
                Outcome::Interrupted(s)
            }
        }
    }

    fn reset(&mut self) {
        self.in_body = false;
        self.condition.reset();
        self.body.reset();
    }

    fn interrupt(&mut self) {
        if self.in_body {
            self.body.interrupt();
        } else {
            self.condition.interrupt();
        }
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("RepeatUntil", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![
                self.condition.describe_node(),
                self.body.describe_node(),
            ])
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;

    use super::{Repeat, RepeatUntil, RepeatWhile, Retry};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<N: Describe> Describe for Repeat<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Repeat", NodeKind::Decorator)
                .with_children(vec![self.inner.describe()])
        }
    }

    impl<N: Describe> Describe for Retry<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Retry", NodeKind::Decorator).with_children(vec![self.inner.describe()])
        }
    }

    impl<C: Describe, N: Describe> Describe for RepeatWhile<C, N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("RepeatWhile", NodeKind::Decorator)
                .with_children(vec![self.condition.describe(), self.body.describe()])
        }
    }

    impl<C: Describe, N: Describe> Describe for RepeatUntil<C, N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("RepeatUntil", NodeKind::Decorator)
                .with_children(vec![self.condition.describe(), self.body.describe()])
        }
    }
}
