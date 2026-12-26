//! Decorator and branching BT nodes: `Inverter`, `ForceSuccess`, `ForceFailure`,
//! `Repeat`, `Retry`, `RepeatWhile`, `RepeatUntil`, `IfThenElse`, `Guard`,
//! `NodeMapState`, `Cooldown`, `Clock`, `StdClock`.
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use crate::node::{Node, Outcome};

/// Inverts `Success` ↔ `Failure`; passes `Running` and `Interrupted` through unchanged.
#[derive(Debug, Clone)]
pub struct Inverter<N>(pub N);

impl<N> Inverter<N> {
    /// Wrap `inner`, inverting its `Success`/`Failure` outcomes.
    pub fn new(inner: N) -> Self {
        Self(inner)
    }
}

impl<Stim, N: Node<Stim>> Node<Stim> for Inverter<N> {
    type State = N::State;

    fn init(&self) -> N::State {
        self.0.init()
    }

    fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        match self.0.step(state, input) {
            Outcome::Success(s) => Outcome::Failure(s),
            Outcome::Failure(s) => Outcome::Success(s),
            r => r,
        }
    }

    fn reset(&mut self) {
        self.0.reset();
    }

    fn interrupt(&mut self) {
        self.0.interrupt();
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("Inverter", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.0.describe_node()])
    }
}

/// Maps `Failure` → `Success`; preserves `Success`, `Running`, and `Interrupted`.
#[derive(Debug, Clone)]
pub struct ForceSuccess<N>(pub N);

impl<N> ForceSuccess<N> {
    /// Wrap `inner`, turning any `Failure` outcome into `Success`.
    pub fn new(inner: N) -> Self {
        Self(inner)
    }
}

impl<Stim, N: Node<Stim>> Node<Stim> for ForceSuccess<N> {
    type State = N::State;

    fn init(&self) -> N::State {
        self.0.init()
    }

    fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        match self.0.step(state, input) {
            Outcome::Failure(s) => Outcome::Success(s),
            other => other,
        }
    }

    fn reset(&mut self) {
        self.0.reset();
    }

    fn interrupt(&mut self) {
        self.0.interrupt();
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("ForceSuccess", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.0.describe_node()])
    }
}

/// Maps `Success` → `Failure`; preserves `Failure`, `Running`, and `Interrupted`.
#[derive(Debug, Clone)]
pub struct ForceFailure<N>(pub N);

impl<N> ForceFailure<N> {
    /// Wrap `inner`, turning any `Success` outcome into `Failure`.
    pub fn new(inner: N) -> Self {
        Self(inner)
    }
}

impl<Stim, N: Node<Stim>> Node<Stim> for ForceFailure<N> {
    type State = N::State;

    fn init(&self) -> N::State {
        self.0.init()
    }

    fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        match self.0.step(state, input) {
            Outcome::Success(s) => Outcome::Failure(s),
            other => other,
        }
    }

    fn reset(&mut self) {
        self.0.reset();
    }

    fn interrupt(&mut self) {
        self.0.interrupt();
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("ForceFailure", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.0.describe_node()])
    }
}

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BranchState {
    Idle,
    Then,
    Else,
}

/// Stateful conditional branch: evaluates `condition`, then ticks `then_branch` on `Success`
/// or `else_branch` on `Failure`.
///
/// Unlike `Selector([Sequence([C, T]), E])`, a `Failure` from `then_branch` propagates
/// directly as `Failure` instead of falling through to `else_branch`.
/// While a chosen branch returns `Running`, subsequent ticks resume that branch directly
/// without re-evaluating `condition`.
#[derive(Debug, Clone)]
pub struct IfThenElse<C, T, E> {
    condition: C,
    then_branch: T,
    else_branch: E,
    active: BranchState,
}

impl<C, T, E> IfThenElse<C, T, E> {
    /// Construct an `IfThenElse` node from `condition`, `then_branch`, and `else_branch`.
    pub fn new(condition: C, then_branch: T, else_branch: E) -> Self {
        Self {
            condition,
            then_branch,
            else_branch,
            active: BranchState::Idle,
        }
    }

    fn step_then<Stim, S>(&mut self, state: S, input: Stim) -> Outcome<S>
    where
        C: Node<Stim, State = S>,
        T: Node<Stim, State = S>,
        E: Node<Stim, State = S>,
    {
        match self.then_branch.step(state, input) {
            Outcome::Running(s) => {
                self.active = BranchState::Then;
                Outcome::Running(s)
            }
            Outcome::Success(s) => {
                self.active = BranchState::Idle;
                Outcome::Success(s)
            }
            Outcome::Failure(s) => {
                self.active = BranchState::Idle;
                Outcome::Failure(s)
            }
            Outcome::Interrupted(s) => {
                self.active = BranchState::Idle;
                self.condition.reset();
                self.then_branch.reset();
                self.else_branch.reset();
                Outcome::Interrupted(s)
            }
        }
    }

    fn step_else<Stim, S>(&mut self, state: S, input: Stim) -> Outcome<S>
    where
        C: Node<Stim, State = S>,
        T: Node<Stim, State = S>,
        E: Node<Stim, State = S>,
    {
        match self.else_branch.step(state, input) {
            Outcome::Running(s) => {
                self.active = BranchState::Else;
                Outcome::Running(s)
            }
            Outcome::Success(s) => {
                self.active = BranchState::Idle;
                Outcome::Success(s)
            }
            Outcome::Failure(s) => {
                self.active = BranchState::Idle;
                Outcome::Failure(s)
            }
            Outcome::Interrupted(s) => {
                self.active = BranchState::Idle;
                self.condition.reset();
                self.then_branch.reset();
                self.else_branch.reset();
                Outcome::Interrupted(s)
            }
        }
    }
}

impl<Stim, S, C, T, E> Node<Stim> for IfThenElse<C, T, E>
where
    Stim: Clone,
    C: Node<Stim, State = S>,
    T: Node<Stim, State = S>,
    E: Node<Stim, State = S>,
{
    type State = S;

    fn init(&self) -> S {
        self.condition.init()
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        match self.active {
            BranchState::Then => self.step_then(state, input),
            BranchState::Else => self.step_else(state, input),
            BranchState::Idle => match self.condition.step(state, input.clone()) {
                Outcome::Success(s) => {
                    self.condition.reset();
                    self.step_then(s, input)
                }
                Outcome::Failure(s) => {
                    self.condition.reset();
                    self.step_else(s, input)
                }
                Outcome::Running(s) => Outcome::Running(s),
                Outcome::Interrupted(s) => {
                    self.reset();
                    Outcome::Interrupted(s)
                }
            },
        }
    }

    fn reset(&mut self) {
        self.active = BranchState::Idle;
        self.condition.reset();
        self.then_branch.reset();
        self.else_branch.reset();
    }

    fn interrupt(&mut self) {
        match self.active {
            BranchState::Idle => self.condition.interrupt(),
            BranchState::Then => self.then_branch.interrupt(),
            BranchState::Else => self.else_branch.interrupt(),
        }
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("IfThenElse", crate::describe::NodeKind::Composite)
            .with_children(alloc::vec![
                self.condition.describe_node(),
                self.then_branch.describe_node(),
                self.else_branch.describe_node(),
            ])
    }
}

/// Reactive guard: re-evaluates `condition` on every tick and ticks `body` only while `condition`
/// succeeds.
///
/// If `condition` flips to `Failure` (or `Running`) while `body` was previously `Running`,
/// `Guard` calls `body.interrupt()` and `body.reset()` before returning.
#[derive(Debug, Clone)]
pub struct Guard<C, T> {
    condition: C,
    body: T,
    body_running: bool,
}

impl<C, T> Guard<C, T> {
    /// Construct a reactive `Guard` protecting `body` with `condition`.
    pub fn new(condition: C, body: T) -> Self {
        Self {
            condition,
            body,
            body_running: false,
        }
    }
}

impl<Stim, S, C, T> Node<Stim> for Guard<C, T>
where
    Stim: Clone,
    C: Node<Stim, State = S>,
    T: Node<Stim, State = S>,
{
    type State = S;

    fn init(&self) -> S {
        self.body.init()
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        match self.condition.step(state, input.clone()) {
            Outcome::Success(s) => {
                self.condition.reset();
                match self.body.step(s, input) {
                    Outcome::Running(s2) => {
                        self.body_running = true;
                        Outcome::Running(s2)
                    }
                    Outcome::Success(s2) => {
                        self.body_running = false;
                        Outcome::Success(s2)
                    }
                    Outcome::Failure(s2) => {
                        self.body_running = false;
                        Outcome::Failure(s2)
                    }
                    Outcome::Interrupted(s2) => {
                        self.reset();
                        Outcome::Interrupted(s2)
                    }
                }
            }
            Outcome::Failure(s) => {
                if self.body_running {
                    self.body.interrupt();
                    self.body.reset();
                    self.body_running = false;
                }
                self.condition.reset();
                Outcome::Failure(s)
            }
            Outcome::Running(s) => {
                if self.body_running {
                    self.body.interrupt();
                    self.body.reset();
                    self.body_running = false;
                }
                Outcome::Running(s)
            }
            Outcome::Interrupted(s) => {
                if self.body_running {
                    self.body.interrupt();
                }
                self.reset();
                Outcome::Interrupted(s)
            }
        }
    }

    fn reset(&mut self) {
        self.body_running = false;
        self.condition.reset();
        self.body.reset();
    }

    fn interrupt(&mut self) {
        self.condition.interrupt();
        if self.body_running {
            self.body.interrupt();
        }
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("Guard", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![
                self.condition.describe_node(),
                self.body.describe_node(),
            ])
    }
}

/// Adapts a `Node`'s `State` type for use inside a composite expecting a different `State` type.
///
/// Primary use case: nest `Parallel<Stim, S>` (State=`Vec<S>`) inside `Sequence<Stim, S>`
/// (State=`S`) by providing `to_inner: S -> Vec<S>` and `from_inner: Vec<S> -> S`.
pub struct NodeMapState<N, S, ToInner, FromInner> {
    inner: N,
    to_inner: ToInner,
    from_inner: FromInner,
    _s: PhantomData<S>,
}

impl<N: fmt::Debug, S, ToInner, FromInner> fmt::Debug for NodeMapState<N, S, ToInner, FromInner> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeMapState")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<N, S, ToInner, FromInner> NodeMapState<N, S, ToInner, FromInner> {
    /// Wrap `inner` with `to_inner` (outer→inner state) and `from_inner` (inner→outer state).
    pub fn new(inner: N, to_inner: ToInner, from_inner: FromInner) -> Self {
        Self {
            inner,
            to_inner,
            from_inner,
            _s: PhantomData,
        }
    }
}

impl<Stim, N, S, ToInner, FromInner> Node<Stim> for NodeMapState<N, S, ToInner, FromInner>
where
    N: Node<Stim>,
    ToInner: Fn(S) -> N::State,
    FromInner: Fn(N::State) -> S,
{
    type State = S;

    fn init(&self) -> S {
        (self.from_inner)(self.inner.init())
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        let inner_state = (self.to_inner)(state);
        self.inner
            .step(inner_state, input)
            .map_state(|s| (self.from_inner)(s))
    }

    fn reset(&mut self) {
        self.inner.reset();
    }

    fn interrupt(&mut self) {
        self.inner.interrupt();
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("NodeMapState", crate::describe::NodeKind::Decorator)
            .with_diagnostic_state(core::any::type_name::<S>())
            .with_children(alloc::vec![self.inner.describe_node()])
    }
}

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
    use core::any::type_name;

    use super::{
        Clock, Cooldown, ForceFailure, ForceSuccess, Guard, IfThenElse, Inverter, NodeMapState,
        Repeat, RepeatUntil, RepeatWhile, Retry,
    };
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<N: Describe> Describe for Inverter<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Inverter", NodeKind::Decorator).with_children(vec![self.0.describe()])
        }
    }

    impl<N: Describe> Describe for ForceSuccess<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("ForceSuccess", NodeKind::Decorator)
                .with_children(vec![self.0.describe()])
        }
    }

    impl<N: Describe> Describe for ForceFailure<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("ForceFailure", NodeKind::Decorator)
                .with_children(vec![self.0.describe()])
        }
    }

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

    impl<C: Describe, T: Describe, E: Describe> Describe for IfThenElse<C, T, E> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("IfThenElse", NodeKind::Composite).with_children(vec![
                self.condition.describe(),
                self.then_branch.describe(),
                self.else_branch.describe(),
            ])
        }
    }

    impl<C: Describe, T: Describe> Describe for Guard<C, T> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Guard", NodeKind::Decorator)
                .with_children(vec![self.condition.describe(), self.body.describe()])
        }
    }

    impl<N: Describe, S, ToInner, FromInner> Describe for NodeMapState<N, S, ToInner, FromInner> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("NodeMapState", NodeKind::Decorator)
                .with_diagnostic_state(type_name::<S>())
                .with_children(vec![self.inner.describe()])
        }
    }

    impl<N: Describe, C: Clock> Describe for Cooldown<N, C> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Cooldown", NodeKind::Decorator)
                .with_children(vec![self.inner.describe()])
        }
    }
}
