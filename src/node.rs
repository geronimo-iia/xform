//! `Node` trait, `Outcome`, `ParallelPolicy`, `DynNode`, and built-in leaf nodes.

use core::fmt;
use core::marker::PhantomData;

/// Outcome of one behavior tree tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome<S> {
    /// Still working; carries updated state.
    Running(S),
    /// Task completed successfully.
    Success(S),
    /// Task failed; parent may try an alternative.
    Failure(S),
    /// Task was preempted by a higher-priority signal. Composites reset and propagate.
    Interrupted(S),
}

impl<S> Outcome<S> {
    /// Map the inner state, preserving the `Outcome` variant.
    pub fn map_state<S2>(self, f: impl FnOnce(S) -> S2) -> Outcome<S2> {
        match self {
            Outcome::Running(s) => Outcome::Running(f(s)),
            Outcome::Success(s) => Outcome::Success(f(s)),
            Outcome::Failure(s) => Outcome::Failure(f(s)),
            Outcome::Interrupted(s) => Outcome::Interrupted(f(s)),
        }
    }

    /// Returns `true` if the outcome is `Running`.
    pub fn is_running(&self) -> bool {
        matches!(self, Outcome::Running(_))
    }
    /// Returns `true` if the outcome is `Success`.
    pub fn is_success(&self) -> bool {
        matches!(self, Outcome::Success(_))
    }
    /// Returns `true` if the outcome is `Failure`.
    pub fn is_failure(&self) -> bool {
        matches!(self, Outcome::Failure(_))
    }
    /// Returns `true` if the outcome is `Interrupted`.
    pub fn is_interrupted(&self) -> bool {
        matches!(self, Outcome::Interrupted(_))
    }

    /// Consume the outcome and return the inner state, regardless of variant.
    pub fn take_state(self) -> S {
        match self {
            Outcome::Running(s)
            | Outcome::Success(s)
            | Outcome::Failure(s)
            | Outcome::Interrupted(s) => s,
        }
    }
}

/// A behavior tree node: maps one stimulus to an outcome, carrying state.
///
/// Unification insight: `Node::step` is `Reducer::step` + `Failure` semantics.
/// - `Running` ≡ `Step::Continue`
/// - `Success` ≡ `Step::Done` (completed)
/// - `Failure` — enables Selector recovery via `or_else` on `UnitResult`
///
/// Filter transducer ≡ Condition node: same predicate, different return encoding.
pub trait Node<Stimulus> {
    /// Owned state threaded through each tick.
    type State;

    /// Construct the initial state before the first tick.
    fn init(&self) -> Self::State;
    /// Advance one tick: receive owned `state` and `input`, return new `Outcome`.
    fn step(&mut self, state: Self::State, input: Stimulus) -> Outcome<Self::State>;
    /// Re-arm for the next evaluation cycle.
    fn reset(&mut self) {}
    /// Signal preemption. Node should return `Outcome::Interrupted` on its next `step` call.
    fn interrupt(&mut self) {}
    /// Produce an introspection [`Descriptor`](crate::describe::Descriptor) for this node
    /// (feature `describe`).
    ///
    /// Built-in nodes override this to delegate to their [`Describe`](crate::describe::Describe)
    /// implementation; custom nodes fall back to a diagnostic descriptor using their type name
    /// unless overridden.
    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::fallback_node::<Self, Stimulus, Self::State>()
    }
}

/// Extension methods for behavior tree [`Node`]s (feature `describe`).
#[cfg(feature = "describe")]
pub trait NodeExt<Stim>: Node<Stim> + Sized {
    /// Wrap this node with a human-readable name for [`Describe`](crate::describe::Describe)
    /// introspection.
    fn named(
        self,
        name: impl Into<alloc::borrow::Cow<'static, str>>,
    ) -> crate::describe::Named<Self> {
        crate::describe::Named::new(name, self)
    }
}

#[cfg(feature = "describe")]
impl<Stim, N: Node<Stim>> NodeExt<Stim> for N {}

/// Object-safe companion to `Node` for use in composite nodes with dynamic dispatch.
///
/// Blanket impl covers all `N: Node<Stimulus>` automatically.
pub trait DynNode<Stimulus, S> {
    /// Object-safe `init` for dynamic dispatch in composite nodes.
    fn dyn_init(&self) -> S;
    /// Object-safe `step` for dynamic dispatch in composite nodes.
    fn dyn_step(&mut self, state: S, input: Stimulus) -> Outcome<S>;
    /// Object-safe `reset` for dynamic dispatch.
    fn dyn_reset(&mut self);
    /// Object-safe `interrupt` for dynamic dispatch.
    fn dyn_interrupt(&mut self);
    /// Object-safe introspection hook for dynamic dispatch in composite nodes (feature `describe`).
    #[cfg(feature = "describe")]
    fn dyn_describe(&self) -> crate::describe::Descriptor;
}

impl<N, Stimulus> DynNode<Stimulus, N::State> for N
where
    N: Node<Stimulus>,
{
    fn dyn_init(&self) -> N::State {
        self.init()
    }
    fn dyn_step(&mut self, state: N::State, input: Stimulus) -> Outcome<N::State> {
        self.step(state, input)
    }
    fn dyn_reset(&mut self) {
        self.reset()
    }
    fn dyn_interrupt(&mut self) {
        self.interrupt()
    }
    #[cfg(feature = "describe")]
    fn dyn_describe(&self) -> crate::describe::Descriptor {
        self.describe_node()
    }
}

/// Policy for Parallel composite nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParallelPolicy {
    /// All children must succeed.
    RequireAll,
    /// First success wins.
    RequireOne,
    /// N children must succeed.
    RequireN(usize),
}

// ---- Built-in state-polymorphic leaf nodes ----

/// Leaf node that succeeds when `pred(&stimulus)` is `true` and fails otherwise.
///
/// State-polymorphic (`S` defaults to `()`), so it fits directly inside any
/// `Sequence<Stim, S>` or `Selector<Stim, S>` without `NodeMapState`.
pub struct Condition<F, S = ()> {
    pred: F,
    _state: PhantomData<fn() -> S>,
}

impl<F, S> fmt::Debug for Condition<F, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Condition").finish_non_exhaustive()
    }
}

impl<F, S> Condition<F, S> {
    /// Construct a `Condition` leaf node from a predicate closure.
    pub fn new(pred: F) -> Self {
        Condition {
            pred,
            _state: PhantomData,
        }
    }

    /// Consume this `Condition` and return the underlying predicate closure.
    pub(crate) fn into_predicate(self) -> F {
        self.pred
    }
}

/// Construct a state-polymorphic [`Condition`] leaf node from a predicate closure.
pub fn condition<F, S>(pred: F) -> Condition<F, S> {
    Condition::new(pred)
}

impl<Stim, F, S> Node<Stim> for Condition<F, S>
where
    F: FnMut(&Stim) -> bool,
    S: Default,
{
    type State = S;

    fn init(&self) -> S {
        S::default()
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        if (self.pred)(&input) {
            Outcome::Success(state)
        } else {
            Outcome::Failure(state)
        }
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Describe::describe(self)
            .with_diagnostic_input(core::any::type_name::<Stim>())
    }
}

/// Leaf node wrapping a state-transforming closure `FnMut(S, Stim) -> Outcome<S>`.
pub struct Action<F, S = ()> {
    f: F,
    _state: PhantomData<fn(S) -> S>,
}

impl<F, S> fmt::Debug for Action<F, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Action").finish_non_exhaustive()
    }
}

impl<F, S> Action<F, S> {
    /// Construct an `Action` leaf node from a step closure.
    pub fn new(f: F) -> Self {
        Action {
            f,
            _state: PhantomData,
        }
    }
}

/// Construct a state-polymorphic [`Action`] leaf node from a step closure.
pub fn action<F, S>(f: F) -> Action<F, S> {
    Action::new(f)
}

impl<Stim, F, S> Node<Stim> for Action<F, S>
where
    F: FnMut(S, Stim) -> Outcome<S>,
    S: Default,
{
    type State = S;

    fn init(&self) -> S {
        S::default()
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        (self.f)(state, input)
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Describe::describe(self)
            .with_diagnostic_input(core::any::type_name::<Stim>())
    }
}

/// State-polymorphic leaf node that always returns `Outcome::Success(state)`.
pub struct AlwaysSucceed<S = ()>(PhantomData<fn() -> S>);

impl<S> AlwaysSucceed<S> {
    /// Construct an `AlwaysSucceed` leaf node.
    #[must_use]
    pub fn new() -> Self {
        AlwaysSucceed(PhantomData)
    }
}

impl<S> Default for AlwaysSucceed<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S> Clone for AlwaysSucceed<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for AlwaysSucceed<S> {}

impl<S> fmt::Debug for AlwaysSucceed<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AlwaysSucceed")
    }
}

impl<Stim, S: Default> Node<Stim> for AlwaysSucceed<S> {
    type State = S;

    fn init(&self) -> S {
        S::default()
    }

    fn step(&mut self, state: S, _input: Stim) -> Outcome<S> {
        Outcome::Success(state)
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Describe::describe(self)
            .with_diagnostic_input(core::any::type_name::<Stim>())
    }
}

/// State-polymorphic leaf node that always returns `Outcome::Failure(state)`.
pub struct AlwaysFail<S = ()>(PhantomData<fn() -> S>);

impl<S> AlwaysFail<S> {
    /// Construct an `AlwaysFail` leaf node.
    #[must_use]
    pub fn new() -> Self {
        AlwaysFail(PhantomData)
    }
}

impl<S> Default for AlwaysFail<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S> Clone for AlwaysFail<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for AlwaysFail<S> {}

impl<S> fmt::Debug for AlwaysFail<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AlwaysFail")
    }
}

impl<Stim, S: Default> Node<Stim> for AlwaysFail<S> {
    type State = S;

    fn init(&self) -> S {
        S::default()
    }

    fn step(&mut self, state: S, _input: Stim) -> Outcome<S> {
        Outcome::Failure(state)
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Describe::describe(self)
            .with_diagnostic_input(core::any::type_name::<Stim>())
    }
}

/// State-polymorphic leaf node that returns `Outcome::Running` for `ticks` steps,
/// then `Outcome::Success` on the following step.
///
/// Resets its internal tick counter upon completing or when [`Node::reset`] is called.
/// A `ticks` value of `0` succeeds immediately on the first step.
pub struct Wait<S = ()> {
    ticks: usize,
    elapsed: usize,
    _state: PhantomData<fn() -> S>,
}

impl<S> Wait<S> {
    /// Construct a `Wait` leaf node that returns `Running` for `ticks` steps before succeeding.
    #[must_use]
    pub fn new(ticks: usize) -> Self {
        Wait {
            ticks,
            elapsed: 0,
            _state: PhantomData,
        }
    }

    /// Reset the elapsed tick counter back to `0`.
    pub fn reset(&mut self) {
        self.elapsed = 0;
    }
}

impl<S> fmt::Debug for Wait<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Wait")
            .field("ticks", &self.ticks)
            .field("elapsed", &self.elapsed)
            .finish()
    }
}

impl<Stim, S: Default> Node<Stim> for Wait<S> {
    type State = S;

    fn init(&self) -> S {
        S::default()
    }

    fn step(&mut self, state: S, _input: Stim) -> Outcome<S> {
        if self.elapsed < self.ticks {
            self.elapsed += 1;
            Outcome::Running(state)
        } else {
            self.elapsed = 0;
            Outcome::Success(state)
        }
    }

    fn reset(&mut self) {
        self.elapsed = 0;
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Describe::describe(self)
            .with_diagnostic_input(core::any::type_name::<Stim>())
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use core::any::type_name;

    use super::{Action, AlwaysFail, AlwaysSucceed, Condition, Wait};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<F, S> Describe for Condition<F, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Condition", NodeKind::Stateless)
                .with_diagnostic_state(type_name::<S>())
        }
    }

    impl<F, S> Describe for Action<F, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Action", NodeKind::Stateful).with_diagnostic_state(type_name::<S>())
        }
    }

    impl<S> Describe for AlwaysSucceed<S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AlwaysSucceed", NodeKind::Stateless)
                .with_diagnostic_state(type_name::<S>())
        }
    }

    impl<S> Describe for AlwaysFail<S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AlwaysFail", NodeKind::Stateless)
                .with_diagnostic_state(type_name::<S>())
        }
    }

    impl<S> Describe for Wait<S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Wait", NodeKind::Stateful).with_diagnostic_state(type_name::<S>())
        }
    }
}
