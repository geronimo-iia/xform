//! Cross-paradigm unification bridges: `BtReducer`, `BtDrivePolicy`, `BtReactive`,
//! `Filter::into_condition` / `Condition::into_filter`, and `UnitStep`.

use core::fmt;
use core::marker::PhantomData;

use crate::node::{Condition, Node, Outcome};
use crate::reactive::{Reaction, ReactiveStep};
use crate::reducer::{Reducer, Step};
use crate::transducer::{Filter, Transducer};
use crate::unit_result::UnitResult;

// ---- BtReducer & BtDrivePolicy ----

/// Controls how [`BtReducer`] (and [`BtReactive`]) reacts when the wrapped behavior tree
/// returns a terminal outcome (`Success`, `Failure`, or `Interrupted`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BtDrivePolicy {
    /// Reset the node on any terminal outcome (`Success`, `Failure`, or `Interrupted`) and
    /// continue processing subsequent stream inputs.
    Continuous,
    /// Stop reduction (`Step::Done` / `Reaction::Done`) on the first terminal outcome
    /// (`Success`, `Failure`, or `Interrupted`).
    UntilTerminal,
}

/// Adapts any behavior tree [`Node<A>`] into a [`Reducer<A>`].
///
/// Fuses transducers and drivers directly into behavior trees with zero per-item glue:
/// `Map(f).then(Filter(p)).apply(BtReducer::continuous(tree))`.
#[derive(Debug, Clone)]
pub struct BtReducer<N> {
    /// Wrapped behavior tree node.
    pub node: N,
    /// Policy applied when the wrapped node returns a terminal outcome.
    pub policy: BtDrivePolicy,
}

impl<N> BtReducer<N> {
    /// Construct a `BtReducer` with an explicit [`BtDrivePolicy`].
    pub fn new(node: N, policy: BtDrivePolicy) -> Self {
        Self { node, policy }
    }

    /// Construct a `BtReducer` using [`BtDrivePolicy::Continuous`].
    pub fn continuous(node: N) -> Self {
        Self::new(node, BtDrivePolicy::Continuous)
    }

    /// Construct a `BtReducer` using [`BtDrivePolicy::UntilTerminal`].
    pub fn until_terminal(node: N) -> Self {
        Self::new(node, BtDrivePolicy::UntilTerminal)
    }

    /// Consume the adapter and return the wrapped node.
    pub fn into_inner(self) -> N {
        self.node
    }
}

impl<A, N: Node<A>> Reducer<A> for BtReducer<N> {
    type Result = N::State;

    fn init(&self) -> N::State {
        self.node.init()
    }

    fn step(&mut self, acc: N::State, input: A) -> Step<N::State> {
        match self.node.step(acc, input) {
            Outcome::Running(s) => Step::Continue(s),
            Outcome::Success(s) | Outcome::Failure(s) | Outcome::Interrupted(s) => {
                match self.policy {
                    BtDrivePolicy::Continuous => {
                        self.node.reset();
                        Step::Continue(s)
                    }
                    BtDrivePolicy::UntilTerminal => Step::Done(s),
                }
            }
        }
    }

    fn complete(&mut self, acc: N::State) -> N::State {
        acc
    }
}

// ---- BtReactive ----

/// Adapts a behavior tree [`Node<A>`] into a [`ReactiveStep<A, E>`].
///
/// On `Outcome::Failure(s)`, calls `on_failure(&s)`:
/// - If `Some(err)` is returned, emits `Reaction::Error(s, err)`.
/// - If `None` is returned, applies `policy` (`Continuous` resets and continues;
///   `UntilTerminal` emits `Reaction::Done(s)`).
pub struct BtReactive<N, F> {
    /// Wrapped behavior tree node.
    pub node: N,
    /// Policy applied on `Success`, `Interrupted`, and non-error `Failure` outcomes.
    pub policy: BtDrivePolicy,
    /// Maps a failed state to an optional reactive error `E`.
    pub on_failure: F,
}

impl<N: fmt::Debug, F> fmt::Debug for BtReactive<N, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BtReactive")
            .field("node", &self.node)
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl<N, F> BtReactive<N, F> {
    /// Construct a `BtReactive` adapter with [`BtDrivePolicy::Continuous`].
    pub fn new(node: N, on_failure: F) -> Self {
        Self::with_policy(node, BtDrivePolicy::Continuous, on_failure)
    }

    /// Construct a `BtReactive` adapter with an explicit [`BtDrivePolicy`].
    pub fn with_policy(node: N, policy: BtDrivePolicy, on_failure: F) -> Self {
        Self {
            node,
            policy,
            on_failure,
        }
    }

    /// Construct a `BtReactive` adapter with [`BtDrivePolicy::Continuous`].
    pub fn continuous(node: N, on_failure: F) -> Self {
        Self::with_policy(node, BtDrivePolicy::Continuous, on_failure)
    }

    /// Construct a `BtReactive` adapter with [`BtDrivePolicy::UntilTerminal`].
    pub fn until_terminal(node: N, on_failure: F) -> Self {
        Self::with_policy(node, BtDrivePolicy::UntilTerminal, on_failure)
    }

    /// Consume the adapter and return the wrapped node.
    pub fn into_inner(self) -> N {
        self.node
    }
}

impl<A, E, N, F> ReactiveStep<A, E> for BtReactive<N, F>
where
    N: Node<A>,
    F: FnMut(&N::State) -> Option<E>,
{
    type State = N::State;

    fn init(&self) -> N::State {
        self.node.init()
    }

    fn step(&mut self, state: N::State, input: A) -> Reaction<N::State, E> {
        match self.node.step(state, input) {
            Outcome::Running(s) => Reaction::Continue(s),
            Outcome::Failure(s) => {
                if let Some(err) = (self.on_failure)(&s) {
                    Reaction::Error(s, err)
                } else {
                    match self.policy {
                        BtDrivePolicy::Continuous => {
                            self.node.reset();
                            Reaction::Continue(s)
                        }
                        BtDrivePolicy::UntilTerminal => Reaction::Done(s),
                    }
                }
            }
            Outcome::Success(s) | Outcome::Interrupted(s) => match self.policy {
                BtDrivePolicy::Continuous => {
                    self.node.reset();
                    Reaction::Continue(s)
                }
                BtDrivePolicy::UntilTerminal => Reaction::Done(s),
            },
        }
    }

    fn complete(&mut self, state: N::State) -> N::State {
        state
    }

    fn on_error(&mut self, state: N::State, _err: E) -> N::State {
        self.node.reset();
        state
    }
}

// ---- Filter <-> Condition ----

impl<F> Filter<F> {
    /// Convert this [`Filter`] transducer into a state-polymorphic [`Condition`] behavior
    /// tree leaf node reusing the exact same predicate closure.
    pub fn into_condition<S>(self) -> Condition<F, S> {
        Condition::new(self.0)
    }
}

impl<F, S> Condition<F, S> {
    /// Convert this [`Condition`] behavior tree leaf node into a [`Filter`] transducer
    /// reusing the exact same predicate closure.
    pub fn into_filter(self) -> Filter<F> {
        Filter(self.into_predicate())
    }
}

// ---- UnitStep ----

/// Lifts a stateful closure returning [`UnitResult<S, O, E>`] into all three `xform` protocols:
///
/// - [`Transducer<O, I>`] — `Emit` feeds 1 item downstream, `FlatEmit` feeds N items,
///   `Silent`/`Yield` continue without emitting, `Done(s, opt)` optionally emits then stops,
///   and `Fail` stops with `Step::Done`.
/// - [`Node<I>`] (`State = S`) — `Emit`/`FlatEmit`/`Done` → `Outcome::Success(s)`,
///   `Silent`/`Yield` → `Outcome::Running(s)`, `Fail` → `Outcome::Failure(s)`.
/// - [`ReactiveStep<I, E>`] (`State = S`) — `Emit`/`FlatEmit`/`Silent`/`Yield` →
///   `Reaction::Continue(s)`, `Done` → `Reaction::Done(s)`, `Fail(s, e)` → `Reaction::Error(s, e)`.
pub struct UnitStep<S, F, Init> {
    /// Produces the initial state `S`.
    pub init_fn: Init,
    /// Stateful transition function `(S, I) -> UnitResult<S, O, E>`.
    pub step_fn: F,
    _state: PhantomData<fn() -> S>,
}

impl<S, F, Init> fmt::Debug for UnitStep<S, F, Init> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnitStep").finish_non_exhaustive()
    }
}

impl<S, F, Init> UnitStep<S, F, Init> {
    /// Construct a `UnitStep` from an initializer closure and a `UnitResult`-returning step closure.
    pub fn new(init_fn: Init, step_fn: F) -> Self
    where
        Init: Fn() -> S,
    {
        Self {
            init_fn,
            step_fn,
            _state: PhantomData,
        }
    }
}

impl<S: Default, F> UnitStep<S, F, fn() -> S> {
    /// Construct a `UnitStep` whose initial state is `S::default()`.
    pub fn with_default(step_fn: F) -> Self {
        Self {
            init_fn: S::default,
            step_fn,
            _state: PhantomData,
        }
    }
}

#[doc(hidden)]
pub struct UnitStepReducer<S, F, R> {
    state: Option<S>,
    step_fn: F,
    inner: R,
}

impl<I, O, E, S, F, R> Reducer<I> for UnitStepReducer<S, F, R>
where
    F: FnMut(S, I) -> UnitResult<S, O, E>,
    R: Reducer<O>,
{
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: I) -> Step<R::Result> {
        let prev = self.state.take().expect("UnitStepReducer state missing");
        match (self.step_fn)(prev, input) {
            UnitResult::Emit(next_s, out) => {
                self.state = Some(next_s);
                self.inner.step(acc, out)
            }
            UnitResult::FlatEmit(next_s, items) => {
                self.state = Some(next_s);
                let mut current = acc;
                for item in items {
                    match self.inner.step(current, item) {
                        Step::Continue(a) => current = a,
                        Step::Done(a) => return Step::Done(a),
                    }
                }
                Step::Continue(current)
            }
            UnitResult::Silent(next_s) | UnitResult::Yield(next_s, _) => {
                self.state = Some(next_s);
                Step::Continue(acc)
            }
            UnitResult::Done(next_s, maybe_out) => {
                self.state = Some(next_s);
                let final_acc = match maybe_out {
                    Some(out) => self.inner.step(acc, out).into_inner(),
                    None => acc,
                };
                Step::Done(final_acc)
            }
            UnitResult::Fail(next_s, _err) => {
                self.state = Some(next_s);
                Step::Done(acc)
            }
        }
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<I, O, E, S, F, Init> Transducer<O, I> for UnitStep<S, F, Init>
where
    Init: Fn() -> S,
    F: FnMut(S, I) -> UnitResult<S, O, E>,
{
    type Reducer<R: Reducer<O>> = UnitStepReducer<S, F, R>;

    fn apply<R: Reducer<O>>(self, inner: R) -> Self::Reducer<R> {
        UnitStepReducer {
            state: Some((self.init_fn)()),
            step_fn: self.step_fn,
            inner,
        }
    }
}

impl<I, O, E, S, F, Init> Node<I> for UnitStep<S, F, Init>
where
    Init: Fn() -> S,
    F: FnMut(S, I) -> UnitResult<S, O, E>,
{
    type State = S;

    fn init(&self) -> S {
        (self.init_fn)()
    }

    fn step(&mut self, state: S, input: I) -> Outcome<S> {
        match (self.step_fn)(state, input) {
            UnitResult::Emit(s, _) | UnitResult::FlatEmit(s, _) | UnitResult::Done(s, _) => {
                Outcome::Success(s)
            }
            UnitResult::Silent(s) | UnitResult::Yield(s, _) => Outcome::Running(s),
            UnitResult::Fail(s, _) => Outcome::Failure(s),
        }
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Describe::describe(self).with_diagnostic_input(core::any::type_name::<I>())
    }
}

impl<I, O, E, S, F, Init> ReactiveStep<I, E> for UnitStep<S, F, Init>
where
    Init: Fn() -> S,
    F: FnMut(S, I) -> UnitResult<S, O, E>,
{
    type State = S;

    fn init(&self) -> S {
        (self.init_fn)()
    }

    fn step(&mut self, state: S, input: I) -> Reaction<S, E> {
        match (self.step_fn)(state, input) {
            UnitResult::Emit(s, _)
            | UnitResult::FlatEmit(s, _)
            | UnitResult::Silent(s)
            | UnitResult::Yield(s, _) => Reaction::Continue(s),
            UnitResult::Done(s, _) => Reaction::Done(s),
            UnitResult::Fail(s, e) => Reaction::Error(s, e),
        }
    }

    fn complete(&mut self, state: S) -> S {
        state
    }

    fn on_error(&mut self, state: S, _err: E) -> S {
        state
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;
    use core::any::type_name;

    use super::{BtReactive, BtReducer, UnitStep, UnitStepReducer};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<N: Describe> Describe for BtReducer<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("BtReducer", NodeKind::Decorator)
                .with_children(vec![self.node.describe()])
        }
    }

    impl<N: Describe, F> Describe for BtReactive<N, F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("BtReactive", NodeKind::Decorator)
                .with_children(vec![self.node.describe()])
        }
    }

    impl<S, F, Init> Describe for UnitStep<S, F, Init> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("UnitStep", NodeKind::Stateful).with_diagnostic_state(type_name::<S>())
        }
    }

    impl<S, F, R: Describe> Describe for UnitStepReducer<S, F, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("UnitStep", NodeKind::Stateful)
                .with_diagnostic_state(type_name::<S>())
                .with_children(vec![self.inner.describe()])
        }
    }
}
