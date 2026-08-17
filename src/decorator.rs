//! Decorator nodes: `Inverter`, `Repeat`, `NodeMapState`.
use std::marker::PhantomData;

use crate::node::{Node, Outcome};

/// Inverts `Success` ↔ `Failure`; passes `Running` and `Interrupted` through unchanged.
pub struct Inverter<N>(pub N);

impl<N> Inverter<N> {
    /// Wrap `inner`, inverting its `Success`/`Failure` outcomes.
    pub fn new(inner: N) -> Self {
        Inverter(inner)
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
}

/// Re-runs inner node up to `max` times (None = infinite). Returns `Success` after N completions.
/// Returns `Failure` immediately if inner fails.
pub struct Repeat<N> {
    /// The inner node re-ticked each loop iteration.
    pub inner: N,
    /// Maximum repetitions before force-success. `None` = repeat until inner fails.
    pub max: Option<usize>,
    count: usize,
}

impl<N> Repeat<N> {
    /// Wrap `inner`. Pass `None` for `max` to repeat indefinitely until `Failure`.
    pub fn new(inner: N, max: Option<usize>) -> Self {
        Repeat {
            inner,
            max,
            count: 0,
        }
    }
}

impl<Stim, N: Node<Stim>> Node<Stim> for Repeat<N> {
    type State = N::State;

    fn init(&self) -> N::State {
        self.inner.init()
    }

    fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        match self.inner.step(state, input) {
            Outcome::Success(s) => {
                self.count += 1;
                if self.max.map_or(false, |m| self.count >= m) {
                    self.count = 0;
                    self.inner.reset();
                    Outcome::Success(s)
                } else {
                    self.inner.reset();
                    Outcome::Running(s)
                }
            }
            Outcome::Failure(s) => {
                self.count = 0;
                self.inner.reset();
                Outcome::Failure(s)
            }
            r => r,
        }
    }

    fn reset(&mut self) {
        self.count = 0;
        self.inner.reset();
    }

    fn interrupt(&mut self) {
        self.inner.interrupt();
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

impl<N, S, ToInner, FromInner> NodeMapState<N, S, ToInner, FromInner> {
    /// Wrap `inner` with `to_inner` (outer→inner state) and `from_inner` (inner→outer state).
    pub fn new(inner: N, to_inner: ToInner, from_inner: FromInner) -> Self {
        NodeMapState {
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
}
