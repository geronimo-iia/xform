use core::fmt;
use core::marker::PhantomData;

use crate::node::{Node, Outcome};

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

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;
    use core::any::type_name;

    use super::{Guard, IfThenElse, NodeMapState};
    use crate::describe::{Describe, Descriptor, NodeKind};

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
}
