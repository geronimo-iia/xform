//! `Node` trait, `Outcome`, `ParallelPolicy`, and `DynNode` companion.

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
}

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
