//! Composite BT nodes: `Sequence`, `Selector`, `Parallel`.
use crate::node::{DynNode, Node, Outcome, ParallelPolicy};

/// Sequence node: tick children left-to-right; abort on first `Failure`.
///
/// - All children must `Success` for the Sequence to `Success`.
/// - First `Failure` propagates immediately; remaining children are skipped.
/// - `Running` suspends until the next tick; resumes from the same child.
///
/// Analogous to `and_then` chain: each child runs only if the previous succeeded.
pub struct Sequence<Stim, S> {
    children: Vec<Box<dyn DynNode<Stim, S>>>,
    current: usize,
}

impl<Stim, S> Sequence<Stim, S> {
    /// Construct a `Sequence` from a list of children; ticked left-to-right each step.
    pub fn new(children: Vec<Box<dyn DynNode<Stim, S>>>) -> Self {
        Sequence {
            children,
            current: 0,
        }
    }
}

impl<Stim: Clone, S: Default> Node<Stim> for Sequence<Stim, S> {
    type State = S;

    fn init(&self) -> S {
        S::default()
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        let mut s = state;
        while self.current < self.children.len() {
            match self.children[self.current].dyn_step(s, input.clone()) {
                Outcome::Running(s2) => return Outcome::Running(s2),
                Outcome::Success(s2) => {
                    s = s2;
                    self.current += 1;
                }
                Outcome::Failure(s2) => {
                    self.current = 0;
                    return Outcome::Failure(s2);
                }
                Outcome::Interrupted(s2) => {
                    self.current = 0;
                    for child in &mut self.children {
                        child.dyn_reset();
                    }
                    return Outcome::Interrupted(s2);
                }
            }
        }
        self.current = 0;
        Outcome::Success(s)
    }

    fn reset(&mut self) {
        self.current = 0;
        for child in &mut self.children {
            child.dyn_reset();
        }
    }

    fn interrupt(&mut self) {
        for child in &mut self.children {
            child.dyn_interrupt();
        }
    }
}

/// Selector node: tick children left-to-right; stop on first `Success`.
///
/// - First child to `Success` wins; remaining children are skipped.
/// - If all children `Fail`, the Selector `Fails`.
/// - `Running` suspends until the next tick; resumes from the same child.
///
/// Analogous to `or_else` chain: each child is tried only if the previous failed.
pub struct Selector<Stim, S> {
    children: Vec<Box<dyn DynNode<Stim, S>>>,
    current: usize,
}

impl<Stim, S> Selector<Stim, S> {
    /// Construct a `Selector` from a list of children; the first to succeed wins.
    pub fn new(children: Vec<Box<dyn DynNode<Stim, S>>>) -> Self {
        Selector {
            children,
            current: 0,
        }
    }
}

impl<Stim: Clone, S: Default> Node<Stim> for Selector<Stim, S> {
    type State = S;

    fn init(&self) -> S {
        S::default()
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        let mut s = state;
        while self.current < self.children.len() {
            match self.children[self.current].dyn_step(s, input.clone()) {
                Outcome::Running(s2) => return Outcome::Running(s2),
                Outcome::Success(s2) => {
                    self.current = 0;
                    return Outcome::Success(s2);
                }
                Outcome::Failure(s2) => {
                    s = s2;
                    self.current += 1;
                }
                Outcome::Interrupted(s2) => {
                    self.current = 0;
                    for child in &mut self.children {
                        child.dyn_reset();
                    }
                    return Outcome::Interrupted(s2);
                }
            }
        }
        self.current = 0;
        Outcome::Failure(s)
    }

    fn reset(&mut self) {
        self.current = 0;
        for child in &mut self.children {
            child.dyn_reset();
        }
    }

    fn interrupt(&mut self) {
        for child in &mut self.children {
            child.dyn_interrupt();
        }
    }
}

/// Parallel node: tick ALL children with the same input; merge outcomes by policy.
///
/// Each child owns its own state slot (`State = Vec<S>`).
/// The outcome is determined by `ParallelPolicy` applied to success/failure counts.
pub struct Parallel<Stim, S> {
    children: Vec<Box<dyn DynNode<Stim, S>>>,
    policy: ParallelPolicy,
}

impl<Stim, S> Parallel<Stim, S> {
    /// Construct a `Parallel` node; `policy` controls how child outcomes are merged.
    pub fn new(children: Vec<Box<dyn DynNode<Stim, S>>>, policy: ParallelPolicy) -> Self {
        Parallel { children, policy }
    }
}

impl<Stim: Clone, S> Node<Stim> for Parallel<Stim, S> {
    type State = Vec<S>;

    fn init(&self) -> Vec<S> {
        self.children.iter().map(|c| c.dyn_init()).collect()
    }

    fn step(&mut self, states: Vec<S>, input: Stim) -> Outcome<Vec<S>> {
        let n = self.children.len();
        assert_eq!(
            states.len(),
            n,
            "Parallel::step: states length ({}) does not match children length ({n})",
            states.len()
        );
        let outcomes: Vec<Outcome<S>> = states
            .into_iter()
            .zip(self.children.iter_mut())
            .map(|(s, child)| child.dyn_step(s, input.clone()))
            .collect();

        let interrupted = outcomes.iter().any(Outcome::is_interrupted);
        let successes = outcomes.iter().filter(|o| o.is_success()).count();
        let failures = outcomes.iter().filter(|o| o.is_failure()).count();
        let new_states: Vec<S> = outcomes.into_iter().map(Outcome::take_state).collect();

        if interrupted {
            for child in &mut self.children {
                child.dyn_reset();
            }
            return Outcome::Interrupted(new_states);
        }

        match self.policy {
            ParallelPolicy::RequireAll => {
                if failures > 0 {
                    Outcome::Failure(new_states)
                } else if successes == n {
                    Outcome::Success(new_states)
                } else {
                    Outcome::Running(new_states)
                }
            }
            ParallelPolicy::RequireOne => {
                if successes > 0 {
                    Outcome::Success(new_states)
                } else if failures == n {
                    Outcome::Failure(new_states)
                } else {
                    Outcome::Running(new_states)
                }
            }
            ParallelPolicy::RequireN(k) => {
                if k == 0 {
                    Outcome::Success(new_states)
                } else if k > n || failures > n - k {
                    Outcome::Failure(new_states)
                } else if successes >= k {
                    Outcome::Success(new_states)
                } else {
                    Outcome::Running(new_states)
                }
            }
        }
    }

    fn reset(&mut self) {
        for child in &mut self.children {
            child.dyn_reset();
        }
    }

    fn interrupt(&mut self) {
        for child in &mut self.children {
            child.dyn_interrupt();
        }
    }
}
