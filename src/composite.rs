//! Composite BT nodes: `Sequence`, `Selector`, `ReactiveSequence`, `ReactiveSelector`, `Parallel`.
use alloc::boxed::Box;
use alloc::vec::Vec;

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

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Describe::describe(self)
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

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Describe::describe(self)
    }
}

/// Reactive sequence node: re-ticks children from index `0` on **every** tick.
///
/// Unlike [`Sequence`] (which resumes at `self.current`), `ReactiveSequence` continuously
/// re-evaluates earlier guards on every tick:
/// - If child `idx` returns `Success`, evaluation advances to `idx + 1`.
/// - If child `idx` returns `Running` while a later child `prev > idx` was previously `Running`,
///   `ReactiveSequence` calls `dyn_interrupt()` and `dyn_reset()` on `children[prev]`.
/// - If child `idx` returns `Failure` while a different child `prev != idx` was previously
///   `Running`, `ReactiveSequence` calls `dyn_interrupt()` and `dyn_reset()` on `children[prev]`
///   before returning `Failure`.
pub struct ReactiveSequence<Stim, S> {
    children: Vec<Box<dyn DynNode<Stim, S>>>,
    running_child: Option<usize>,
}

impl<Stim, S> ReactiveSequence<Stim, S> {
    /// Construct a `ReactiveSequence` from a list of children re-evaluated from index `0` each tick.
    #[must_use]
    pub fn new(children: Vec<Box<dyn DynNode<Stim, S>>>) -> Self {
        Self {
            children,
            running_child: None,
        }
    }
}

impl<Stim: Clone, S: Default> Node<Stim> for ReactiveSequence<Stim, S> {
    type State = S;

    fn init(&self) -> S {
        S::default()
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        let mut s = state;
        for idx in 0..self.children.len() {
            match self.children[idx].dyn_step(s, input.clone()) {
                Outcome::Success(s2) => {
                    s = s2;
                }
                Outcome::Running(s2) => {
                    if let Some(prev) = self.running_child
                        && prev > idx
                    {
                        self.children[prev].dyn_interrupt();
                        self.children[prev].dyn_reset();
                    }
                    self.running_child = Some(idx);
                    return Outcome::Running(s2);
                }
                Outcome::Failure(s2) => {
                    if let Some(prev) = self.running_child
                        && prev != idx
                    {
                        self.children[prev].dyn_interrupt();
                        self.children[prev].dyn_reset();
                    }
                    self.running_child = None;
                    return Outcome::Failure(s2);
                }
                Outcome::Interrupted(s2) => {
                    if let Some(prev) = self.running_child
                        && prev != idx
                    {
                        self.children[prev].dyn_interrupt();
                    }
                    self.running_child = None;
                    for child in &mut self.children {
                        child.dyn_reset();
                    }
                    return Outcome::Interrupted(s2);
                }
            }
        }
        self.running_child = None;
        Outcome::Success(s)
    }

    fn reset(&mut self) {
        self.running_child = None;
        for child in &mut self.children {
            child.dyn_reset();
        }
    }

    fn interrupt(&mut self) {
        for child in &mut self.children {
            child.dyn_interrupt();
        }
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Describe::describe(self)
    }
}

/// Reactive selector node: re-ticks higher-priority children from index `0` on **every** tick.
///
/// Unlike [`Selector`] (which resumes at `self.current`), `ReactiveSelector` continuously
/// re-evaluates higher-priority branches on every tick:
/// - If child `idx` returns `Failure`, evaluation advances to `idx + 1`.
/// - If child `idx` returns `Running` while a lower-priority child `prev > idx` was previously
///   `Running`, `ReactiveSelector` calls `dyn_interrupt()` and `dyn_reset()` on `children[prev]`.
/// - If child `idx` returns `Success` while a different child `prev != idx` was previously
///   `Running`, `ReactiveSelector` calls `dyn_interrupt()` and `dyn_reset()` on `children[prev]`
///   before returning `Success`.
pub struct ReactiveSelector<Stim, S> {
    children: Vec<Box<dyn DynNode<Stim, S>>>,
    running_child: Option<usize>,
}

impl<Stim, S> ReactiveSelector<Stim, S> {
    /// Construct a `ReactiveSelector` from a list of priority-ordered children.
    #[must_use]
    pub fn new(children: Vec<Box<dyn DynNode<Stim, S>>>) -> Self {
        Self {
            children,
            running_child: None,
        }
    }
}

impl<Stim: Clone, S: Default> Node<Stim> for ReactiveSelector<Stim, S> {
    type State = S;

    fn init(&self) -> S {
        S::default()
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        let mut s = state;
        for idx in 0..self.children.len() {
            match self.children[idx].dyn_step(s, input.clone()) {
                Outcome::Failure(s2) => {
                    s = s2;
                }
                Outcome::Running(s2) => {
                    if let Some(prev) = self.running_child
                        && prev > idx
                    {
                        self.children[prev].dyn_interrupt();
                        self.children[prev].dyn_reset();
                    }
                    self.running_child = Some(idx);
                    return Outcome::Running(s2);
                }
                Outcome::Success(s2) => {
                    if let Some(prev) = self.running_child
                        && prev != idx
                    {
                        self.children[prev].dyn_interrupt();
                        self.children[prev].dyn_reset();
                    }
                    self.running_child = None;
                    return Outcome::Success(s2);
                }
                Outcome::Interrupted(s2) => {
                    if let Some(prev) = self.running_child
                        && prev != idx
                    {
                        self.children[prev].dyn_interrupt();
                    }
                    self.running_child = None;
                    for child in &mut self.children {
                        child.dyn_reset();
                    }
                    return Outcome::Interrupted(s2);
                }
            }
        }
        self.running_child = None;
        Outcome::Failure(s)
    }

    fn reset(&mut self) {
        self.running_child = None;
        for child in &mut self.children {
            child.dyn_reset();
        }
    }

    fn interrupt(&mut self) {
        for child in &mut self.children {
            child.dyn_interrupt();
        }
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Describe::describe(self)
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

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Describe::describe(self)
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec::Vec;
    use core::any::type_name;

    use super::{Parallel, ReactiveSelector, ReactiveSequence, Selector, Sequence};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<Stim, S> Describe for Sequence<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Sequence", NodeKind::Composite)
                .with_diagnostic_input(type_name::<Stim>())
                .with_diagnostic_state(type_name::<S>())
                .with_children(self.children.iter().map(|c| c.dyn_describe()).collect())
        }
    }

    impl<Stim, S> Describe for Selector<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Selector", NodeKind::Composite)
                .with_diagnostic_input(type_name::<Stim>())
                .with_diagnostic_state(type_name::<S>())
                .with_children(self.children.iter().map(|c| c.dyn_describe()).collect())
        }
    }

    impl<Stim, S> Describe for ReactiveSequence<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("ReactiveSequence", NodeKind::Composite)
                .with_diagnostic_input(type_name::<Stim>())
                .with_diagnostic_state(type_name::<S>())
                .with_children(self.children.iter().map(|c| c.dyn_describe()).collect())
        }
    }

    impl<Stim, S> Describe for ReactiveSelector<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("ReactiveSelector", NodeKind::Composite)
                .with_diagnostic_input(type_name::<Stim>())
                .with_diagnostic_state(type_name::<S>())
                .with_children(self.children.iter().map(|c| c.dyn_describe()).collect())
        }
    }

    impl<Stim, S> Describe for Parallel<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Parallel", NodeKind::Composite)
                .with_diagnostic_input(type_name::<Stim>())
                .with_diagnostic_state(type_name::<Vec<S>>())
                .with_children(self.children.iter().map(|c| c.dyn_describe()).collect())
        }
    }
}
