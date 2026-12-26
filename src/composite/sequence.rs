use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;

use crate::node::{DynNode, Node, Outcome};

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

impl<Stim, S> fmt::Debug for Sequence<Stim, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sequence")
            .field("children_len", &self.children.len())
            .field("current", &self.current)
            .finish()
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

impl<Stim, S> fmt::Debug for ReactiveSequence<Stim, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReactiveSequence")
            .field("children_len", &self.children.len())
            .field("running_child", &self.running_child)
            .finish()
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

#[cfg(feature = "describe")]
mod describe_impls {
    use core::any::type_name;

    use super::{ReactiveSequence, Sequence};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<Stim, S> Describe for Sequence<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Sequence", NodeKind::Composite)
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
}
