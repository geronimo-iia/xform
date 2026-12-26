use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;

use crate::node::{DynNode, Node, Outcome};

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

impl<Stim, S> fmt::Debug for Selector<Stim, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Selector")
            .field("children_len", &self.children.len())
            .field("current", &self.current)
            .finish()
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

impl<Stim, S> fmt::Debug for ReactiveSelector<Stim, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReactiveSelector")
            .field("children_len", &self.children.len())
            .field("running_child", &self.running_child)
            .finish()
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

#[cfg(feature = "describe")]
mod describe_impls {
    use core::any::type_name;

    use super::{ReactiveSelector, Selector};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<Stim, S> Describe for Selector<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Selector", NodeKind::Composite)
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
}
