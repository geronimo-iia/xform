use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;

use crate::async_node::{AsyncNode, DynAsyncNode};
use crate::node::Outcome;

/// Async Sequence: await children left-to-right; abort on first `Failure`.
pub struct AsyncSequence<Stim: Send, S: Send> {
    children: Vec<Box<dyn DynAsyncNode<Stim, S>>>,
    current: usize,
}

impl<Stim: Send, S: Send> AsyncSequence<Stim, S> {
    /// Construct an `AsyncSequence` from a list of children.
    pub fn new(children: Vec<Box<dyn DynAsyncNode<Stim, S>>>) -> Self {
        AsyncSequence {
            children,
            current: 0,
        }
    }
}

impl<Stim: Send, S: Send> fmt::Debug for AsyncSequence<Stim, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncSequence")
            .field("children_len", &self.children.len())
            .field("current", &self.current)
            .finish()
    }
}

impl<Stim, S> AsyncNode<Stim> for AsyncSequence<Stim, S>
where
    Stim: Send + Clone,
    S: Send + Default,
{
    type State = S;

    async fn init(&self) -> S {
        S::default()
    }

    async fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        let mut s = state;
        while self.current < self.children.len() {
            match self.children[self.current]
                .dyn_async_step(s, input.clone())
                .await
            {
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
                        child.dyn_async_reset().await;
                    }
                    return Outcome::Interrupted(s2);
                }
            }
        }
        self.current = 0;
        Outcome::Success(s)
    }

    async fn reset(&mut self) {
        self.current = 0;
        for child in &mut self.children {
            child.dyn_async_reset().await;
        }
    }

    async fn interrupt(&mut self) {
        for child in &mut self.children {
            child.dyn_async_interrupt().await;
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

    use super::AsyncSequence;
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<Stim: Send, S: Send> Describe for AsyncSequence<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncSequence", NodeKind::Composite)
                .with_diagnostic_input(type_name::<Stim>())
                .with_diagnostic_state(type_name::<S>())
                .with_children(
                    self.children
                        .iter()
                        .map(|c| c.dyn_async_describe())
                        .collect(),
                )
        }
    }
}
