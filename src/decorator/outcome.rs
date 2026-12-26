use crate::node::{Node, Outcome};

/// Inverts `Success` ↔ `Failure`; passes `Running` and `Interrupted` through unchanged.
#[derive(Debug, Clone)]
pub struct Inverter<N>(pub N);

impl<N> Inverter<N> {
    /// Wrap `inner`, inverting its `Success`/`Failure` outcomes.
    pub fn new(inner: N) -> Self {
        Self(inner)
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

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("Inverter", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.0.describe_node()])
    }
}

/// Maps `Failure` → `Success`; preserves `Success`, `Running`, and `Interrupted`.
#[derive(Debug, Clone)]
pub struct ForceSuccess<N>(pub N);

impl<N> ForceSuccess<N> {
    /// Wrap `inner`, turning any `Failure` outcome into `Success`.
    pub fn new(inner: N) -> Self {
        Self(inner)
    }
}

impl<Stim, N: Node<Stim>> Node<Stim> for ForceSuccess<N> {
    type State = N::State;

    fn init(&self) -> N::State {
        self.0.init()
    }

    fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        match self.0.step(state, input) {
            Outcome::Failure(s) => Outcome::Success(s),
            other => other,
        }
    }

    fn reset(&mut self) {
        self.0.reset();
    }

    fn interrupt(&mut self) {
        self.0.interrupt();
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("ForceSuccess", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.0.describe_node()])
    }
}

/// Maps `Success` → `Failure`; preserves `Failure`, `Running`, and `Interrupted`.
#[derive(Debug, Clone)]
pub struct ForceFailure<N>(pub N);

impl<N> ForceFailure<N> {
    /// Wrap `inner`, turning any `Success` outcome into `Failure`.
    pub fn new(inner: N) -> Self {
        Self(inner)
    }
}

impl<Stim, N: Node<Stim>> Node<Stim> for ForceFailure<N> {
    type State = N::State;

    fn init(&self) -> N::State {
        self.0.init()
    }

    fn step(&mut self, state: N::State, input: Stim) -> Outcome<N::State> {
        match self.0.step(state, input) {
            Outcome::Success(s) => Outcome::Failure(s),
            other => other,
        }
    }

    fn reset(&mut self) {
        self.0.reset();
    }

    fn interrupt(&mut self) {
        self.0.interrupt();
    }

    #[cfg(feature = "describe")]
    fn describe_node(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("ForceFailure", crate::describe::NodeKind::Decorator)
            .with_children(alloc::vec![self.0.describe_node()])
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;

    use super::{ForceFailure, ForceSuccess, Inverter};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<N: Describe> Describe for Inverter<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Inverter", NodeKind::Decorator).with_children(vec![self.0.describe()])
        }
    }

    impl<N: Describe> Describe for ForceSuccess<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("ForceSuccess", NodeKind::Decorator)
                .with_children(vec![self.0.describe()])
        }
    }

    impl<N: Describe> Describe for ForceFailure<N> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("ForceFailure", NodeKind::Decorator)
                .with_children(vec![self.0.describe()])
        }
    }
}
