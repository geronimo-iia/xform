use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;

use crate::error::XformError;
use crate::node::{DynNode, Node, Outcome, ParallelPolicy};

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

    /// Fallibly construct a `Parallel` node, validating that `children` is non-empty and
    /// that `ParallelPolicy::RequireN(k)` does not exceed `children.len()`.
    ///
    /// # Errors
    ///
    /// - Returns [`XformError::EmptyComposite`] if `children` is empty.
    /// - Returns [`XformError::InvalidThreshold`] if `policy` is `ParallelPolicy::RequireN(k)`
    ///   with `k > children.len()`.
    pub fn try_new(
        children: Vec<Box<dyn DynNode<Stim, S>>>,
        policy: ParallelPolicy,
    ) -> Result<Self, XformError> {
        if children.is_empty() {
            return Err(XformError::EmptyComposite);
        }
        if let ParallelPolicy::RequireN(required) = policy
            && required > children.len()
        {
            return Err(XformError::InvalidThreshold {
                required,
                total: children.len(),
            });
        }
        Ok(Parallel { children, policy })
    }
}

impl<Stim, S> fmt::Debug for Parallel<Stim, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Parallel")
            .field("children_len", &self.children.len())
            .field("policy", &self.policy)
            .finish()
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

    use super::Parallel;
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<Stim, S> Describe for Parallel<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Parallel", NodeKind::Composite)
                .with_diagnostic_input(type_name::<Stim>())
                .with_diagnostic_state(type_name::<Vec<S>>())
                .with_children(self.children.iter().map(|c| c.dyn_describe()).collect())
        }
    }
}
