use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use core::fmt;

use crate::node::{DynNode, Node, Outcome};

#[derive(Debug, Clone, PartialEq, Eq)]
enum ActiveBranch<K> {
    Case(K),
    Default,
}

/// Key-selected multi-way branching composite node (`#![no_std]` + `alloc` compatible).
///
/// On each tick, evaluates `select(&state, &input) -> K` and routes execution to the matching
/// branch in its [`BTreeMap`] (or `default` if configured, otherwise `Outcome::Failure`).
///
/// If a different branch was previously `Running` and the selected branch changes, `Switch`
/// preempts the previously active branch by calling `dyn_interrupt()` and `dyn_reset()` before
/// stepping the new branch.
pub struct Switch<K, F, Stim, S> {
    select: F,
    cases: BTreeMap<K, Box<dyn DynNode<Stim, S>>>,
    default: Option<Box<dyn DynNode<Stim, S>>>,
    active: Option<ActiveBranch<K>>,
}

impl<K, F, Stim, S> Switch<K, F, Stim, S> {
    /// Construct an empty `Switch` node with key selector closure `select: FnMut(&S, &Stim) -> K`.
    #[must_use]
    pub fn new(select: F) -> Self
    where
        F: FnMut(&S, &Stim) -> K,
    {
        Self {
            select,
            cases: BTreeMap::new(),
            default: None,
            active: None,
        }
    }

    /// Register a branch node for `key`.
    #[must_use]
    pub fn case(mut self, key: K, node: impl Node<Stim, State = S> + 'static) -> Self
    where
        K: Ord,
    {
        self.cases.insert(key, Box::new(node));
        self
    }

    /// Register a pre-boxed [`DynNode`] branch for `key`.
    #[must_use]
    pub fn case_boxed(mut self, key: K, node: Box<dyn DynNode<Stim, S>>) -> Self
    where
        K: Ord,
    {
        self.cases.insert(key, node);
        self
    }

    /// Populate branches from an existing [`BTreeMap`].
    #[must_use]
    pub fn with_cases(mut self, cases: BTreeMap<K, Box<dyn DynNode<Stim, S>>>) -> Self {
        self.cases = cases;
        self
    }

    /// Register a fallback branch ticked when no case matches the selected key.
    #[must_use]
    pub fn with_default(mut self, node: impl Node<Stim, State = S> + 'static) -> Self {
        self.default = Some(Box::new(node));
        self
    }

    /// Register a pre-boxed fallback [`DynNode`] branch.
    #[must_use]
    pub fn with_default_boxed(mut self, node: Box<dyn DynNode<Stim, S>>) -> Self {
        self.default = Some(node);
        self
    }

    fn preempt_branch(&mut self, branch: &ActiveBranch<K>)
    where
        K: Ord,
    {
        match branch {
            ActiveBranch::Case(key) => {
                if let Some(node) = self.cases.get_mut(key) {
                    node.dyn_interrupt();
                    node.dyn_reset();
                }
            }
            ActiveBranch::Default => {
                if let Some(node) = self.default.as_mut() {
                    node.dyn_interrupt();
                    node.dyn_reset();
                }
            }
        }
    }
}

impl<K: fmt::Debug, F, Stim, S> fmt::Debug for Switch<K, F, Stim, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Switch")
            .field("cases_len", &self.cases.len())
            .field("has_default", &self.default.is_some())
            .field("active", &self.active)
            .finish_non_exhaustive()
    }
}

impl<K, F, Stim, S> Node<Stim> for Switch<K, F, Stim, S>
where
    K: Ord + Clone,
    F: FnMut(&S, &Stim) -> K,
    S: Default,
{
    type State = S;

    fn init(&self) -> S {
        S::default()
    }

    fn step(&mut self, state: S, input: Stim) -> Outcome<S> {
        let key = (self.select)(&state, &input);
        let target = if self.cases.contains_key(&key) {
            Some(ActiveBranch::Case(key))
        } else if self.default.is_some() {
            Some(ActiveBranch::Default)
        } else {
            None
        };

        if let Some(prev) = self.active.take()
            && target.as_ref() != Some(&prev)
        {
            self.preempt_branch(&prev);
        }

        let Some(branch) = target else {
            return Outcome::Failure(state);
        };

        let outcome = match &branch {
            ActiveBranch::Case(k) => self
                .cases
                .get_mut(k)
                .expect("checked case key exists")
                .dyn_step(state, input),
            ActiveBranch::Default => self
                .default
                .as_mut()
                .expect("checked default exists")
                .dyn_step(state, input),
        };

        match outcome {
            Outcome::Running(s2) => {
                self.active = Some(branch);
                Outcome::Running(s2)
            }
            Outcome::Success(s2) => {
                self.active = None;
                Outcome::Success(s2)
            }
            Outcome::Failure(s2) => {
                self.active = None;
                Outcome::Failure(s2)
            }
            Outcome::Interrupted(s2) => {
                self.active = None;
                for child in self.cases.values_mut() {
                    child.dyn_reset();
                }
                if let Some(default) = self.default.as_mut() {
                    default.dyn_reset();
                }
                Outcome::Interrupted(s2)
            }
        }
    }

    fn reset(&mut self) {
        self.active = None;
        for child in self.cases.values_mut() {
            child.dyn_reset();
        }
        if let Some(default) = self.default.as_mut() {
            default.dyn_reset();
        }
    }

    fn interrupt(&mut self) {
        for child in self.cases.values_mut() {
            child.dyn_interrupt();
        }
        if let Some(default) = self.default.as_mut() {
            default.dyn_interrupt();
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

    use super::Switch;
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<K, F, Stim, S> Describe for Switch<K, F, Stim, S> {
        fn describe(&self) -> Descriptor {
            let mut children: Vec<Descriptor> =
                self.cases.values().map(|c| c.dyn_describe()).collect();
            if let Some(default) = self.default.as_ref() {
                children.push(default.dyn_describe());
            }
            Descriptor::new("Switch", NodeKind::Composite)
                .with_diagnostic_input(type_name::<Stim>())
                .with_diagnostic_state(type_name::<S>())
                .with_children(children)
        }
    }
}
