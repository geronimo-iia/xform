//! Async composite BT nodes: `AsyncSequence`, `AsyncSelector`, `AsyncParallel`,
//! `ConcurrentAsyncParallel`, `ConcurrentAsyncRace`.
use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;

use crate::async_node::{AsyncNode, DynAsyncNode};
use crate::node::{Outcome, ParallelPolicy};
use futures_util::future::{join_all, select_all};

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

/// Async Selector: await children left-to-right; stop on first `Success`.
pub struct AsyncSelector<Stim: Send, S: Send> {
    children: Vec<Box<dyn DynAsyncNode<Stim, S>>>,
    current: usize,
}

impl<Stim: Send, S: Send> AsyncSelector<Stim, S> {
    /// Construct an `AsyncSelector` from a list of children.
    pub fn new(children: Vec<Box<dyn DynAsyncNode<Stim, S>>>) -> Self {
        AsyncSelector {
            children,
            current: 0,
        }
    }
}

impl<Stim: Send, S: Send> fmt::Debug for AsyncSelector<Stim, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncSelector")
            .field("children_len", &self.children.len())
            .field("current", &self.current)
            .finish()
    }
}

impl<Stim, S> AsyncNode<Stim> for AsyncSelector<Stim, S>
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
                        child.dyn_async_reset().await;
                    }
                    return Outcome::Interrupted(s2);
                }
            }
        }
        self.current = 0;
        Outcome::Failure(s)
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

/// Async Parallel: await each child sequentially over the same input; merge by policy.
///
/// State = `Vec<S>`: one slot per child. Semantics identical to sync `Parallel`.
///
/// Note: children are awaited one at a time (no concurrent spawning). True concurrent
/// child execution requires task spawning — deferred to v0.5.
pub struct AsyncParallel<Stim: Send, S: Send> {
    children: Vec<Box<dyn DynAsyncNode<Stim, S>>>,
    policy: ParallelPolicy,
}

impl<Stim: Send, S: Send> AsyncParallel<Stim, S> {
    /// Construct an `AsyncParallel` node with the given children and merge policy.
    pub fn new(children: Vec<Box<dyn DynAsyncNode<Stim, S>>>, policy: ParallelPolicy) -> Self {
        AsyncParallel { children, policy }
    }
}

impl<Stim: Send, S: Send> fmt::Debug for AsyncParallel<Stim, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncParallel")
            .field("children_len", &self.children.len())
            .field("policy", &self.policy)
            .finish()
    }
}

impl<Stim, S> AsyncNode<Stim> for AsyncParallel<Stim, S>
where
    Stim: Send + Clone,
    S: Send,
{
    type State = Vec<S>;

    async fn init(&self) -> Vec<S> {
        let mut states = Vec::with_capacity(self.children.len());
        for child in &self.children {
            states.push(child.dyn_async_init().await);
        }
        states
    }

    async fn step(&mut self, states: Vec<S>, input: Stim) -> Outcome<Vec<S>> {
        let n = self.children.len();
        assert_eq!(
            states.len(),
            n,
            "AsyncParallel::step: states length ({}) does not match children length ({n})",
            states.len()
        );
        let mut outcomes: Vec<Outcome<S>> = Vec::with_capacity(n);

        for (s, child) in states.into_iter().zip(self.children.iter_mut()) {
            outcomes.push(child.dyn_async_step(s, input.clone()).await);
        }

        let interrupted = outcomes.iter().any(Outcome::is_interrupted);
        let successes = outcomes.iter().filter(|o| o.is_success()).count();
        let failures = outcomes.iter().filter(|o| o.is_failure()).count();
        let new_states: Vec<S> = outcomes.into_iter().map(Outcome::take_state).collect();

        if interrupted {
            for child in &mut self.children {
                child.dyn_async_reset().await;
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

    async fn reset(&mut self) {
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

/// Concurrent Async Parallel: all children polled simultaneously via `join_all`.
///
/// All children make progress concurrently within a single task — correct for
/// IO-bound leaf nodes (HTTP, database, sensors). Not thread-level parallelism:
/// children run cooperatively on the same task. True multi-threaded spawn deferred to v0.6.
///
/// State = `Vec<S>`: one slot per child. `ParallelPolicy` semantics identical to `AsyncParallel`.
pub struct ConcurrentAsyncParallel<Stim: Send, S: Send> {
    children: Vec<Box<dyn DynAsyncNode<Stim, S>>>,
    policy: ParallelPolicy,
}

impl<Stim: Send, S: Send> ConcurrentAsyncParallel<Stim, S> {
    /// Construct a `ConcurrentAsyncParallel` node with the given children and merge policy.
    pub fn new(children: Vec<Box<dyn DynAsyncNode<Stim, S>>>, policy: ParallelPolicy) -> Self {
        ConcurrentAsyncParallel { children, policy }
    }
}

impl<Stim: Send, S: Send> fmt::Debug for ConcurrentAsyncParallel<Stim, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConcurrentAsyncParallel")
            .field("children_len", &self.children.len())
            .field("policy", &self.policy)
            .finish()
    }
}

impl<Stim, S> AsyncNode<Stim> for ConcurrentAsyncParallel<Stim, S>
where
    Stim: Send + Clone,
    S: Send,
{
    type State = Vec<S>;

    async fn init(&self) -> Vec<S> {
        join_all(self.children.iter().map(|c| c.dyn_async_init())).await
    }

    async fn step(&mut self, states: Vec<S>, input: Stim) -> Outcome<Vec<S>> {
        let n = self.children.len();
        assert_eq!(
            states.len(),
            n,
            "ConcurrentAsyncParallel::step: states length ({}) does not match children length ({n})",
            states.len()
        );
        let futures: Vec<_> = self
            .children
            .iter_mut()
            .zip(states)
            .map(|(child, s)| child.dyn_async_step(s, input.clone()))
            .collect();
        let outcomes: Vec<Outcome<S>> = join_all(futures).await;

        let interrupted = outcomes.iter().any(Outcome::is_interrupted);
        let successes = outcomes.iter().filter(|o| o.is_success()).count();
        let failures = outcomes.iter().filter(|o| o.is_failure()).count();
        let new_states: Vec<S> = outcomes.into_iter().map(Outcome::take_state).collect();

        if interrupted {
            for child in &mut self.children {
                child.dyn_async_reset().await;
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

    async fn reset(&mut self) {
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

/// Concurrent Async Race: all children are polled concurrently via `select_all`, and the first
/// child to complete resolves the tick.
///
/// Requires `S: Clone` so pre-tick sibling states are preserved when losing futures are dropped.
/// The winning child updates its state slot in the returned `Vec<S>`:
/// - On `Success` or `Failure`, losing siblings have `dyn_async_interrupt().await` and
///   `dyn_async_reset().await` called before returning the terminal outcome.
/// - On `Running`, the winning slot is updated and `Outcome::Running` is returned.
/// - On `Interrupted`, losing siblings are interrupted, all children are reset, and
///   `Outcome::Interrupted` is returned.
/// - An empty race returns `Outcome::Failure(vec![])`.
pub struct ConcurrentAsyncRace<Stim: Send, S: Send> {
    children: Vec<Box<dyn DynAsyncNode<Stim, S>>>,
}

impl<Stim: Send, S: Send> ConcurrentAsyncRace<Stim, S> {
    /// Construct a `ConcurrentAsyncRace` node from a list of competing children.
    #[must_use]
    pub fn new(children: Vec<Box<dyn DynAsyncNode<Stim, S>>>) -> Self {
        ConcurrentAsyncRace { children }
    }
}

impl<Stim: Send, S: Send> fmt::Debug for ConcurrentAsyncRace<Stim, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConcurrentAsyncRace")
            .field("children_len", &self.children.len())
            .finish()
    }
}

impl<Stim, S> AsyncNode<Stim> for ConcurrentAsyncRace<Stim, S>
where
    Stim: Send + Clone,
    S: Send + Clone,
{
    type State = Vec<S>;

    async fn init(&self) -> Vec<S> {
        join_all(self.children.iter().map(|c| c.dyn_async_init())).await
    }

    async fn step(&mut self, states: Vec<S>, input: Stim) -> Outcome<Vec<S>> {
        let n = self.children.len();
        assert_eq!(
            states.len(),
            n,
            "ConcurrentAsyncRace::step: states length ({}) does not match children length ({n})",
            states.len()
        );
        if n == 0 {
            return Outcome::Failure(states);
        }

        let mut result_states = states.clone();
        let (outcome, winner_idx) = {
            let futures: Vec<_> = self
                .children
                .iter_mut()
                .zip(states)
                .map(|(child, s)| child.dyn_async_step(s, input.clone()))
                .collect();
            let (outcome, winner_idx, remaining) = select_all(futures).await;
            drop(remaining);
            (outcome, winner_idx)
        };

        match outcome {
            Outcome::Success(s) => {
                result_states[winner_idx] = s;
                for (idx, child) in self.children.iter_mut().enumerate() {
                    if idx != winner_idx {
                        child.dyn_async_interrupt().await;
                        child.dyn_async_reset().await;
                    }
                }
                Outcome::Success(result_states)
            }
            Outcome::Failure(s) => {
                result_states[winner_idx] = s;
                for (idx, child) in self.children.iter_mut().enumerate() {
                    if idx != winner_idx {
                        child.dyn_async_interrupt().await;
                        child.dyn_async_reset().await;
                    }
                }
                Outcome::Failure(result_states)
            }
            Outcome::Running(s) => {
                result_states[winner_idx] = s;
                Outcome::Running(result_states)
            }
            Outcome::Interrupted(s) => {
                result_states[winner_idx] = s;
                for (idx, child) in self.children.iter_mut().enumerate() {
                    if idx != winner_idx {
                        child.dyn_async_interrupt().await;
                    }
                }
                for child in &mut self.children {
                    child.dyn_async_reset().await;
                }
                Outcome::Interrupted(result_states)
            }
        }
    }

    async fn reset(&mut self) {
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
    use alloc::vec::Vec;
    use core::any::type_name;

    use super::{
        AsyncParallel, AsyncSelector, AsyncSequence, ConcurrentAsyncParallel, ConcurrentAsyncRace,
    };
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

    impl<Stim: Send, S: Send> Describe for AsyncSelector<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncSelector", NodeKind::Composite)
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

    impl<Stim: Send, S: Send> Describe for AsyncParallel<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("AsyncParallel", NodeKind::Composite)
                .with_diagnostic_input(type_name::<Stim>())
                .with_diagnostic_state(type_name::<Vec<S>>())
                .with_children(
                    self.children
                        .iter()
                        .map(|c| c.dyn_async_describe())
                        .collect(),
                )
        }
    }

    impl<Stim: Send, S: Send> Describe for ConcurrentAsyncParallel<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("ConcurrentAsyncParallel", NodeKind::Composite)
                .with_diagnostic_input(type_name::<Stim>())
                .with_diagnostic_state(type_name::<Vec<S>>())
                .with_children(
                    self.children
                        .iter()
                        .map(|c| c.dyn_async_describe())
                        .collect(),
                )
        }
    }

    impl<Stim: Send, S: Send> Describe for ConcurrentAsyncRace<Stim, S> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("ConcurrentAsyncRace", NodeKind::Composite)
                .with_diagnostic_input(type_name::<Stim>())
                .with_diagnostic_state(type_name::<Vec<S>>())
                .with_children(
                    self.children
                        .iter()
                        .map(|c| c.dyn_async_describe())
                        .collect(),
                )
        }
    }
}
