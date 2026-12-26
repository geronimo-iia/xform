//! Built-in terminal reducers (sinks): `Collect`, `Fold`, `Count`, `First`, `Last`, `ForEach`.

use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;

use crate::reducer::{Reducer, Step};

/// Terminal reducer that collects all items into a `Vec<T>`.
pub struct Collect<T>(PhantomData<fn() -> T>);

impl<T> Collect<T> {
    /// Construct a `Collect` sink.
    #[must_use]
    pub fn new() -> Self {
        Self(PhantomData)
    }
}

impl<T> Default for Collect<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Clone for Collect<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Collect<T> {}

impl<T> fmt::Debug for Collect<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Collect")
    }
}

impl<T> Reducer<T> for Collect<T> {
    type Result = Vec<T>;

    fn init(&self) -> Vec<T> {
        Vec::new()
    }

    fn step(&mut self, mut acc: Vec<T>, input: T) -> Step<Vec<T>> {
        acc.push(input);
        Step::Continue(acc)
    }

    fn complete(&mut self, acc: Vec<T>) -> Vec<T> {
        acc
    }
}

/// Terminal reducer that folds items into an accumulator `S` starting from `init`.
#[derive(Debug, Clone)]
pub struct Fold<S, F> {
    /// Initial accumulator value cloned on [`Reducer::init`].
    pub init: S,
    /// Folding closure: `(acc, item) -> next_acc`.
    pub f: F,
}

impl<S, F> Fold<S, F> {
    /// Construct a `Fold` sink from an initial value and a folding closure.
    pub fn new(init: S, f: F) -> Self {
        Self { init, f }
    }
}

impl<A, S, F> Reducer<A> for Fold<S, F>
where
    S: Clone,
    F: FnMut(S, A) -> S,
{
    type Result = S;

    fn init(&self) -> S {
        self.init.clone()
    }

    fn step(&mut self, acc: S, input: A) -> Step<S> {
        Step::Continue((self.f)(acc, input))
    }

    fn complete(&mut self, acc: S) -> S {
        acc
    }
}

/// Terminal reducer that counts how many items pass through the pipeline.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Count;

impl Count {
    /// Construct a `Count` sink.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl<A> Reducer<A> for Count {
    type Result = usize;

    fn init(&self) -> usize {
        0
    }

    fn step(&mut self, acc: usize, _input: A) -> Step<usize> {
        Step::Continue(acc + 1)
    }

    fn complete(&mut self, acc: usize) -> usize {
        acc
    }
}

/// Terminal reducer that captures the first item and signals `Step::Done` immediately.
pub struct First<T>(PhantomData<fn() -> T>);

impl<T> First<T> {
    /// Construct a `First` sink.
    #[must_use]
    pub fn new() -> Self {
        Self(PhantomData)
    }
}

impl<T> Default for First<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Clone for First<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for First<T> {}

impl<T> fmt::Debug for First<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("First")
    }
}

impl<T> Reducer<T> for First<T> {
    type Result = Option<T>;

    fn init(&self) -> Option<T> {
        None
    }

    fn step(&mut self, acc: Option<T>, input: T) -> Step<Option<T>> {
        match acc {
            Some(existing) => Step::Done(Some(existing)),
            None => Step::Done(Some(input)),
        }
    }

    fn complete(&mut self, acc: Option<T>) -> Option<T> {
        acc
    }
}

/// Terminal reducer that retains only the last item seen (`None` if the stream was empty).
pub struct Last<T>(PhantomData<fn() -> T>);

impl<T> Last<T> {
    /// Construct a `Last` sink.
    #[must_use]
    pub fn new() -> Self {
        Self(PhantomData)
    }
}

impl<T> Default for Last<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Clone for Last<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Last<T> {}

impl<T> fmt::Debug for Last<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Last")
    }
}

impl<T> Reducer<T> for Last<T> {
    type Result = Option<T>;

    fn init(&self) -> Option<T> {
        None
    }

    fn step(&mut self, _acc: Option<T>, input: T) -> Step<Option<T>> {
        Step::Continue(Some(input))
    }

    fn complete(&mut self, acc: Option<T>) -> Option<T> {
        acc
    }
}

/// Terminal reducer that executes a side-effecting closure `f` for each item.
#[derive(Debug, Clone)]
pub struct ForEach<F>(pub F);

impl<F> ForEach<F> {
    /// Construct a `ForEach` sink from a closure `f`.
    pub fn new(f: F) -> Self {
        Self(f)
    }
}

impl<A, F> Reducer<A> for ForEach<F>
where
    F: FnMut(A),
{
    type Result = ();

    fn init(&self) {}

    fn step(&mut self, (): (), input: A) -> Step<()> {
        (self.0)(input);
        Step::Continue(())
    }

    fn complete(&mut self, (): ()) {}
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec::Vec;
    use core::any::type_name;

    use super::{Collect, Count, First, Fold, ForEach, Last};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<T> Describe for Collect<T> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Collect", NodeKind::Stateful)
                .with_diagnostic_input(type_name::<T>())
                .with_diagnostic_output(type_name::<Vec<T>>())
        }
    }

    impl<S, F> Describe for Fold<S, F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Fold", NodeKind::Stateful)
                .with_diagnostic_state(type_name::<S>())
                .with_diagnostic_output(type_name::<S>())
        }
    }

    impl Describe for Count {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Count", NodeKind::Stateful)
                .with_diagnostic_output(type_name::<usize>())
        }
    }

    impl<T> Describe for First<T> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("First", NodeKind::Terminating)
                .with_diagnostic_input(type_name::<T>())
                .with_diagnostic_output(type_name::<Option<T>>())
        }
    }

    impl<T> Describe for Last<T> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Last", NodeKind::Stateful)
                .with_diagnostic_input(type_name::<T>())
                .with_diagnostic_output(type_name::<Option<T>>())
        }
    }

    impl<F> Describe for ForEach<F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("ForEach", NodeKind::Stateless)
                .with_diagnostic_output(type_name::<()>())
        }
    }
}
