use core::fmt;

use super::Transducer;
use crate::reducer::{Reducer, Step};

// ---- Map ----

/// Map each element through `f`.
pub struct Map<F>(pub F);

impl<F> fmt::Debug for Map<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Map").finish_non_exhaustive()
    }
}

#[doc(hidden)]
pub struct MapReducer<F, R> {
    f: F,
    inner: R,
}

impl<A, B, F, R> Reducer<B> for MapReducer<F, R>
where
    F: FnMut(B) -> A,
    R: Reducer<A>,
{
    type Result = R::Result;
    fn init(&self) -> R::Result {
        self.inner.init()
    }
    fn step(&mut self, acc: R::Result, input: B) -> Step<R::Result> {
        self.inner.step(acc, (self.f)(input))
    }
    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A, B, F: FnMut(B) -> A> Transducer<A, B> for Map<F> {
    type Reducer<R: Reducer<A>> = MapReducer<F, R>;
    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        MapReducer { f: self.0, inner }
    }
}

// ---- Filter ----

/// Keep only elements where `pred` returns true.
///
/// Filter ≡ BT Condition node: same predicate logic, different return encoding.
pub struct Filter<F>(pub F);

impl<F> fmt::Debug for Filter<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Filter").finish_non_exhaustive()
    }
}

#[doc(hidden)]
pub struct FilterReducer<F, R> {
    pred: F,
    inner: R,
}

impl<A, F, R> Reducer<A> for FilterReducer<F, R>
where
    F: FnMut(&A) -> bool,
    R: Reducer<A>,
{
    type Result = R::Result;
    fn init(&self) -> R::Result {
        self.inner.init()
    }
    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        if (self.pred)(&input) {
            self.inner.step(acc, input)
        } else {
            Step::Continue(acc)
        }
    }
    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A, F: FnMut(&A) -> bool> Transducer<A, A> for Filter<F> {
    type Reducer<R: Reducer<A>> = FilterReducer<F, R>;
    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        FilterReducer {
            pred: self.0,
            inner,
        }
    }
}

// ---- FlatMap ----

/// Expand each input into an iterator of outputs, feeding each to the inner reducer.
pub struct FlatMap<F>(pub F);

impl<F> fmt::Debug for FlatMap<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlatMap").finish_non_exhaustive()
    }
}

#[doc(hidden)]
pub struct FlatMapReducer<F, R> {
    f: F,
    inner: R,
}

impl<A, B, I, F, R> Reducer<B> for FlatMapReducer<F, R>
where
    F: FnMut(B) -> I,
    I: IntoIterator<Item = A>,
    R: Reducer<A>,
{
    type Result = R::Result;
    fn init(&self) -> R::Result {
        self.inner.init()
    }
    fn step(&mut self, acc: R::Result, input: B) -> Step<R::Result> {
        let mut current = acc;
        for item in (self.f)(input) {
            match self.inner.step(current, item) {
                Step::Continue(a) => current = a,
                Step::Done(a) => return Step::Done(a),
            }
        }
        Step::Continue(current)
    }
    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A, B, I, F> Transducer<A, B> for FlatMap<F>
where
    F: FnMut(B) -> I,
    I: IntoIterator<Item = A>,
{
    type Reducer<R: Reducer<A>> = FlatMapReducer<F, R>;
    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        FlatMapReducer { f: self.0, inner }
    }
}

// ---- Inspect ----

/// Invoke a side-effecting observer `f(&item)` on each element before forwarding it unchanged.
pub struct Inspect<F>(pub F);

impl<F> Inspect<F> {
    /// Construct an `Inspect` transducer from an observer closure.
    pub fn new(f: F) -> Self {
        Self(f)
    }
}

impl<F> fmt::Debug for Inspect<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Inspect").finish_non_exhaustive()
    }
}

#[doc(hidden)]
pub struct InspectReducer<F, R> {
    f: F,
    inner: R,
}

impl<A, F: FnMut(&A), R: Reducer<A>> Reducer<A> for InspectReducer<F, R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        (self.f)(&input);
        self.inner.step(acc, input)
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A, F: FnMut(&A)> Transducer<A, A> for Inspect<F> {
    type Reducer<R: Reducer<A>> = InspectReducer<F, R>;

    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        InspectReducer { f: self.0, inner }
    }
}

// ---- FilterMap ----

/// Map each element through `f(item) -> Option<A>`, forwarding `Some(a)` and dropping `None`.
pub struct FilterMap<F>(pub F);

impl<F> FilterMap<F> {
    /// Construct a `FilterMap` transducer from a mapping closure.
    pub fn new(f: F) -> Self {
        Self(f)
    }
}

impl<F> fmt::Debug for FilterMap<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FilterMap").finish_non_exhaustive()
    }
}

#[doc(hidden)]
pub struct FilterMapReducer<F, R> {
    f: F,
    inner: R,
}

impl<A, B, F, R> Reducer<B> for FilterMapReducer<F, R>
where
    F: FnMut(B) -> Option<A>,
    R: Reducer<A>,
{
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: B) -> Step<R::Result> {
        match (self.f)(input) {
            Some(out) => self.inner.step(acc, out),
            None => Step::Continue(acc),
        }
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A, B, F: FnMut(B) -> Option<A>> Transducer<A, B> for FilterMap<F> {
    type Reducer<R: Reducer<A>> = FilterMapReducer<F, R>;

    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        FilterMapReducer { f: self.0, inner }
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;

    use super::{
        Filter, FilterMap, FilterMapReducer, FilterReducer, FlatMap, FlatMapReducer, Inspect,
        InspectReducer, Map, MapReducer,
    };
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<F> Describe for Map<F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Map", NodeKind::Stateless)
        }
    }

    impl<F, R: Describe> Describe for MapReducer<F, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Map", NodeKind::Stateless).with_children(vec![self.inner.describe()])
        }
    }

    impl<F> Describe for Filter<F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Filter", NodeKind::Stateless)
        }
    }

    impl<F, R: Describe> Describe for FilterReducer<F, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Filter", NodeKind::Stateless)
                .with_children(vec![self.inner.describe()])
        }
    }

    impl<F> Describe for FlatMap<F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("FlatMap", NodeKind::Stateless)
        }
    }

    impl<F, R: Describe> Describe for FlatMapReducer<F, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("FlatMap", NodeKind::Stateless)
                .with_children(vec![self.inner.describe()])
        }
    }

    impl<F> Describe for Inspect<F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Inspect", NodeKind::Stateless)
        }
    }

    impl<F, R: Describe> Describe for InspectReducer<F, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Inspect", NodeKind::Stateless)
                .with_children(vec![self.inner.describe()])
        }
    }

    impl<F> Describe for FilterMap<F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("FilterMap", NodeKind::Stateless)
        }
    }

    impl<F, R: Describe> Describe for FilterMapReducer<F, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("FilterMap", NodeKind::Stateless)
                .with_children(vec![self.inner.describe()])
        }
    }
}
