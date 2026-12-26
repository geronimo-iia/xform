//! `Transducer` trait, composition (`Compose`, `TransducerExt`), and primitive implementations.
use core::marker::PhantomData;

use crate::reducer::{Reducer, Step};

/// A transducer transforms a reducer over `A` into a reducer over `B`.
///
/// Note the parameter order: `Transducer<Out, In>` transforms a downstream reducer
/// accepting `Out` into an upstream reducer accepting `In` (data flows `In -> Out`).
///
/// Composition is type-directed and monomorphized at compile time — zero dispatch overhead.
/// The transducer itself is stateless; state lives in the constructed `Reducer`.
///
/// # Taxonomy
/// - **Stateless (1:1, 1:0)** — `Map`, `Filter`: each input produces at most one output
/// - **Stateless (1:N)** — `FlatMap`: each input may produce multiple outputs
/// - **Stateful (N:1, N:M)** — `Scan`: accumulate across inputs
/// - **Terminating** — `Take`, `TakeWhile`: emit `Step::Done` to stop the driver
///
/// # Composition
/// Chain transducers in left-to-right data-flow order with [`TransducerExt::then`] or
/// [`compose`]: `first.then(second)` runs `first` before `second` with zero dispatch overhead.
pub trait Transducer<A, B> {
    /// The constructed reducer type, parameterised over the inner reducer `R`.
    type Reducer<R: Reducer<A>>: Reducer<B>;

    /// Wrap `inner` with this transducer's transformation logic and return the composed reducer.
    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R>;
}

// ---- Compose ----

/// Left-to-right composition of two transducers: `first` runs before `second`.
///
/// Given `first: Transducer<M, In>` (`In -> M`) and `second: Transducer<Out, M>` (`M -> Out`),
/// `Compose<F, G, M>` implements `Transducer<Out, In>` by calling
/// `self.first.apply(self.second.apply(inner))`.
pub struct Compose<F, G, M> {
    /// First transducer in data-flow order (`In -> M`).
    pub first: F,
    /// Second transducer in data-flow order (`M -> Out`).
    pub second: G,
    _mid: PhantomData<fn(M) -> M>,
}

impl<F, G, M> Compose<F, G, M> {
    /// Construct a composed transducer running `first` before `second`.
    pub fn new(first: F, second: G) -> Self {
        Compose {
            first,
            second,
            _mid: PhantomData,
        }
    }
}

impl<Out, Mid, In, F, G> Transducer<Out, In> for Compose<F, G, Mid>
where
    F: Transducer<Mid, In>,
    G: Transducer<Out, Mid>,
{
    type Reducer<R: Reducer<Out>> = F::Reducer<G::Reducer<R>>;

    fn apply<R: Reducer<Out>>(self, inner: R) -> Self::Reducer<R> {
        self.first.apply(self.second.apply(inner))
    }
}

/// Compose two transducers in left-to-right data-flow order (`first`, then `second`).
pub fn compose<Out, Mid, In, F, G>(first: F, second: G) -> Compose<F, G, Mid>
where
    F: Transducer<Mid, In>,
    G: Transducer<Out, Mid>,
{
    Compose::new(first, second)
}

/// Extension methods for composing transducers fluently in data-flow order.
pub trait TransducerExt<Mid, In>: Transducer<Mid, In> + Sized {
    /// Chain `self` (`In -> Mid`) followed by `next` (`Mid -> Out`).
    fn then<Out, G>(self, next: G) -> Compose<Self, G, Mid>
    where
        G: Transducer<Out, Mid>,
    {
        compose(self, next)
    }

    /// Wrap this transducer with a human-readable name for [`Describe`](crate::describe::Describe)
    /// introspection (feature `describe`).
    #[cfg(feature = "describe")]
    fn named(
        self,
        name: impl Into<alloc::borrow::Cow<'static, str>>,
    ) -> crate::describe::Named<Self> {
        crate::describe::Named::new(name, self)
    }
}

impl<Mid, In, T: Transducer<Mid, In>> TransducerExt<Mid, In> for T {}

// ---- Map ----

/// Map each element through `f`.
pub struct Map<F>(pub F);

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

// ---- Scan ----

/// Running aggregate: each input updates internal state `S` and emits it downstream.
pub struct Scan<S, F> {
    /// Initial value of the running aggregate.
    pub init: S,
    /// Folding function: `(current_state, input) -> next_state`.
    pub f: F,
}

#[doc(hidden)]
pub struct ScanReducer<S, F, R> {
    state: Option<S>,
    f: F,
    inner: R,
}

impl<A, S, F, R> Reducer<A> for ScanReducer<S, F, R>
where
    S: Clone,
    F: FnMut(S, A) -> S,
    R: Reducer<S>,
{
    type Result = R::Result;
    fn init(&self) -> R::Result {
        self.inner.init()
    }
    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        let prev = self.state.take().expect("ScanReducer state missing");
        let next = (self.f)(prev, input);
        self.state = Some(next.clone());
        self.inner.step(acc, next)
    }
    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A, S, F> Transducer<S, A> for Scan<S, F>
where
    S: Clone,
    F: FnMut(S, A) -> S,
{
    type Reducer<R: Reducer<S>> = ScanReducer<S, F, R>;
    fn apply<R: Reducer<S>>(self, inner: R) -> Self::Reducer<R> {
        ScanReducer {
            state: Some(self.init),
            f: self.f,
            inner,
        }
    }
}

// ---- Take ----

/// Emit `Step::Done` after the first `n` elements.
pub struct Take(pub usize);

#[doc(hidden)]
pub struct TakeReducer<R> {
    limit: usize,
    count: usize,
    inner: R,
}

impl<A, R: Reducer<A>> Reducer<A> for TakeReducer<R> {
    type Result = R::Result;
    fn init(&self) -> R::Result {
        self.inner.init()
    }
    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        if self.count >= self.limit {
            return Step::Done(acc);
        }
        self.count += 1;
        let result = self.inner.step(acc, input);
        if self.count >= self.limit {
            Step::Done(result.into_inner())
        } else {
            result
        }
    }
    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A> Transducer<A, A> for Take {
    type Reducer<R: Reducer<A>> = TakeReducer<R>;
    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        TakeReducer {
            limit: self.0,
            count: 0,
            inner,
        }
    }
}

// ---- TakeWhile ----

/// Emit `Step::Done` when `pred` first returns false.
pub struct TakeWhile<F>(pub F);

#[doc(hidden)]
pub struct TakeWhileReducer<F, R> {
    pred: F,
    inner: R,
    done: bool,
}

impl<A, F: FnMut(&A) -> bool, R: Reducer<A>> Reducer<A> for TakeWhileReducer<F, R> {
    type Result = R::Result;
    fn init(&self) -> R::Result {
        self.inner.init()
    }
    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        if self.done || !(self.pred)(&input) {
            self.done = true;
            Step::Done(acc)
        } else {
            self.inner.step(acc, input)
        }
    }
    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A, F: FnMut(&A) -> bool> Transducer<A, A> for TakeWhile<F> {
    type Reducer<R: Reducer<A>> = TakeWhileReducer<F, R>;
    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        TakeWhileReducer {
            pred: self.0,
            inner,
            done: false,
        }
    }
}

// ---- FlatMap ----

/// Expand each input into an iterator of outputs, feeding each to the inner reducer.
pub struct FlatMap<F>(pub F);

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

// ---- ZipReducer ----

/// Fan a single input to two independent reducers and return both results as a tuple.
///
/// Requires `A: Clone` to feed each item to both reducers independently.
/// Either `Done` signal terminates both.
pub struct ZipReducer<R1, R2> {
    /// First reducer in the fan-out pair.
    pub r1: R1,
    /// Second reducer in the fan-out pair.
    pub r2: R2,
}

impl<A: Clone, R1: Reducer<A>, R2: Reducer<A>> Reducer<A> for ZipReducer<R1, R2> {
    type Result = (R1::Result, R2::Result);

    fn init(&self) -> (R1::Result, R2::Result) {
        (self.r1.init(), self.r2.init())
    }

    fn step(
        &mut self,
        (a1, a2): (R1::Result, R2::Result),
        item: A,
    ) -> Step<(R1::Result, R2::Result)> {
        let s1 = self.r1.step(a1, item.clone());
        let s2 = self.r2.step(a2, item);
        match (s1, s2) {
            (Step::Done(a1), Step::Done(a2)) => Step::Done((a1, a2)),
            (Step::Done(a1), Step::Continue(a2)) => Step::Done((a1, a2)),
            (Step::Continue(a1), Step::Done(a2)) => Step::Done((a1, a2)),
            (Step::Continue(a1), Step::Continue(a2)) => Step::Continue((a1, a2)),
        }
    }

    fn complete(&mut self, (a1, a2): (R1::Result, R2::Result)) -> (R1::Result, R2::Result) {
        (self.r1.complete(a1), self.r2.complete(a2))
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;
    use core::any::type_name;

    use super::{
        Compose, Filter, FilterReducer, FlatMap, FlatMapReducer, Map, MapReducer, Scan,
        ScanReducer, Take, TakeReducer, TakeWhile, TakeWhileReducer, ZipReducer,
    };
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<F: Describe, G: Describe, M> Describe for Compose<F, G, M> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Compose", NodeKind::Composite)
                .with_children(vec![self.first.describe(), self.second.describe()])
        }
    }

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

    impl<S, F> Describe for Scan<S, F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Scan", NodeKind::Stateful).with_diagnostic_state(type_name::<S>())
        }
    }

    impl<S, F, R: Describe> Describe for ScanReducer<S, F, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Scan", NodeKind::Stateful)
                .with_diagnostic_state(type_name::<S>())
                .with_children(vec![self.inner.describe()])
        }
    }

    impl Describe for Take {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Take", NodeKind::Terminating)
        }
    }

    impl<R: Describe> Describe for TakeReducer<R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Take", NodeKind::Terminating)
                .with_children(vec![self.inner.describe()])
        }
    }

    impl<F> Describe for TakeWhile<F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("TakeWhile", NodeKind::Terminating)
        }
    }

    impl<F, R: Describe> Describe for TakeWhileReducer<F, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("TakeWhile", NodeKind::Terminating)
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

    impl<R1: Describe, R2: Describe> Describe for ZipReducer<R1, R2> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("ZipReducer", NodeKind::FanOut)
                .with_children(vec![self.r1.describe(), self.r2.describe()])
        }
    }
}
