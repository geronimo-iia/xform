//! `Transducer` trait, composition (`Compose`, `TransducerExt`), and primitive implementations.
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;

use crate::error::XformError;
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

impl<F: fmt::Debug, G: fmt::Debug, M> fmt::Debug for Compose<F, G, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Compose")
            .field("first", &self.first)
            .field("second", &self.second)
            .finish()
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

// ---- Scan ----

/// Running aggregate: each input updates internal state `S` and emits it downstream.
pub struct Scan<S, F> {
    /// Initial value of the running aggregate.
    pub init: S,
    /// Folding function: `(current_state, input) -> next_state`.
    pub f: F,
}

impl<S: fmt::Debug, F> fmt::Debug for Scan<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scan")
            .field("init", &self.init)
            .finish_non_exhaustive()
    }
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

impl<F> fmt::Debug for TakeWhile<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TakeWhile").finish_non_exhaustive()
    }
}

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

// ---- Chunk ----

/// Group consecutive inputs into fixed-size `Vec<A>` chunks.
///
/// Full chunks are emitted during `step`; any non-empty remainder is flushed in `complete`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Chunk(usize);

impl Chunk {
    /// Construct a `Chunk` transducer emitting chunks of length `size`.
    ///
    /// # Panics
    ///
    /// Panics if `size == 0`. Use [`Chunk::try_new`] for fallible construction.
    #[must_use]
    pub fn new(size: usize) -> Self {
        Self::try_new(size).expect("chunk size must be > 0")
    }

    /// Fallibly construct a `Chunk` transducer emitting chunks of length `size`.
    ///
    /// # Errors
    ///
    /// Returns [`XformError::InvalidChunkSize`] if `size == 0`.
    pub fn try_new(size: usize) -> Result<Self, XformError> {
        if size == 0 {
            return Err(XformError::InvalidChunkSize);
        }
        Ok(Self(size))
    }

    /// Return the configured chunk size.
    #[must_use]
    pub fn size(&self) -> usize {
        self.0
    }
}

#[doc(hidden)]
pub struct ChunkReducer<A, R> {
    size: usize,
    buf: Vec<A>,
    inner: R,
}

impl<A, R: Reducer<Vec<A>>> Reducer<A> for ChunkReducer<A, R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        self.buf.push(input);
        if self.buf.len() >= self.size {
            let chunk = core::mem::take(&mut self.buf);
            self.inner.step(acc, chunk)
        } else {
            Step::Continue(acc)
        }
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        let acc = if self.buf.is_empty() {
            acc
        } else {
            let rem = core::mem::take(&mut self.buf);
            self.inner.step(acc, rem).into_inner()
        };
        self.inner.complete(acc)
    }
}

impl<A> Transducer<Vec<A>, A> for Chunk {
    type Reducer<R: Reducer<Vec<A>>> = ChunkReducer<A, R>;

    fn apply<R: Reducer<Vec<A>>>(self, inner: R) -> Self::Reducer<R> {
        ChunkReducer {
            size: self.0,
            buf: Vec::with_capacity(self.0),
            inner,
        }
    }
}

// ---- Dedupe ----

/// Drop consecutive duplicate inputs (comparing via `PartialEq`).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Dedupe;

impl Dedupe {
    /// Construct a `Dedupe` transducer.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

#[doc(hidden)]
pub struct DedupeReducer<A, R> {
    last: Option<A>,
    inner: R,
}

impl<A: PartialEq + Clone, R: Reducer<A>> Reducer<A> for DedupeReducer<A, R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        if self.last.as_ref() == Some(&input) {
            Step::Continue(acc)
        } else {
            self.last = Some(input.clone());
            self.inner.step(acc, input)
        }
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A: PartialEq + Clone> Transducer<A, A> for Dedupe {
    type Reducer<R: Reducer<A>> = DedupeReducer<A, R>;

    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        DedupeReducer { last: None, inner }
    }
}

// ---- DedupeBy ----

/// Drop consecutive inputs whose extracted key (`F: FnMut(&A) -> K`) equals the previous key.
///
/// Unlike [`Dedupe`], `DedupeBy` never clones the item itself — only the extracted key is stored.
pub struct DedupeBy<F, K> {
    key_fn: F,
    _key: PhantomData<fn() -> K>,
}

impl<F, K> DedupeBy<F, K> {
    /// Construct a `DedupeBy` transducer from a key-extraction closure.
    pub fn new(key_fn: F) -> Self {
        Self {
            key_fn,
            _key: PhantomData,
        }
    }
}

impl<F, K> fmt::Debug for DedupeBy<F, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DedupeBy").finish_non_exhaustive()
    }
}

#[doc(hidden)]
pub struct DedupeByReducer<F, K, R> {
    key_fn: F,
    last_key: Option<K>,
    inner: R,
}

impl<A, K, F, R> Reducer<A> for DedupeByReducer<F, K, R>
where
    K: PartialEq,
    F: FnMut(&A) -> K,
    R: Reducer<A>,
{
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        let key = (self.key_fn)(&input);
        if self.last_key.as_ref() == Some(&key) {
            Step::Continue(acc)
        } else {
            self.last_key = Some(key);
            self.inner.step(acc, input)
        }
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A, K, F> Transducer<A, A> for DedupeBy<F, K>
where
    K: PartialEq,
    F: FnMut(&A) -> K,
{
    type Reducer<R: Reducer<A>> = DedupeByReducer<F, K, R>;

    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        DedupeByReducer {
            key_fn: self.key_fn,
            last_key: None,
            inner,
        }
    }
}

// ---- Window ----

/// Sliding window transducer: emits overlapping `Vec<A>` windows of length `size` once full.
///
/// Streams shorter than `size` emit nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window(usize);

impl Window {
    /// Construct a `Window` transducer with sliding window length `size`.
    ///
    /// # Panics
    ///
    /// Panics if `size == 0`. Use [`Window::try_new`] for fallible construction.
    #[must_use]
    pub fn new(size: usize) -> Self {
        Self::try_new(size).expect("window size must be > 0")
    }

    /// Fallibly construct a `Window` transducer with sliding window length `size`.
    ///
    /// # Errors
    ///
    /// Returns [`XformError::InvalidWindowSize`] if `size == 0`.
    pub fn try_new(size: usize) -> Result<Self, XformError> {
        if size == 0 {
            return Err(XformError::InvalidWindowSize);
        }
        Ok(Self(size))
    }

    /// Return the configured window size.
    #[must_use]
    pub fn size(&self) -> usize {
        self.0
    }
}

#[doc(hidden)]
pub struct WindowReducer<A, R> {
    size: usize,
    buf: VecDeque<A>,
    inner: R,
}

impl<A: Clone, R: Reducer<Vec<A>>> Reducer<A> for WindowReducer<A, R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        if self.buf.len() == self.size {
            self.buf.pop_front();
        }
        self.buf.push_back(input);
        if self.buf.len() == self.size {
            let window: Vec<A> = self.buf.iter().cloned().collect();
            self.inner.step(acc, window)
        } else {
            Step::Continue(acc)
        }
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A: Clone> Transducer<Vec<A>, A> for Window {
    type Reducer<R: Reducer<Vec<A>>> = WindowReducer<A, R>;

    fn apply<R: Reducer<Vec<A>>>(self, inner: R) -> Self::Reducer<R> {
        WindowReducer {
            size: self.0,
            buf: VecDeque::with_capacity(self.0),
            inner,
        }
    }
}

// ---- Skip ----

/// Discard the first `n` elements and pass all subsequent elements through unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Skip(pub usize);

impl Skip {
    /// Construct a `Skip` transducer discarding the first `n` elements.
    #[must_use]
    pub fn new(n: usize) -> Self {
        Self(n)
    }
}

#[doc(hidden)]
pub struct SkipReducer<R> {
    remaining: usize,
    inner: R,
}

impl<A, R: Reducer<A>> Reducer<A> for SkipReducer<R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        if self.remaining > 0 {
            self.remaining -= 1;
            Step::Continue(acc)
        } else {
            self.inner.step(acc, input)
        }
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A> Transducer<A, A> for Skip {
    type Reducer<R: Reducer<A>> = SkipReducer<R>;

    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        SkipReducer {
            remaining: self.0,
            inner,
        }
    }
}

// ---- SkipWhile ----

/// Discard leading elements while `pred(&item)` is `true`; pass the first failing element
/// and all subsequent elements through unchanged.
pub struct SkipWhile<F>(pub F);

impl<F> SkipWhile<F> {
    /// Construct a `SkipWhile` transducer from a predicate closure.
    pub fn new(pred: F) -> Self {
        Self(pred)
    }
}

impl<F> fmt::Debug for SkipWhile<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SkipWhile").finish_non_exhaustive()
    }
}

#[doc(hidden)]
pub struct SkipWhileReducer<F, R> {
    pred: F,
    skipping: bool,
    inner: R,
}

impl<A, F: FnMut(&A) -> bool, R: Reducer<A>> Reducer<A> for SkipWhileReducer<F, R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        if self.skipping {
            if (self.pred)(&input) {
                return Step::Continue(acc);
            }
            self.skipping = false;
        }
        self.inner.step(acc, input)
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A, F: FnMut(&A) -> bool> Transducer<A, A> for SkipWhile<F> {
    type Reducer<R: Reducer<A>> = SkipWhileReducer<F, R>;

    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        SkipWhileReducer {
            pred: self.0,
            skipping: true,
            inner,
        }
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

// ---- Enumerate ----

/// Pair each element with its 0-based index, emitting `(usize, A)`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Enumerate;

impl Enumerate {
    /// Construct an `Enumerate` transducer.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

#[doc(hidden)]
pub struct EnumerateReducer<R> {
    index: usize,
    inner: R,
}

impl<A, R: Reducer<(usize, A)>> Reducer<A> for EnumerateReducer<R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        let idx = self.index;
        self.index += 1;
        self.inner.step(acc, (idx, input))
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A> Transducer<(usize, A), A> for Enumerate {
    type Reducer<R: Reducer<(usize, A)>> = EnumerateReducer<R>;

    fn apply<R: Reducer<(usize, A)>>(self, inner: R) -> Self::Reducer<R> {
        EnumerateReducer { index: 0, inner }
    }
}

// ---- ZipReducer ----

/// Fan a single input to two independent reducers and return both results as a tuple.
///
/// Requires `A: Clone` to feed each item to both reducers independently.
/// Either `Done` signal terminates both.
#[derive(Debug, Clone)]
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

// ---- PartitionReducer ----

/// Zero-clone split reducer: routes each input by value to `r1` when `pred(&item)` is `true`,
/// or to `r2` when `false`.
///
/// Unlike [`ZipReducer`], `PartitionReducer` does **not** require `A: Clone`. Once either branch
/// returns `Step::Done`, subsequent items routed to that branch are dropped; overall reduction
/// terminates with `Step::Done` only once **both** branches are done.
pub struct PartitionReducer<P, R1, R2> {
    /// Predicate deciding whether an item is routed to `r1` (`true`) or `r2` (`false`).
    pub pred: P,
    /// Reducer receiving items where `pred(&item)` is `true`.
    pub r1: R1,
    /// Reducer receiving items where `pred(&item)` is `false`.
    pub r2: R2,
    r1_done: bool,
    r2_done: bool,
}

impl<P, R1, R2> PartitionReducer<P, R1, R2> {
    /// Construct a `PartitionReducer` routing items matching `pred` to `r1` and others to `r2`.
    pub fn new(pred: P, r1: R1, r2: R2) -> Self {
        Self {
            pred,
            r1,
            r2,
            r1_done: false,
            r2_done: false,
        }
    }
}

impl<P, R1: fmt::Debug, R2: fmt::Debug> fmt::Debug for PartitionReducer<P, R1, R2> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionReducer")
            .field("r1", &self.r1)
            .field("r2", &self.r2)
            .field("r1_done", &self.r1_done)
            .field("r2_done", &self.r2_done)
            .finish_non_exhaustive()
    }
}

impl<A, P, R1, R2> Reducer<A> for PartitionReducer<P, R1, R2>
where
    P: FnMut(&A) -> bool,
    R1: Reducer<A>,
    R2: Reducer<A>,
{
    type Result = (R1::Result, R2::Result);

    fn init(&self) -> (R1::Result, R2::Result) {
        (self.r1.init(), self.r2.init())
    }

    fn step(
        &mut self,
        (a1, a2): (R1::Result, R2::Result),
        item: A,
    ) -> Step<(R1::Result, R2::Result)> {
        if (self.pred)(&item) {
            if self.r1_done {
                return if self.r2_done {
                    Step::Done((a1, a2))
                } else {
                    Step::Continue((a1, a2))
                };
            }
            match self.r1.step(a1, item) {
                Step::Continue(a1) => Step::Continue((a1, a2)),
                Step::Done(a1) => {
                    self.r1_done = true;
                    if self.r2_done {
                        Step::Done((a1, a2))
                    } else {
                        Step::Continue((a1, a2))
                    }
                }
            }
        } else {
            if self.r2_done {
                return if self.r1_done {
                    Step::Done((a1, a2))
                } else {
                    Step::Continue((a1, a2))
                };
            }
            match self.r2.step(a2, item) {
                Step::Continue(a2) => Step::Continue((a1, a2)),
                Step::Done(a2) => {
                    self.r2_done = true;
                    if self.r1_done {
                        Step::Done((a1, a2))
                    } else {
                        Step::Continue((a1, a2))
                    }
                }
            }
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
        Chunk, ChunkReducer, Compose, Dedupe, DedupeBy, DedupeByReducer, DedupeReducer, Enumerate,
        EnumerateReducer, Filter, FilterMap, FilterMapReducer, FilterReducer, FlatMap,
        FlatMapReducer, Inspect, InspectReducer, Map, MapReducer, PartitionReducer, Scan,
        ScanReducer, Skip, SkipReducer, SkipWhile, SkipWhileReducer, Take, TakeReducer, TakeWhile,
        TakeWhileReducer, Window, WindowReducer, ZipReducer,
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

    impl Describe for Chunk {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Chunk", NodeKind::Stateful)
        }
    }

    impl<A, R: Describe> Describe for ChunkReducer<A, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Chunk", NodeKind::Stateful).with_children(vec![self.inner.describe()])
        }
    }

    impl Describe for Dedupe {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Dedupe", NodeKind::Stateful)
        }
    }

    impl<A, R: Describe> Describe for DedupeReducer<A, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Dedupe", NodeKind::Stateful).with_children(vec![self.inner.describe()])
        }
    }

    impl<F, K> Describe for DedupeBy<F, K> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("DedupeBy", NodeKind::Stateful)
        }
    }

    impl<F, K, R: Describe> Describe for DedupeByReducer<F, K, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("DedupeBy", NodeKind::Stateful)
                .with_children(vec![self.inner.describe()])
        }
    }

    impl Describe for Window {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Window", NodeKind::Stateful)
        }
    }

    impl<A, R: Describe> Describe for WindowReducer<A, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Window", NodeKind::Stateful).with_children(vec![self.inner.describe()])
        }
    }

    impl Describe for Skip {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Skip", NodeKind::Stateful)
        }
    }

    impl<R: Describe> Describe for SkipReducer<R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Skip", NodeKind::Stateful).with_children(vec![self.inner.describe()])
        }
    }

    impl<F> Describe for SkipWhile<F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("SkipWhile", NodeKind::Stateful)
        }
    }

    impl<F, R: Describe> Describe for SkipWhileReducer<F, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("SkipWhile", NodeKind::Stateful)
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

    impl Describe for Enumerate {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Enumerate", NodeKind::Stateful)
        }
    }

    impl<R: Describe> Describe for EnumerateReducer<R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Enumerate", NodeKind::Stateful)
                .with_children(vec![self.inner.describe()])
        }
    }

    impl<P, R1: Describe, R2: Describe> Describe for PartitionReducer<P, R1, R2> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("PartitionReducer", NodeKind::FanOut)
                .with_children(vec![self.r1.describe(), self.r2.describe()])
        }
    }
}
