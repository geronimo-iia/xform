use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;

use super::Transducer;
use crate::error::XformError;
use crate::reducer::{Reducer, Step};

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

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;
    use core::any::type_name;

    use super::{
        Chunk, ChunkReducer, Dedupe, DedupeBy, DedupeByReducer, DedupeReducer, Enumerate,
        EnumerateReducer, Scan, ScanReducer, Skip, SkipReducer, SkipWhile, SkipWhileReducer,
        Window, WindowReducer,
    };
    use crate::describe::{Describe, Descriptor, NodeKind};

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
}
