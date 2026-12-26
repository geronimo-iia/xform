//! Reactive step protocol: `Reaction`, `ReactiveStep`, `reactive_transduce`,
//! `TransducerReactive`, `TimedInput`, `Debounce`, `Throttle`, and `async_reactive_transduce`.

use core::fmt;
use core::marker::PhantomData;

use crate::reducer::{Reducer, Step};
use crate::transducer::Transducer;

/// Terminal/continue signal for reactive (observable-style) step functions.
///
/// Extends `Step<S>` with an `Error` variant — maps to the Rx `on_error` terminal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reaction<S, E> {
    /// Step produced output; continue processing.
    Continue(S),
    /// Step encountered an error; triggers `on_error` recovery.
    Error(S, E),
    /// Step signals end-of-stream; triggers `complete`.
    Done(S),
}

impl<S, E> Reaction<S, E> {
    /// Returns `true` if the reaction is `Error` or `Done`.
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        matches!(self, Reaction::Error(_, _) | Reaction::Done(_))
    }

    /// Consume the reaction and return the inner state.
    pub fn take_state(self) -> S {
        match self {
            Reaction::Continue(s) | Reaction::Error(s, _) | Reaction::Done(s) => s,
        }
    }

    /// Map the state component, preserving the variant and any carried values.
    pub fn map_state<S2>(self, f: impl FnOnce(S) -> S2) -> Reaction<S2, E> {
        match self {
            Reaction::Continue(s) => Reaction::Continue(f(s)),
            Reaction::Error(s, e) => Reaction::Error(f(s), e),
            Reaction::Done(s) => Reaction::Done(f(s)),
        }
    }
}

/// A reactive step function: like `Reducer` but with an explicit error terminal.
///
/// Maps to the Rx observer protocol:
/// - `step` ← `on_next`
/// - `on_error` ← `on_error`
/// - `complete` ← `on_complete`
pub trait ReactiveStep<A, E> {
    /// Owned state threaded through each reactive step.
    type State;

    /// Construct the initial state.
    fn init(&self) -> Self::State;
    /// Process one input; return a `Reaction`.
    fn step(&mut self, state: Self::State, input: A) -> Reaction<Self::State, E>;
    /// Finalise state after the last item.
    fn complete(&mut self, state: Self::State) -> Self::State;
    /// Called when the source emits an error; allows graceful state recovery.
    fn on_error(&mut self, state: Self::State, err: E) -> Self::State;
}

/// Drive a `ReactiveStep` over an iterator of `Result<A, E>`.
///
/// `Ok(a)` calls `step`; `Err(e)` calls `on_error` and stops immediately.
/// Clean exhaustion calls `complete`.
pub fn reactive_transduce<A, E, R>(
    mut r: R,
    input: impl IntoIterator<Item = Result<A, E>>,
) -> R::State
where
    R: ReactiveStep<A, E>,
{
    let mut state = r.init();
    for item in input {
        match item {
            Ok(a) => match r.step(state, a) {
                Reaction::Continue(s) => state = s,
                Reaction::Done(s) => return r.complete(s),
                Reaction::Error(s, e) => return r.on_error(s, e),
            },
            Err(e) => return r.on_error(state, e),
        }
    }
    r.complete(state)
}

/// Drive a [`ReactiveStep`] over an async [`futures_core::Stream`] of `Result<A, E>`
/// (feature `async`).
///
/// Pins the stream on the stack via `core::pin::pin!` (zero heap allocation).
/// `Ok(a)` calls `step`; `Err(e)` calls `on_error` and stops immediately.
/// Clean exhaustion calls `complete`.
#[cfg(feature = "async")]
pub async fn async_reactive_transduce<A, E, R, S>(mut r: R, stream: S) -> R::State
where
    R: ReactiveStep<A, E>,
    S: futures_core::Stream<Item = Result<A, E>>,
{
    let mut stream = core::pin::pin!(stream);
    let mut state = r.init();
    while let Some(item) = core::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
        match item {
            Ok(a) => match r.step(state, a) {
                Reaction::Continue(s) => state = s,
                Reaction::Done(s) => return r.complete(s),
                Reaction::Error(s, e) => return r.on_error(s, e),
            },
            Err(e) => return r.on_error(state, e),
        }
    }
    r.complete(state)
}

// ---- TransducerReactive ----

/// Default error handler for [`TransducerReactive`]: preserves the accumulated state unchanged
/// when an error is encountered.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DefaultErrorHandler;

/// Error-handling strategy used by [`TransducerReactive`] on [`ReactiveStep::on_error`].
pub trait OnError<S, E> {
    /// Handle error `err` with current accumulated `state`, returning the recovered state.
    fn handle(&mut self, state: S, err: E) -> S;
}

impl<S, E> OnError<S, E> for DefaultErrorHandler {
    fn handle(&mut self, state: S, _err: E) -> S {
        state
    }
}

impl<S, E, F: FnMut(S, E) -> S> OnError<S, E> for F {
    fn handle(&mut self, state: S, err: E) -> S {
        (self)(state, err)
    }
}

/// Adapts any [`Reducer<A>`] (including composed transducer pipelines) into a
/// [`ReactiveStep<A, E>`].
///
/// - `step` forwards to [`Reducer::step`] (`Step::Continue` → `Reaction::Continue`,
///   `Step::Done` → `Reaction::Done`).
/// - `complete` forwards to [`Reducer::complete`].
/// - `on_error` invokes `on_err` (defaults to [`DefaultErrorHandler`], returning the accumulated
///   state unchanged).
pub struct TransducerReactive<R, E, F = DefaultErrorHandler> {
    /// Underlying reducer or transducer pipeline.
    pub reducer: R,
    /// Error handler called by [`ReactiveStep::on_error`].
    pub on_err: F,
    _err: PhantomData<fn(E)>,
}

impl<R, E> TransducerReactive<R, E, DefaultErrorHandler> {
    /// Adapt `reducer` into a [`ReactiveStep`] whose `on_error` preserves accumulated state.
    pub fn new(reducer: R) -> Self {
        Self {
            reducer,
            on_err: DefaultErrorHandler,
            _err: PhantomData,
        }
    }
}

impl<R, E, F> TransducerReactive<R, E, F> {
    /// Adapt `reducer` into a [`ReactiveStep`] with a custom `on_err` handler closure.
    pub fn with_on_error(reducer: R, on_err: F) -> Self {
        Self {
            reducer,
            on_err,
            _err: PhantomData,
        }
    }

    /// Consume the adapter and return the underlying reducer.
    pub fn into_inner(self) -> R {
        self.reducer
    }
}

impl<R: fmt::Debug, E, F> fmt::Debug for TransducerReactive<R, E, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransducerReactive")
            .field("reducer", &self.reducer)
            .finish_non_exhaustive()
    }
}

impl<A, E, R, F> ReactiveStep<A, E> for TransducerReactive<R, E, F>
where
    R: Reducer<A>,
    F: OnError<R::Result, E>,
{
    type State = R::Result;

    fn init(&self) -> R::Result {
        self.reducer.init()
    }

    fn step(&mut self, state: R::Result, input: A) -> Reaction<R::Result, E> {
        match self.reducer.step(state, input) {
            Step::Continue(s) => Reaction::Continue(s),
            Step::Done(s) => Reaction::Done(s),
        }
    }

    fn complete(&mut self, state: R::Result) -> R::Result {
        self.reducer.complete(state)
    }

    fn on_error(&mut self, state: R::Result, err: E) -> R::Result {
        self.on_err.handle(state, err)
    }
}

// ---- TimedInput, Debounce & Throttle ----

/// Pure time-abstracted input stream element for deterministic temporal transducers.
///
/// Separating logical clock ticks (`Tick`) from data arrivals (`Value`) lets temporal
/// operators like [`Debounce`] and [`Throttle`] remain pure, runtime-agnostic, `#![no_std]`,
/// and deterministically testable without real timers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimedInput<A> {
    /// A data item arrived.
    Value(A),
    /// One logical clock tick elapsed.
    Tick,
}

/// Pure debounce transducer over [`TimedInput<A>`].
///
/// Buffers the most recent [`TimedInput::Value`] and emits it once `ticks` consecutive
/// [`TimedInput::Tick`]s arrive without another value. Any buffered value remaining when
/// the stream ends is flushed in [`Reducer::complete`].
///
/// When `ticks == 0`, every [`TimedInput::Value`] is emitted immediately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Debounce {
    ticks: usize,
}

impl Debounce {
    /// Construct a `Debounce` transducer requiring `ticks` quiet ticks before emitting.
    #[must_use]
    pub fn new(ticks: usize) -> Self {
        Self { ticks }
    }

    /// Return the configured quiet-tick threshold.
    #[must_use]
    pub fn ticks(&self) -> usize {
        self.ticks
    }
}

#[doc(hidden)]
pub struct DebounceReducer<A, R> {
    ticks: usize,
    pending: Option<A>,
    quiet_ticks: usize,
    inner: R,
}

impl<A, R: Reducer<A>> Reducer<TimedInput<A>> for DebounceReducer<A, R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: TimedInput<A>) -> Step<R::Result> {
        match input {
            TimedInput::Value(v) => {
                if self.ticks == 0 {
                    return self.inner.step(acc, v);
                }
                self.pending = Some(v);
                self.quiet_ticks = 0;
                Step::Continue(acc)
            }
            TimedInput::Tick => {
                if self.pending.is_some() {
                    self.quiet_ticks += 1;
                    if self.quiet_ticks >= self.ticks {
                        let v = self
                            .pending
                            .take()
                            .expect("pending value present when checked");
                        self.quiet_ticks = 0;
                        return self.inner.step(acc, v);
                    }
                }
                Step::Continue(acc)
            }
        }
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        let acc = match self.pending.take() {
            Some(v) => self.inner.step(acc, v).into_inner(),
            None => acc,
        };
        self.quiet_ticks = 0;
        self.inner.complete(acc)
    }
}

impl<A> Transducer<A, TimedInput<A>> for Debounce {
    type Reducer<R: Reducer<A>> = DebounceReducer<A, R>;

    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        DebounceReducer {
            ticks: self.ticks,
            pending: None,
            quiet_ticks: 0,
            inner,
        }
    }
}

/// Pure leading-edge throttle transducer over [`TimedInput<A>`].
///
/// Emits the first [`TimedInput::Value`] immediately, then suppresses subsequent values until
/// `ticks` [`TimedInput::Tick`]s have elapsed. When `ticks == 0`, all values pass through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Throttle {
    ticks: usize,
}

impl Throttle {
    /// Construct a `Throttle` transducer suppressing values for `ticks` ticks after each emission.
    #[must_use]
    pub fn new(ticks: usize) -> Self {
        Self { ticks }
    }

    /// Return the configured cooldown window in ticks.
    #[must_use]
    pub fn ticks(&self) -> usize {
        self.ticks
    }
}

#[doc(hidden)]
pub struct ThrottleReducer<R> {
    ticks: usize,
    cooldown: usize,
    inner: R,
}

impl<A, R: Reducer<A>> Reducer<TimedInput<A>> for ThrottleReducer<R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, input: TimedInput<A>) -> Step<R::Result> {
        match input {
            TimedInput::Value(v) => {
                if self.cooldown == 0 {
                    self.cooldown = self.ticks;
                    self.inner.step(acc, v)
                } else {
                    Step::Continue(acc)
                }
            }
            TimedInput::Tick => {
                self.cooldown = self.cooldown.saturating_sub(1);
                Step::Continue(acc)
            }
        }
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A> Transducer<A, TimedInput<A>> for Throttle {
    type Reducer<R: Reducer<A>> = ThrottleReducer<R>;

    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        ThrottleReducer {
            ticks: self.ticks,
            cooldown: 0,
            inner,
        }
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;

    use super::{Debounce, DebounceReducer, Throttle, ThrottleReducer, TransducerReactive};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<R: Describe, E, F> Describe for TransducerReactive<R, E, F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("TransducerReactive", NodeKind::Decorator)
                .with_children(vec![self.reducer.describe()])
        }
    }

    impl Describe for Debounce {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Debounce", NodeKind::Stateful)
        }
    }

    impl<A, R: Describe> Describe for DebounceReducer<A, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Debounce", NodeKind::Stateful)
                .with_children(vec![self.inner.describe()])
        }
    }

    impl Describe for Throttle {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Throttle", NodeKind::Stateful)
        }
    }

    impl<R: Describe> Describe for ThrottleReducer<R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Throttle", NodeKind::Stateful)
                .with_children(vec![self.inner.describe()])
        }
    }
}
