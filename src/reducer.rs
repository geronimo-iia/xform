//! Core reducing protocol: `Step`, `Reducer`, `transduce`.

/// Signals whether reduction should continue or terminate early.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step<R> {
    /// Keep reducing; carries the updated accumulator.
    Continue(R),
    /// Stop after this input; carries the final accumulator.
    Done(R),
}

impl<R> Step<R> {
    /// Map the inner accumulator value, preserving the `Continue`/`Done` variant.
    pub fn map<R2>(self, f: impl FnOnce(R) -> R2) -> Step<R2> {
        match self {
            Step::Continue(r) => Step::Continue(f(r)),
            Step::Done(r) => Step::Done(f(r)),
        }
    }

    /// Returns `true` if the step signals early termination.
    pub fn is_done(&self) -> bool {
        matches!(self, Step::Done(_))
    }

    /// Consume the step and return the inner accumulator regardless of variant.
    pub fn into_inner(self) -> R {
        match self {
            Step::Continue(r) | Step::Done(r) => r,
        }
    }
}

/// A reducing function over inputs of type `A`, accumulating into `Self::Result`.
///
/// Three-phase protocol:
/// - `init` — produce the initial accumulator
/// - `step` — process one input, return updated accumulator (and whether to terminate)
/// - `complete` — flush any buffered state and return the final accumulator
pub trait Reducer<A> {
    /// The accumulated result type.
    type Result;

    /// Construct the initial accumulator before the first input.
    fn init(&self) -> Self::Result;
    /// Process one input; return `Continue` to keep going or `Done` for early termination.
    fn step(&mut self, acc: Self::Result, input: A) -> Step<Self::Result>;
    /// Flush any buffered state and return the final result after all inputs.
    fn complete(&mut self, acc: Self::Result) -> Self::Result;
}

/// Drive a reducer over an iterator.
pub fn transduce<A, R: Reducer<A>>(
    mut reducer: R,
    input: impl IntoIterator<Item = A>,
) -> R::Result {
    let mut acc = reducer.init();
    for item in input {
        match reducer.step(acc, item) {
            Step::Continue(a) => acc = a,
            Step::Done(a) => return reducer.complete(a),
        }
    }
    reducer.complete(acc)
}
