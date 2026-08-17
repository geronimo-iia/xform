/// Terminal/continue signal for reactive (observable-style) step functions.
///
/// Extends `Step<S>` with an `Error` variant — maps to the Rx `on_error` terminal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reaction<S, E> {
    Continue(S),
    Error(S, E),
    Done(S),
}

impl<S, E> Reaction<S, E> {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Reaction::Error(_, _) | Reaction::Done(_))
    }

    pub fn take_state(self) -> S {
        match self {
            Reaction::Continue(s) | Reaction::Error(s, _) | Reaction::Done(s) => s,
        }
    }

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
    type State;

    fn init(&self) -> Self::State;
    fn step(&mut self, state: Self::State, input: A) -> Reaction<Self::State, E>;
    fn complete(&mut self, state: Self::State) -> Self::State;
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
