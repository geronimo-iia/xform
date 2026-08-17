/// Error type carried by a failed unit step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnitError {
    pub message: String,
}

impl UnitError {
    pub fn new(msg: impl Into<String>) -> Self {
        UnitError { message: msg.into() }
    }
}

/// The result of one unit step: carries state `S` and optional output `O`.
///
/// Variants:
/// - `Emit(S, O)` — step produced output; continue
/// - `Silent(S)` — step consumed input without producing output; continue
/// - `Done(S, Option<O>)` — step signals termination (with optional final output)
/// - `Fail(S, UnitError)` — step failed; error recovery possible via `or_else`
/// - `Yield(S)` — step requests suspension; scheduler resumes later
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnitResult<S, O> {
    Emit(S, O),
    Silent(S),
    Done(S, Option<O>),
    Fail(S, UnitError),
    Yield(S),
}

impl<S, O> UnitResult<S, O> {
    // --- Functor ---

    pub fn map<O2>(self, f: impl FnOnce(O) -> O2) -> UnitResult<S, O2> {
        match self {
            UnitResult::Emit(s, o) => UnitResult::Emit(s, f(o)),
            UnitResult::Silent(s) => UnitResult::Silent(s),
            UnitResult::Done(s, o) => UnitResult::Done(s, o.map(f)),
            UnitResult::Fail(s, e) => UnitResult::Fail(s, e),
            UnitResult::Yield(s) => UnitResult::Yield(s),
        }
    }

    pub fn map_state<S2>(self, f: impl FnOnce(S) -> S2) -> UnitResult<S2, O> {
        match self {
            UnitResult::Emit(s, o) => UnitResult::Emit(f(s), o),
            UnitResult::Silent(s) => UnitResult::Silent(f(s)),
            UnitResult::Done(s, o) => UnitResult::Done(f(s), o),
            UnitResult::Fail(s, e) => UnitResult::Fail(f(s), e),
            UnitResult::Yield(s) => UnitResult::Yield(f(s)),
        }
    }

    // --- Monad ---

    /// Chain: if this step emitted, feed state + output to `f`.
    /// Propagates Silent/Done/Fail/Yield unchanged.
    pub fn and_then<O2>(
        self,
        f: impl FnOnce(S, O) -> UnitResult<S, O2>,
    ) -> UnitResult<S, O2> {
        match self {
            UnitResult::Emit(s, o) => f(s, o),
            UnitResult::Silent(s) => UnitResult::Silent(s),
            UnitResult::Done(s, _) => UnitResult::Done(s, None),
            UnitResult::Fail(s, e) => UnitResult::Fail(s, e),
            UnitResult::Yield(s) => UnitResult::Yield(s),
        }
    }

    // --- MonadError ---

    /// Recover from failure (BT Selector semantics: try fallback on Failure).
    pub fn or_else(
        self,
        f: impl FnOnce(S, UnitError) -> UnitResult<S, O>,
    ) -> UnitResult<S, O> {
        match self {
            UnitResult::Fail(s, e) => f(s, e),
            other => other,
        }
    }

    // --- Utilities ---

    pub fn is_emit(&self) -> bool {
        matches!(self, UnitResult::Emit(_, _))
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, UnitResult::Done(_, _) | UnitResult::Fail(_, _))
    }

    pub fn state(&self) -> &S {
        match self {
            UnitResult::Emit(s, _)
            | UnitResult::Silent(s)
            | UnitResult::Done(s, _)
            | UnitResult::Fail(s, _)
            | UnitResult::Yield(s) => s,
        }
    }

    pub fn take_state(self) -> S {
        match self {
            UnitResult::Emit(s, _)
            | UnitResult::Silent(s)
            | UnitResult::Done(s, _)
            | UnitResult::Fail(s, _)
            | UnitResult::Yield(s) => s,
        }
    }
}
