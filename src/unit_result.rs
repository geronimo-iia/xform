//! `UnitResult` monad with `and_then`/`map`/`or_else`.

/// Error type carried by a failed unit step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnitError {
    /// Human-readable description of the failure.
    pub message: String,
}

impl UnitError {
    /// Construct a `UnitError` from any string-like value.
    pub fn new(msg: impl Into<String>) -> Self {
        UnitError {
            message: msg.into(),
        }
    }
}

/// The result of one unit step: carries state `S` and optional output `O`.
///
/// Variants:
/// - `Emit(S, O)` — step produced output; continue
/// - `Silent(S)` — step consumed input without producing output; continue
/// - `Done(S, Option<O>)` — step signals termination (with optional final output)
/// - `Fail(S, UnitError)` — step failed; error recovery possible via `or_else`
/// - `Yield(S, YieldToken)` — step suspends; scheduler resumes when token is signalled
/// - `FlatEmit(S, Vec<O>)` — step produced multiple outputs; use `flat_map_emit` to reduce
///
/// `PartialEq`: two `Yield` variants are equal iff their states are equal (token ignored).
/// `Clone`: clones the `YieldToken` (shared readiness flag — both clones see the resume).
pub enum UnitResult<S, O> {
    /// Step produced one output item; processing continues.
    Emit(S, O),
    /// Step consumed input without producing output; processing continues.
    Silent(S),
    /// Step signals end-of-stream; carries an optional final output.
    Done(S, Option<O>),
    /// Step failed; error recovery possible via `or_else`.
    Fail(S, UnitError),
    /// Step suspends until the scheduler signals the `YieldToken`.
    Yield(S, crate::scheduler::YieldToken),
    /// Step produced multiple output items; use `flat_map_emit` to reduce.
    FlatEmit(S, Vec<O>),
}

impl<S: Clone, O: Clone> Clone for UnitResult<S, O> {
    fn clone(&self) -> Self {
        match self {
            UnitResult::Emit(s, o) => UnitResult::Emit(s.clone(), o.clone()),
            UnitResult::Silent(s) => UnitResult::Silent(s.clone()),
            UnitResult::Done(s, o) => UnitResult::Done(s.clone(), o.clone()),
            UnitResult::Fail(s, e) => UnitResult::Fail(s.clone(), e.clone()),
            UnitResult::Yield(s, t) => UnitResult::Yield(s.clone(), t.clone()),
            UnitResult::FlatEmit(s, items) => UnitResult::FlatEmit(s.clone(), items.clone()),
        }
    }
}

impl<S: PartialEq, O: PartialEq> PartialEq for UnitResult<S, O> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (UnitResult::Emit(s1, o1), UnitResult::Emit(s2, o2)) => s1 == s2 && o1 == o2,
            (UnitResult::Silent(s1), UnitResult::Silent(s2)) => s1 == s2,
            (UnitResult::Done(s1, o1), UnitResult::Done(s2, o2)) => s1 == s2 && o1 == o2,
            (UnitResult::Fail(s1, e1), UnitResult::Fail(s2, e2)) => s1 == s2 && e1 == e2,
            (UnitResult::Yield(s1, _), UnitResult::Yield(s2, _)) => s1 == s2,
            (UnitResult::FlatEmit(s1, i1), UnitResult::FlatEmit(s2, i2)) => s1 == s2 && i1 == i2,
            _ => false,
        }
    }
}

impl<S: Eq, O: Eq> Eq for UnitResult<S, O> {}

impl<S: std::fmt::Debug, O: std::fmt::Debug> std::fmt::Debug for UnitResult<S, O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UnitResult::Emit(s, o) => write!(f, "Emit({s:?}, {o:?})"),
            UnitResult::Silent(s) => write!(f, "Silent({s:?})"),
            UnitResult::Done(s, o) => write!(f, "Done({s:?}, {o:?})"),
            UnitResult::Fail(s, e) => write!(f, "Fail({s:?}, {e:?})"),
            UnitResult::Yield(s, _) => write!(f, "Yield({s:?}, <token>)"),
            UnitResult::FlatEmit(s, items) => write!(f, "FlatEmit({s:?}, {items:?})"),
        }
    }
}

impl<S, O> UnitResult<S, O> {
    // --- Functor ---

    /// Map over the output value. Takes `Fn` (not `FnOnce`) to support `FlatEmit` items.
    pub fn map<O2>(self, f: impl Fn(O) -> O2) -> UnitResult<S, O2> {
        match self {
            UnitResult::Emit(s, o) => UnitResult::Emit(s, f(o)),
            UnitResult::Silent(s) => UnitResult::Silent(s),
            UnitResult::Done(s, o) => UnitResult::Done(s, o.map(f)),
            UnitResult::Fail(s, e) => UnitResult::Fail(s, e),
            UnitResult::Yield(s, t) => UnitResult::Yield(s, t),
            UnitResult::FlatEmit(s, items) => {
                UnitResult::FlatEmit(s, items.into_iter().map(f).collect())
            }
        }
    }

    /// Map the state component, preserving the variant and any carried output values.
    pub fn map_state<S2>(self, f: impl FnOnce(S) -> S2) -> UnitResult<S2, O> {
        match self {
            UnitResult::Emit(s, o) => UnitResult::Emit(f(s), o),
            UnitResult::Silent(s) => UnitResult::Silent(f(s)),
            UnitResult::Done(s, o) => UnitResult::Done(f(s), o),
            UnitResult::Fail(s, e) => UnitResult::Fail(f(s), e),
            UnitResult::Yield(s, t) => UnitResult::Yield(f(s), t),
            UnitResult::FlatEmit(s, items) => UnitResult::FlatEmit(f(s), items),
        }
    }

    // --- Monad ---

    /// Chain: if this step emitted, feed state + output to `f`.
    /// Propagates Silent/Done/Fail/Yield/FlatEmit unchanged.
    pub fn and_then<O2>(self, f: impl FnOnce(S, O) -> UnitResult<S, O2>) -> UnitResult<S, O2> {
        match self {
            UnitResult::Emit(s, o) => f(s, o),
            UnitResult::Silent(s) => UnitResult::Silent(s),
            UnitResult::Done(s, _) => UnitResult::Done(s, None),
            UnitResult::Fail(s, e) => UnitResult::Fail(s, e),
            UnitResult::Yield(s, t) => UnitResult::Yield(s, t),
            // FlatEmit is not a single Emit — caller must use flat_map_emit to reduce first.
            UnitResult::FlatEmit(s, _) => UnitResult::Silent(s),
        }
    }

    // --- MonadError ---

    /// Recover from failure (BT Selector semantics: try fallback on Failure).
    pub fn or_else(self, f: impl FnOnce(S, UnitError) -> UnitResult<S, O>) -> UnitResult<S, O> {
        match self {
            UnitResult::Fail(s, e) => f(s, e),
            other => other,
        }
    }

    // --- FlatEmit ---

    /// Reduce a `FlatEmit` (or single `Emit`) into a new `UnitResult` via `f(state, items)`.
    /// Other variants pass through unchanged.
    pub fn flat_map_emit<O2>(
        self,
        f: impl FnOnce(S, Vec<O>) -> UnitResult<S, O2>,
    ) -> UnitResult<S, O2> {
        match self {
            UnitResult::FlatEmit(s, items) => f(s, items),
            UnitResult::Emit(s, o) => f(s, vec![o]),
            UnitResult::Silent(s) => UnitResult::Silent(s),
            UnitResult::Done(s, _) => UnitResult::Done(s, None),
            UnitResult::Fail(s, e) => UnitResult::Fail(s, e),
            UnitResult::Yield(s, t) => UnitResult::Yield(s, t),
        }
    }

    // --- Utilities ---

    /// Returns `true` if the variant is `Emit`.
    pub fn is_emit(&self) -> bool {
        matches!(self, UnitResult::Emit(_, _))
    }

    /// Returns `true` if the variant is `FlatEmit`.
    pub fn is_flat_emit(&self) -> bool {
        matches!(self, UnitResult::FlatEmit(_, _))
    }

    /// Returns `true` if the variant is `Done` or `Fail`.
    pub fn is_terminal(&self) -> bool {
        matches!(self, UnitResult::Done(_, _) | UnitResult::Fail(_, _))
    }

    /// Borrow the state component without consuming the value.
    pub fn state(&self) -> &S {
        match self {
            UnitResult::Emit(s, _)
            | UnitResult::Silent(s)
            | UnitResult::Done(s, _)
            | UnitResult::Fail(s, _)
            | UnitResult::Yield(s, _)
            | UnitResult::FlatEmit(s, _) => s,
        }
    }

    /// Consume the value and return the state component.
    pub fn take_state(self) -> S {
        match self {
            UnitResult::Emit(s, _)
            | UnitResult::Silent(s)
            | UnitResult::Done(s, _)
            | UnitResult::Fail(s, _)
            | UnitResult::Yield(s, _)
            | UnitResult::FlatEmit(s, _) => s,
        }
    }
}
