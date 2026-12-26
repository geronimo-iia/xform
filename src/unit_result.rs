//! `UnitResult` monad with `and_then`/`map`/`or_else`.

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;

/// Error type carried by a failed unit step by default.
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

impl fmt::Display for UnitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl core::error::Error for UnitError {}

/// The result of one unit step: carries state `S`, optional output `O`, and error `E`.
///
/// Variants:
/// - `Emit(S, O)` — step produced output; continue
/// - `Silent(S)` — step consumed input without producing output; continue
/// - `Done(S, Option<O>)` — step signals termination (with optional final output)
/// - `Fail(S, E)` — step failed; error recovery possible via `or_else`
/// - `Yield(S, YieldToken)` — step suspends; scheduler resumes when token is signalled
/// - `FlatEmit(S, Vec<O>)` — step produced multiple outputs; use `flat_map_emit` to reduce
///
/// `PartialEq`: two `Yield` variants are equal iff their states are equal (token ignored).
/// `Clone`: clones the `YieldToken` (shared readiness flag — both clones see the resume).
pub enum UnitResult<S, O, E = UnitError> {
    /// Step produced one output item; processing continues.
    Emit(S, O),
    /// Step consumed input without producing output; processing continues.
    Silent(S),
    /// Step signals end-of-stream; carries an optional final output.
    Done(S, Option<O>),
    /// Step failed; error recovery possible via `or_else`.
    Fail(S, E),
    /// Step suspends until the scheduler signals the `YieldToken`.
    Yield(S, crate::scheduler::YieldToken),
    /// Step produced multiple output items; use `flat_map_emit` to reduce.
    FlatEmit(S, Vec<O>),
}

impl<S: Clone, O: Clone, E: Clone> Clone for UnitResult<S, O, E> {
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

impl<S: PartialEq, O: PartialEq, E: PartialEq> PartialEq for UnitResult<S, O, E> {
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

impl<S: Eq, O: Eq, E: Eq> Eq for UnitResult<S, O, E> {}

impl<S: fmt::Debug, O: fmt::Debug, E: fmt::Debug> fmt::Debug for UnitResult<S, O, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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

impl<S, O, E> UnitResult<S, O, E> {
    // --- Functor ---

    /// Map over the output value(s). Takes `FnMut` to support `FlatEmit` items.
    pub fn map<O2>(self, mut f: impl FnMut(O) -> O2) -> UnitResult<S, O2, E> {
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
    pub fn map_state<S2>(self, f: impl FnOnce(S) -> S2) -> UnitResult<S2, O, E> {
        match self {
            UnitResult::Emit(s, o) => UnitResult::Emit(f(s), o),
            UnitResult::Silent(s) => UnitResult::Silent(f(s)),
            UnitResult::Done(s, o) => UnitResult::Done(f(s), o),
            UnitResult::Fail(s, e) => UnitResult::Fail(f(s), e),
            UnitResult::Yield(s, t) => UnitResult::Yield(f(s), t),
            UnitResult::FlatEmit(s, items) => UnitResult::FlatEmit(f(s), items),
        }
    }

    /// Map the error component, preserving all non-`Fail` variants unchanged.
    pub fn map_err<E2>(self, f: impl FnOnce(E) -> E2) -> UnitResult<S, O, E2> {
        match self {
            UnitResult::Emit(s, o) => UnitResult::Emit(s, o),
            UnitResult::Silent(s) => UnitResult::Silent(s),
            UnitResult::Done(s, o) => UnitResult::Done(s, o),
            UnitResult::Fail(s, e) => UnitResult::Fail(s, f(e)),
            UnitResult::Yield(s, t) => UnitResult::Yield(s, t),
            UnitResult::FlatEmit(s, items) => UnitResult::FlatEmit(s, items),
        }
    }

    // --- Monad ---

    /// Single-`Emit` bind: if this step emitted a single item, feed state + output to `f`.
    ///
    /// Propagates `Silent`, `Fail`, and `Yield` unchanged. `Done(s, _)` becomes `Done(s, None)`
    /// because the output type changes from `O` to `O2`; `FlatEmit(s, _)` becomes `Silent(s)`
    /// (use [`UnitResult::flat_map_emit`] to bind multi-item emissions).
    pub fn and_then<O2>(
        self,
        f: impl FnOnce(S, O) -> UnitResult<S, O2, E>,
    ) -> UnitResult<S, O2, E> {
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

    /// Recover from failure (BT Selector semantics: try fallback on `Fail`),
    /// preserving the error type `E` so terminal recoveries (`Emit`, `Silent`, `Done`)
    /// infer `E` without extra type annotations.
    ///
    /// To change the error type during recovery, see [`UnitResult::or_else_err`].
    pub fn or_else(self, f: impl FnOnce(S, E) -> UnitResult<S, O, E>) -> UnitResult<S, O, E> {
        match self {
            UnitResult::Fail(s, e) => f(s, e),
            other => other,
        }
    }

    /// Recover from failure while converting the error type from `E` to `E2`
    /// (for example, to `core::convert::Infallible` after infallible recovery).
    pub fn or_else_err<E2>(
        self,
        f: impl FnOnce(S, E) -> UnitResult<S, O, E2>,
    ) -> UnitResult<S, O, E2> {
        match self {
            UnitResult::Emit(s, o) => UnitResult::Emit(s, o),
            UnitResult::Silent(s) => UnitResult::Silent(s),
            UnitResult::Done(s, o) => UnitResult::Done(s, o),
            UnitResult::Fail(s, e) => f(s, e),
            UnitResult::Yield(s, t) => UnitResult::Yield(s, t),
            UnitResult::FlatEmit(s, items) => UnitResult::FlatEmit(s, items),
        }
    }

    // --- FlatEmit ---

    /// Reduce a `FlatEmit` (or single `Emit`) into a new `UnitResult` via `f(state, items)`.
    /// Other variants pass through unchanged.
    pub fn flat_map_emit<O2>(
        self,
        f: impl FnOnce(S, Vec<O>) -> UnitResult<S, O2, E>,
    ) -> UnitResult<S, O2, E> {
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
