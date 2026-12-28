//! Macro runtime storage, closure type-inference witnesses, and tuple reversal.

use core::future::Future;

/// Flat zero-overhead storage pairing right-nested captured closures (`ops`)
/// with hoisted mutable stage state (`state`).
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct Fused<Ops, State> {
    pub ops: Ops,
    pub state: State,
}

/// Returns the current monotonic [`std::time::Instant`], aligned with Tokio's virtual clock
/// when `feature = "tokio"` is active so `tokio::time::pause()` / `advance()` work
/// deterministically.
#[cfg(all(feature = "std", feature = "tokio"))]
#[doc(hidden)]
#[inline]
#[must_use]
pub fn now_instant() -> std::time::Instant {
    tokio::time::Instant::now().into_std()
}

/// Returns the current monotonic [`std::time::Instant`].
#[cfg(all(feature = "std", not(feature = "tokio")))]
#[doc(hidden)]
#[inline]
#[must_use]
pub fn now_instant() -> std::time::Instant {
    std::time::Instant::now()
}

/// Returns a typed `None` sub-iterator slot matching a `flat_map` closure's `IntoIter` type.
#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn none_iter_for<A, It, F>(_f: &F) -> Option<It::IntoIter>
where
    F: FnMut(A) -> It,
    It: IntoIterator,
{
    None
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_map<A, B, F>(f: F) -> F
where
    F: FnMut(A) -> B,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_filter<A, F>(f: F) -> F
where
    F: FnMut(&A) -> bool,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_take_while<A, F>(f: F) -> F
where
    F: FnMut(&A) -> bool,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_skip_while<A, F>(f: F) -> F
where
    F: FnMut(&A) -> bool,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_filter_map<A, B, F>(f: F) -> F
where
    F: FnMut(A) -> Option<B>,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_inspect<A, F>(f: F) -> F
where
    F: FnMut(&A),
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_try_map<Err, A, B, F>(f: F) -> F
where
    F: FnMut(A) -> Result<B, Err>,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_try_filter<Err, A, F>(f: F) -> F
where
    F: FnMut(&A) -> Result<bool, Err>,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_flat_map<A, It, F>(f: F) -> F
where
    F: FnMut(A) -> It,
    It: IntoIterator,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_scan<Acc, A, B, F>(f: F) -> F
where
    F: FnMut(&mut Acc, A) -> B,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_reduce<Acc, A, F>(f: F) -> F
where
    F: FnMut(&mut Acc, A),
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_map_async<A, B, Fut, F>(f: F) -> F
where
    F: FnMut(A) -> Fut + Send,
    Fut: Future<Output = B> + Send,
    B: Send,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_and_then_async<Err, A, B, Fut, F>(f: F) -> F
where
    F: FnMut(A) -> Fut + Send,
    Fut: Future<Output = Result<B, Err>> + Send,
    B: Send,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_filter_map_async<A, B, Fut, F>(f: F) -> F
where
    F: FnMut(A) -> Fut + Send,
    Fut: Future<Output = Option<B>> + Send,
    B: Send,
{
    f
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn check_try_filter_map_async<Err, A, B, Fut, F>(f: F) -> F
where
    F: FnMut(A) -> Fut + Send,
    Fut: Future<Output = Result<Option<B>, Err>> + Send,
    B: Send,
{
    f
}

/// Reverses a left-nested builder tuple `((((), A), B), C)` into a right-nested
/// `(A, (B, (C, ())))` tuple matching `@nested_ty` and `@slot`.
#[doc(hidden)]
pub trait RevInto<Acc> {
    type Out;
    fn rev_into(self, acc: Acc) -> Self::Out;
}

impl<Acc> RevInto<Acc> for () {
    type Out = Acc;

    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn rev_into(self, acc: Acc) -> Self::Out {
        acc
    }
}

impl<Init, Last, Acc> RevInto<Acc> for (Init, Last)
where
    Init: RevInto<(Last, Acc)>,
{
    type Out = Init::Out;

    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn rev_into(self, acc: Acc) -> Self::Out {
        self.0.rev_into((self.1, acc))
    }
}
