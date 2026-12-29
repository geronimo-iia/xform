//! Left-to-right method-chained builder for fused pipelines.

use alloc::vec::Vec;
use core::future::Future;
use core::marker::PhantomData;

use super::fused::{
    Fused, RevInto, check_and_then_async, check_filter, check_filter_map, check_filter_map_async,
    check_flat_map, check_inspect, check_map, check_map_async, check_reduce, check_scan,
    check_skip_while, check_take_while, check_try_filter, check_try_filter_map_async,
    check_try_map, none_iter_for,
};

/// Left-to-right method-chained builder giving closures concrete parameter types at every stage
/// (just like `Iterator` combinator chains) before producing a right-nested [`Fused`] layout.
#[doc(hidden)]
pub struct FusedBuilder<In, Cur, Err, Ops, State> {
    ops: Ops,
    state: State,
    _marker: PhantomData<fn(In) -> (Cur, Err)>,
}

impl<In, Err> FusedBuilder<In, In, Err, (), ()> {
    #[inline(always)]
    #[allow(clippy::inline_always)]
    #[must_use]
    pub const fn new() -> Self {
        Self {
            ops: (),
            state: (),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    #[must_use]
    pub const fn from_marker(_m: PhantomData<fn() -> (In, Err)>) -> Self {
        Self::new()
    }
}

impl<In, Err> Default for FusedBuilder<In, In, Err, (), ()> {
    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn default() -> Self {
        Self::new()
    }
}

#[allow(clippy::type_complexity)]
impl<In, Cur, Err, Ops, State> FusedBuilder<In, Cur, Err, Ops, State> {
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn map<Next, F>(self, f: F) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Next,
    {
        let f = check_map::<Cur, Next, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn filter<F>(self, f: F) -> FusedBuilder<In, Cur, Err, (Ops, F), State>
    where
        F: FnMut(&Cur) -> bool,
    {
        let f = check_filter::<Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn filter_map<Next, F>(self, f: F) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Option<Next>,
    {
        let f = check_filter_map::<Cur, Next, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn inspect<F>(self, f: F) -> FusedBuilder<In, Cur, Err, (Ops, F), State>
    where
        F: FnMut(&Cur),
    {
        let f = check_inspect::<Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn try_map<Next, F>(self, f: F) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Result<Next, Err>,
    {
        let f = check_try_map::<Err, Cur, Next, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn try_filter<F>(self, f: F) -> FusedBuilder<In, Cur, Err, (Ops, F), State>
    where
        F: FnMut(&Cur) -> Result<bool, Err>,
    {
        let f = check_try_filter::<Err, Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn flat_map<It, F>(
        self,
        f: F,
    ) -> FusedBuilder<In, It::Item, Err, (Ops, F), (State, Option<It::IntoIter>)>
    where
        F: FnMut(Cur) -> It,
        It: IntoIterator,
    {
        let f = check_flat_map::<Cur, It, F>(f);
        let slot = none_iter_for::<Cur, It, F>(&f);
        FusedBuilder {
            ops: (self.ops, f),
            state: (self.state, slot),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn flatten(self) -> FusedBuilder<In, Cur::Item, Err, Ops, (State, Option<Cur::IntoIter>)>
    where
        Cur: IntoIterator,
    {
        FusedBuilder {
            ops: self.ops,
            state: (self.state, None),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn take(self, n: usize) -> FusedBuilder<In, Cur, Err, Ops, (State, usize)> {
        FusedBuilder {
            ops: self.ops,
            state: (self.state, n),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn skip(self, n: usize) -> FusedBuilder<In, Cur, Err, Ops, (State, usize)> {
        FusedBuilder {
            ops: self.ops,
            state: (self.state, n),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn take_while<F>(self, f: F) -> FusedBuilder<In, Cur, Err, (Ops, F), (State, bool)>
    where
        F: FnMut(&Cur) -> bool,
    {
        let f = check_take_while::<Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: (self.state, true),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn skip_while<F>(self, f: F) -> FusedBuilder<In, Cur, Err, (Ops, F), (State, bool)>
    where
        F: FnMut(&Cur) -> bool,
    {
        let f = check_skip_while::<Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: (self.state, true),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn enumerate(self) -> FusedBuilder<In, (usize, Cur), Err, Ops, (State, usize)> {
        FusedBuilder {
            ops: self.ops,
            state: (self.state, 0),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn dedup(self) -> FusedBuilder<In, Cur, Err, Ops, (State, Option<Cur>)>
    where
        Cur: PartialEq + Clone,
    {
        FusedBuilder {
            ops: self.ops,
            state: (self.state, None),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn scan<Acc, Next, F>(
        self,
        init: Acc,
        f: F,
    ) -> FusedBuilder<In, Next, Err, (Ops, F), (State, Acc)>
    where
        F: FnMut(&mut Acc, Cur) -> Next,
    {
        let f = check_scan::<Acc, Cur, Next, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: (self.state, init),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn reduce<Acc, F>(
        self,
        init: Acc,
        f: F,
    ) -> FusedBuilder<In, Acc, Err, (Ops, F), (State, Option<Acc>)>
    where
        F: FnMut(&mut Acc, Cur),
    {
        let f = check_reduce::<Acc, Cur, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: (self.state, Some(init)),
            _marker: PhantomData,
        }
    }
}

#[allow(clippy::type_complexity)]
impl<In, Cur, Err, Ops, State> FusedBuilder<In, Cur, Err, Ops, State> {
    /// Appends a fixed-size `chunk(n)` stage that flushes partial remainders on completion.
    ///
    /// # Panics
    ///
    /// Panics if `n == 0`.
    #[track_caller]
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn chunk(
        self,
        n: usize,
    ) -> FusedBuilder<In, Vec<Cur>, Err, (Ops, usize), (State, Option<Vec<Cur>>)> {
        assert!(n > 0, "xform!: chunk(n) requires n > 0");
        FusedBuilder {
            ops: (self.ops, n),
            state: (self.state, Some(Vec::new())),
            _marker: PhantomData,
        }
    }

    /// Appends a fixed-size `batch(n)` stage that drops partial remainders on completion.
    ///
    /// # Panics
    ///
    /// Panics if `n == 0`.
    #[track_caller]
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn batch(
        self,
        n: usize,
    ) -> FusedBuilder<In, Vec<Cur>, Err, (Ops, usize), (State, Vec<Cur>)> {
        assert!(n > 0, "xform!: batch(n) requires n > 0");
        FusedBuilder {
            ops: (self.ops, n),
            state: (self.state, Vec::new()),
            _marker: PhantomData,
        }
    }

    /// Appends a time-windowed `chunk_timeout(n, dur)` stage that flushes partial batches once
    /// `dur` elapses since the first buffered item, when `n` items accumulate, or on final flush.
    ///
    /// # Panics
    ///
    /// Panics if `n == 0`.
    #[cfg(feature = "std")]
    #[track_caller]
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn chunk_timeout(
        self,
        n: usize,
        dur: std::time::Duration,
    ) -> FusedBuilder<
        In,
        Vec<Cur>,
        Err,
        (Ops, usize),
        (
            State,
            (
                Option<Vec<Cur>>,
                std::time::Duration,
                Option<std::time::Instant>,
            ),
        ),
    > {
        assert!(n > 0, "xform!: chunk_timeout(n, dur) requires n > 0");
        FusedBuilder {
            ops: (self.ops, n),
            state: (self.state, (Some(Vec::new()), dur, None)),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn map_async<Next, Fut, F>(self, f: F) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Fut + Send,
        Fut: Future<Output = Next> + Send,
        Next: Send,
    {
        let f = check_map_async::<Cur, Next, Fut, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn and_then_async<Next, Fut, F>(self, f: F) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Fut + Send,
        Fut: Future<Output = Result<Next, Err>> + Send,
        Next: Send,
    {
        let f = check_and_then_async::<Err, Cur, Next, Fut, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn filter_map_async<Next, Fut, F>(
        self,
        f: F,
    ) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Fut + Send,
        Fut: Future<Output = Option<Next>> + Send,
        Next: Send,
    {
        let f = check_filter_map_async::<Cur, Next, Fut, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn try_filter_map_async<Next, Fut, F>(
        self,
        f: F,
    ) -> FusedBuilder<In, Next, Err, (Ops, F), State>
    where
        F: FnMut(Cur) -> Fut + Send,
        Fut: Future<Output = Result<Option<Next>, Err>> + Send,
        Next: Send,
    {
        let f = check_try_filter_map_async::<Err, Cur, Next, Fut, F>(f);
        FusedBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn finish(self) -> Fused<Ops::Out, State::Out>
    where
        Ops: RevInto<()>,
        State: RevInto<()>,
    {
        Fused {
            ops: self.ops.rev_into(()),
            state: self.state.rev_into(()),
        }
    }
}
