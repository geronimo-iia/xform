//! Left-to-right closure type-inference witness builder for [`bt!`](crate::bt!).

use core::future::Future;
use core::marker::PhantomData;

use crate::describe::Describe;
use crate::traits::{AsyncTransducer, Fused, RevInto, SyncTransducer, bind_async, bind_sync};

use super::{BtStatus, Tick};

/// Dispatches a `switch` node's key projection and pattern arms to a zero-based arm index.
#[doc(hidden)]
pub trait BtKeyDispatch<B> {
    fn select(&mut self, bb: &B) -> usize;
}

/// Zero-overhead closure pair storing a `switch` key extractor and its pattern-match dispatcher.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct BtSwitch<K, KF, M>(KF, M, PhantomData<fn(K)>);

impl<B, K, KF, M> BtKeyDispatch<B> for BtSwitch<K, KF, M>
where
    KF: FnMut(&B) -> K,
    M: FnMut(K) -> usize,
{
    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn select(&mut self, bb: &B) -> usize {
        (self.1)((self.0)(bb))
    }
}

/// Accumulates Behavior Tree leaf closures and hoisted node state in pre-order while giving
/// every closure concrete `B` and `Err` parameter types without annotations.
#[doc(hidden)]
pub struct BtBuilder<B, Err, Ops, State> {
    ops: Ops,
    state: State,
    _marker: PhantomData<fn(B) -> Err>,
}

impl<B, Err> BtBuilder<B, Err, (), ()> {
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
}

impl<B, Err> Default for BtBuilder<B, Err, (), ()> {
    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn default() -> Self {
        Self::new()
    }
}

#[allow(clippy::type_complexity)]
impl<B, Err, Ops, State> BtBuilder<B, Err, Ops, State> {
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn condition<F>(self, f: F) -> BtBuilder<B, Err, (Ops, F), State>
    where
        F: FnMut(&B) -> bool,
    {
        BtBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn action<F>(self, f: F) -> BtBuilder<B, Err, (Ops, F), State>
    where
        F: FnMut(&mut B) -> BtStatus,
    {
        BtBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn try_action<F>(self, f: F) -> BtBuilder<B, Err, (Ops, F), State>
    where
        F: FnMut(&mut B) -> Result<BtStatus, Err>,
    {
        BtBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn action_async<Out, Fut, F>(self, f: F) -> BtBuilder<B, Err, (Ops, F), State>
    where
        F: FnMut(B) -> Fut + Send,
        Fut: Future<Output = Out> + Send,
        Out: Into<Tick<B>> + Send,
    {
        BtBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn try_action_async<Out, Fut, F>(self, f: F) -> BtBuilder<B, Err, (Ops, F), State>
    where
        F: FnMut(B) -> Fut + Send,
        Fut: Future<Output = Result<Out, Err>> + Send,
        Out: Into<Tick<B>> + Send,
    {
        BtBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always, clippy::should_implement_trait)]
    pub fn sub<S>(self, sub: S) -> BtBuilder<B, Err, (Ops, S), State>
    where
        S: SyncTransducer<B, Out = Tick<B>, Err = Err> + Describe,
    {
        BtBuilder {
            ops: (self.ops, sub),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn sub_async<S>(self, sub: S) -> BtBuilder<B, Err, (Ops, S), State>
    where
        S: AsyncTransducer<B, Out = Tick<B>, Err = Err> + Describe,
    {
        BtBuilder {
            ops: (self.ops, sub),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn mem_slot(self) -> BtBuilder<B, Err, Ops, (State, usize)> {
        BtBuilder {
            ops: self.ops,
            state: (self.state, 0),
            _marker: PhantomData,
        }
    }

    /// Records a validated `sequence_threshold(k, [...])` success threshold.
    ///
    /// # Panics
    ///
    /// Panics if `k == 0` or `k > len`.
    #[track_caller]
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn threshold(self, k: usize, len: usize) -> BtBuilder<B, Err, (Ops, usize), State> {
        assert!(
            k > 0 && k <= len,
            "bt!: sequence_threshold(k, [...]) requires 1 <= k <= children.len() (got k = {k}, len = {len})"
        );
        BtBuilder {
            ops: (self.ops, k),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn rng<F>(self, f: F) -> BtBuilder<B, Err, (Ops, F), State>
    where
        F: FnMut(usize) -> usize,
    {
        BtBuilder {
            ops: (self.ops, f),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn switch_fn<K, KF, M>(
        self,
        key_fn: KF,
        matcher: M,
    ) -> BtBuilder<B, Err, (Ops, BtSwitch<K, KF, M>), State>
    where
        KF: FnMut(&B) -> K,
        M: FnMut(K) -> usize,
    {
        BtBuilder {
            ops: (self.ops, BtSwitch(key_fn, matcher, PhantomData)),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn run_once(self) -> BtBuilder<B, Err, Ops, (State, Option<BtStatus>)> {
        BtBuilder {
            ops: self.ops,
            state: (self.state, None),
            _marker: PhantomData,
        }
    }

    #[cfg(feature = "std")]
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn cooldown(
        self,
        dur: std::time::Duration,
    ) -> BtBuilder<B, Err, Ops, (State, (std::time::Duration, Option<std::time::Instant>))> {
        BtBuilder {
            ops: self.ops,
            state: (self.state, (dur, None)),
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn count(self, n: usize) -> BtBuilder<B, Err, (Ops, usize), State> {
        BtBuilder {
            ops: (self.ops, n),
            state: self.state,
            _marker: PhantomData,
        }
    }

    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn retry_ticks(self, n: usize) -> BtBuilder<B, Err, (Ops, usize), (State, usize)> {
        BtBuilder {
            ops: (self.ops, n),
            state: (self.state, 0),
            _marker: PhantomData,
        }
    }

    #[cfg(feature = "tokio")]
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn duration(
        self,
        dur: core::time::Duration,
    ) -> BtBuilder<B, Err, (Ops, core::time::Duration), State> {
        BtBuilder {
            ops: (self.ops, dur),
            state: self.state,
            _marker: PhantomData,
        }
    }

    /// Records a validated `parallel_join(k, split, merge, a, b)` node.
    ///
    /// # Panics
    ///
    /// Panics if `k` is not `1` or `2`.
    #[cfg(feature = "tokio")]
    #[track_caller]
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn parallel_join<B1, B2, S, M, A, Br>(
        self,
        k: usize,
        split: S,
        merge: M,
        a: A,
        b: Br,
    ) -> BtBuilder<B, Err, (Ops, super::BtParallelJoin<B1, B2, S, M, A, Br>), State>
    where
        B: Send,
        Err: Send,
        B1: Send,
        B2: Send,
        S: FnMut(B) -> (B1, B2) + Send,
        M: FnMut(B1, B2) -> B + Send,
        A: AsyncTransducer<B1, Out = Tick<B1>, Err = Err> + Describe,
        Br: AsyncTransducer<B2, Out = Tick<B2>, Err = Err> + Describe,
    {
        BtBuilder {
            ops: (self.ops, super::BtParallelJoin::new(k, split, merge, a, b)),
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

/// Finalizes a synchronous (and async-lifted) [`bt!`](crate::bt) transducer.
#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn make_bt_sync<B, Err, Ops, State, T>(
    builder: BtBuilder<B, Err, Ops, State>,
    wrap: fn(Fused<Ops::Out, State::Out>) -> T,
) -> T
where
    Ops: RevInto<()>,
    State: RevInto<()>,
    T: SyncTransducer<B, Out = Tick<B>, Err = Err>,
{
    bind_sync::<B, Tick<B>, Err, T>(wrap(builder.finish()))
}

/// Finalizes an async-only [`bt!`](crate::bt) transducer.
#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn make_bt_async<B, Err, Ops, State, T>(
    builder: BtBuilder<B, Err, Ops, State>,
    wrap: fn(Fused<Ops::Out, State::Out>) -> T,
) -> T
where
    Ops: RevInto<()>,
    State: RevInto<()>,
    T: AsyncTransducer<B, Out = Tick<B>, Err = Err>,
{
    bind_async::<B, Tick<B>, Err, T>(wrap(builder.finish()))
}
