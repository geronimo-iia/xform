//! Left-to-right closure type-inference witness builder for [`bt!`](crate::bt!).

use core::future::Future;
use core::marker::PhantomData;

use crate::describe::Describe;
use crate::traits::{AsyncTransducer, Fused, RevInto, SyncTransducer, bind_async, bind_sync};

use super::{BtStatus, Tick};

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
