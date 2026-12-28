//! Macro helper functions for binding and chaining transducers.

use core::marker::PhantomData;

use crate::compose::{Piped, Then};

use super::fused::{Fused, RevInto};
use super::{AsyncTransducer, FusedBuilder, SyncTransducer};

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn bind_sync<In, Out, Err, T>(pipe: T) -> T
where
    T: SyncTransducer<In, Out = Out, Err = Err>,
{
    pipe
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn bind_async<In, Out, Err, T>(pipe: T) -> T
where
    T: AsyncTransducer<In, Out = Out, Err = Err>,
{
    pipe
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn bind_piped_sync<In, Err, Sub>(
    sub: Sub,
    operator: &'static str,
    label: Option<&'static str>,
) -> Piped<Sub>
where
    Sub: SyncTransducer<In, Err = Err>,
{
    Piped::with_meta(sub, operator, label)
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub const fn bind_piped_async<In, Err, Sub>(
    sub: Sub,
    operator: &'static str,
    label: Option<&'static str>,
) -> Piped<Sub>
where
    Sub: AsyncTransducer<In, Err = Err>,
{
    Piped::with_meta(sub, operator, label)
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn chain_sub_sync<In, Err, Prev, Sub>(
    prev: Prev,
    sub: Sub,
    operator: &'static str,
    label: Option<&'static str>,
) -> Then<Prev, Piped<Sub>>
where
    Prev: SyncTransducer<In, Err = Err>,
    Sub: SyncTransducer<Prev::Out, Err = Err>,
{
    Then::new(prev, Piped::with_meta(sub, operator, label))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn chain_sub_async<In, Err, Prev, Sub>(
    prev: Prev,
    sub: Sub,
    operator: &'static str,
    label: Option<&'static str>,
) -> Then<Prev, Piped<Sub>>
where
    In: Send,
    Prev: AsyncTransducer<In, Err = Err>,
    Sub: AsyncTransducer<Prev::Out, Err = Err>,
{
    Then::new(prev, Piped::with_meta(sub, operator, label))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn chain_next_sync<In, Mid, Out, Err, Prev, Next, Make>(
    prev: Prev,
    make_next: Make,
) -> Then<Prev, Next>
where
    Prev: SyncTransducer<In, Out = Mid, Err = Err>,
    Next: SyncTransducer<Mid, Out = Out, Err = Err>,
    Make: FnOnce(PhantomData<fn() -> (Mid, Err)>) -> Next,
{
    Then::new(prev, make_next(PhantomData))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn chain_next_async<In, Mid, Out, Err, Prev, Next, Make>(
    prev: Prev,
    make_next: Make,
) -> Then<Prev, Next>
where
    In: Send,
    Mid: Send,
    Out: Send,
    Err: Send,
    Prev: AsyncTransducer<In, Out = Mid, Err = Err>,
    Next: AsyncTransducer<Mid, Out = Out, Err = Err>,
    Make: FnOnce(PhantomData<fn() -> (Mid, Err)>) -> Next,
{
    Then::new(prev, make_next(PhantomData))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn make_sync<In, Out, Err, Ops, State, T>(
    builder: FusedBuilder<In, Out, Err, Ops, State>,
    wrap: fn(Fused<Ops::Out, State::Out>) -> T,
) -> T
where
    Ops: RevInto<()>,
    State: RevInto<()>,
    T: SyncTransducer<In, Out = Out, Err = Err>,
{
    bind_sync::<In, Out, Err, T>(wrap(builder.finish()))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn make_async<In, Out, Err, Ops, State, T>(
    builder: FusedBuilder<In, Out, Err, Ops, State>,
    wrap: fn(Fused<Ops::Out, State::Out>) -> T,
) -> T
where
    Ops: RevInto<()>,
    State: RevInto<()>,
    T: AsyncTransducer<In, Out = Out, Err = Err>,
{
    bind_async::<In, Out, Err, T>(wrap(builder.finish()))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn make_sync_from_marker<In, Out, Err, Ops, State, T>(
    _m: PhantomData<fn() -> (In, Err)>,
    builder: FusedBuilder<In, Out, Err, Ops, State>,
    wrap: fn(Fused<Ops::Out, State::Out>) -> T,
) -> T
where
    Ops: RevInto<()>,
    State: RevInto<()>,
    T: SyncTransducer<In, Out = Out, Err = Err>,
{
    bind_sync::<In, Out, Err, T>(wrap(builder.finish()))
}

#[doc(hidden)]
#[inline(always)]
#[allow(clippy::inline_always)]
pub fn make_async_from_marker<In, Out, Err, Ops, State, T>(
    _m: PhantomData<fn() -> (In, Err)>,
    builder: FusedBuilder<In, Out, Err, Ops, State>,
    wrap: fn(Fused<Ops::Out, State::Out>) -> T,
) -> T
where
    Ops: RevInto<()>,
    State: RevInto<()>,
    T: AsyncTransducer<In, Out = Out, Err = Err>,
{
    bind_async::<In, Out, Err, T>(wrap(builder.finish()))
}
