//! Tokio-backed Behavior Tree runtime helpers and async codegen (`delay_async`, `timeout`,
//! `parallel_race`, and `parallel_join`).

use alloc::vec::Vec;
use core::future::Future;
use core::marker::PhantomData;
use core::ops::ControlFlow;
use core::time::Duration;

use crate::describe::{Describe, StageDescriptor};
use crate::traits::AsyncTransducer;

use super::{BtStatus, Tick};

/// Suspends for `dur` using Tokio's timer wheel (respects `tokio::time::pause()`).
#[doc(hidden)]
#[inline]
pub async fn bt_sleep(dur: Duration) {
    tokio::time::sleep(dur).await;
}

/// Runs `fut` with a deadline of `dur`, returning `None` if the deadline elapses.
#[doc(hidden)]
#[inline]
pub async fn bt_timeout<Fut>(dur: Duration, fut: Fut) -> Option<Fut::Output>
where
    Fut: Future + Send,
{
    tokio::time::timeout(dur, fut).await.ok()
}

/// Evaluates an async Behavior Tree transducer for a single owned blackboard `bb`.
///
/// # Panics
///
/// Panics if `sub` emits zero ticks for the input blackboard.
#[doc(hidden)]
#[inline]
pub async fn bt_tick_async<T, B, Err>(sub: &mut T, bb: B) -> Result<Tick<B>, Err>
where
    T: AsyncTransducer<B, Out = Tick<B>, Err = Err>,
    B: Send,
    Err: Send,
{
    let mut out: Option<Tick<B>> = None;
    let _ = sub
        .push_async(bb, |tick| {
            out = Some(tick);
            core::future::ready(Ok(ControlFlow::Continue(())))
        })
        .await?;
    let Some(tick) = out else {
        panic!("bt!: async subtree must emit one Tick<B> per input");
    };
    Ok(tick)
}

/// Races two futures concurrently using biased `tokio::select!`, returning the first output to
/// complete and immediately dropping (cancelling) the losing future.
#[doc(hidden)]
#[inline]
pub async fn bt_race_2<T, F1, F2>(f1: F1, f2: F2) -> T
where
    F1: Future<Output = T> + Send,
    F2: Future<Output = T> + Send,
{
    tokio::select! {
        biased;
        res = f1 => res,
        res = f2 => res,
    }
}

#[inline]
const fn join_threshold_status(k: usize, a: BtStatus, b: BtStatus) -> BtStatus {
    let succ = matches!(a, BtStatus::Success) as usize + matches!(b, BtStatus::Success) as usize;
    if succ >= k {
        return BtStatus::Success;
    }
    let running = matches!(a, BtStatus::Running) as usize + matches!(b, BtStatus::Running) as usize;
    if succ + running >= k {
        BtStatus::Running
    } else {
        BtStatus::Failure
    }
}

/// Dispatches a `parallel_join(k, split, merge, a, b)` node over disjoint `(B1, B2)` halves.
#[doc(hidden)]
pub trait BtParallelJoinDispatch<B, Err>: Send {
    fn threshold(&self) -> usize;
    fn describe_children(&self) -> Vec<StageDescriptor>;
    fn run_join(&mut self, bb: B) -> impl Future<Output = Result<Tick<B>, Err>> + Send;
}

/// Lock-free concurrent join node splitting `B -> (B1, B2)`, running two sub-transducers via
/// `tokio::join!`, and recombining `(B1, B2) -> B`.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct BtParallelJoin<B1, B2, S, M, A, Br> {
    k: usize,
    split: S,
    merge: M,
    a: A,
    b: Br,
    _marker: PhantomData<fn(B1, B2)>,
}

impl<B1, B2, S, M, A, Br> BtParallelJoin<B1, B2, S, M, A, Br> {
    /// Constructs a validated `parallel_join` node.
    ///
    /// # Panics
    ///
    /// Panics if `k` is not `1` or `2`.
    #[track_caller]
    #[inline(always)]
    #[allow(clippy::inline_always)]
    pub fn new(k: usize, split: S, merge: M, a: A, b: Br) -> Self {
        assert!(
            k == 1 || k == 2,
            "bt!: parallel_join(k, ...) requires k in 1..=2 (got k = {k})"
        );
        Self {
            k,
            split,
            merge,
            a,
            b,
            _marker: PhantomData,
        }
    }
}

impl<B, Err, B1, B2, S, M, A, Br> BtParallelJoinDispatch<B, Err>
    for BtParallelJoin<B1, B2, S, M, A, Br>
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
    #[inline(always)]
    #[allow(clippy::inline_always)]
    fn threshold(&self) -> usize {
        self.k
    }

    fn describe_children(&self) -> Vec<StageDescriptor> {
        let mut children = Vec::new();
        children.extend(self.a.describe().stages);
        children.extend(self.b.describe().stages);
        children
    }

    async fn run_join(&mut self, bb: B) -> Result<Tick<B>, Err> {
        let (b1, b2) = (self.split)(bb);
        let (res_a, res_b) = tokio::join!(
            bt_tick_async(&mut self.a, b1),
            bt_tick_async(&mut self.b, b2),
        );
        let tick_a = res_a?;
        let tick_b = res_b?;
        let merged = (self.merge)(tick_a.ctx, tick_b.ctx);
        let status = join_threshold_status(self.k, tick_a.status, tick_b.status);
        Ok(Tick::new(merged, status))
    }
}

/// Evaluates Tokio-specific Behavior Tree IR nodes inside `__Bt::__tick_async`.
#[doc(hidden)]
#[macro_export]
macro_rules! __bt_codegen_tokio {
    (@eval $self:ident $bb:ident {unary $l:tt $s:literal delay_async $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __dur: ::core::time::Duration = $crate::__xform_slot!($self.0.ops, $od);
        $crate::__private::bt_sleep(__dur).await;
        $crate::__bt_codegen!(@eval async $self $bb $child)
    }};

    (@eval $self:ident $bb:ident {unary $l:tt $s:literal timeout $dt:ident $od:tt $sd:tt $child:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __dur: ::core::time::Duration = $crate::__xform_slot!($self.0.ops, $od);
        let __snapshot = ::core::clone::Clone::clone(&$bb);
        let mut __inner_bb = $bb;
        match $crate::__private::bt_timeout(__dur, async {
            let __st = $crate::__bt_codegen!(@eval async $self __inner_bb $child);
            ::core::result::Result::<($crate::bt::BtStatus, __Bb), __Err>::Ok((__st, __inner_bb))
        })
        .await
        {
            ::core::option::Option::Some(::core::result::Result::Ok((__st, __new_bb))) => {
                $bb = __new_bb;
                __st
            }
            ::core::option::Option::Some(::core::result::Result::Err(__err)) => {
                return ::core::result::Result::Err(__err);
            }
            ::core::option::Option::None => {
                $bb = __snapshot;
                $crate::bt::BtStatus::Failure
            }
        }
    }};

    (@race_build $self:ident $bb:ident [$od:tt]) => {
        $crate::__private::bt_tick_async(
            &mut ($crate::__xform_slot!($self.0.ops, $od)),
            $bb,
        )
    };
    (@race_build $self:ident $bb:ident [$od:tt $($rest:tt)+]) => {{
        let __bb_branch = ::core::clone::Clone::clone(&$bb);
        $crate::__private::bt_race_2(
            $crate::__private::bt_tick_async(
                &mut ($crate::__xform_slot!($self.0.ops, $od)),
                __bb_branch,
            ),
            $crate::__bt_codegen_tokio!(@race_build $self $bb [$($rest)+]),
        )
    }};

    (@eval $self:ident $bb:ident {race $l:tt $s:literal []}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        $crate::bt::BtStatus::Failure
    }};

    (@eval $self:ident $bb:ident {race $l:tt $s:literal [$($od:tt)+]}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __tick = $crate::__bt_codegen_tokio!(@race_build $self $bb [$($od)+]).await?;
        $bb = __tick.ctx;
        __tick.status
    }};

    (@eval $self:ident $bb:ident {pjoin $l:tt $s:literal $od:tt}) => {{
        $crate::__xform_describe!(@trace_stage $l $s);
        let __tick = $crate::bt::BtParallelJoinDispatch::run_join(
            &mut ($crate::__xform_slot!($self.0.ops, $od)),
            $bb,
        )
        .await?;
        $bb = __tick.ctx;
        __tick.status
    }};
}
