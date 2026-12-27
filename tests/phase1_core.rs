#![no_std]

extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

use alloc::rc::Rc;
use alloc::string::{String, ToString};
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::{Future, ready};
use core::mem::size_of_val;
use core::ops::ControlFlow;
use core::pin::pin;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};

use xform::{AsyncTransducer, StepFlow, SyncTransducer, define_transducer, xform};

/// Minimal `#![no_std]` single-pass executor for ready futures so `AsyncTransducer`
/// works and is tested even under `--no-default-features --features alloc`.
fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut fut = pin!(fut);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("expected immediate Poll::Ready in no_std ready executor"),
    }
}

const fn assert_send<T: Send>(_: &T) {}

#[test]
fn stateless_three_stage_pipeline_is_zero_sized() {
    let stateless_3_stage = xform!(u32 {
        map(|x| x + 1) =>
        filter(|x| *x % 2 == 0) =>
        map(|x| x * 10) =>
    });

    assert_eq!(size_of_val(&stateless_3_stage), 0);
    assert_eq!(
        stateless_3_stage.collect_sync([1, 2, 3, 4, 5]),
        Ok(vec![20, 40, 60])
    );
}

#[test]
fn push_async_future_size_and_send_bound() {
    let mut pipe = xform!(Vec<u32>, &'static str {
        ["expand"] flat_map(IntoIterator::into_iter) =>
        ["filter"] filter(|x| *x >= 10) =>
        ["scale"]  map(|x| u64::from(x) * 2) =>
        ["rpc"]    and_then_async(|x| async move {
            if x <= 100 {
                Ok(x + 1)
            } else {
                Err("limit_exceeded")
            }
        }) =>
    });

    assert_send(&pipe);

    let mut out = Vec::new();
    {
        let push_async_fut = pipe.push_async(vec![5, 10, 20], |item| {
            out.push(item);
            ready(Ok(ControlFlow::Continue(())))
        });
        assert_send(&push_async_fut);
        assert!(
            size_of_val(&push_async_fut) <= 128,
            "expected fused push_async future <= 128 bytes, got {} bytes",
            size_of_val(&push_async_fut)
        );
        let flow = block_on_ready(push_async_fut).unwrap();
        assert_eq!(flow, StepFlow::Continue);
    }

    assert_eq!(out, vec![21, 41]);
}

#[test]
fn flat_map_into_filter_preserves_remaining_batch_items() {
    let make_pipe = || {
        xform!(Vec<u32> {
            ["batch"] flat_map(IntoIterator::into_iter) =>
            ["even"]  filter(|x| *x % 2 == 0) =>
            ["inc"]   map(|x| x + 100) =>
        })
    };

    let input = vec![vec![2, 3, 4, 5, 6], vec![1, 7, 8, 9, 10]];
    let expected = vec![102, 104, 106, 108, 110];

    // 1. collect_sync / drive_sync
    assert_eq!(
        make_pipe().collect_sync(input.clone()),
        Ok(expected.clone())
    );

    // 2. into_iter_sync
    let iter_out: Result<Vec<u32>, Infallible> =
        make_pipe().into_iter_sync(input.clone()).collect();
    assert_eq!(iter_out, Ok(expected.clone()));

    // 3. manual push_sync + flush_sync
    let mut push_pipe = make_pipe();
    let mut pushed = Vec::new();
    for batch in input.clone() {
        let flow = push_pipe
            .push_sync(batch, |item| {
                pushed.push(item);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        assert!(flow.is_continue());
    }
    assert_eq!(
        push_pipe
            .flush_sync(|_: u32| Ok(ControlFlow::Continue(())))
            .unwrap(),
        StepFlow::Continue
    );
    assert_eq!(pushed, expected);

    // 4. collect_async (automatic sync -> async lifting)
    let async_out = block_on_ready(make_pipe().collect_async(input)).unwrap();
    assert_eq!(async_out, expected);
}

#[test]
fn nested_flat_map_and_flatten_depth_first_equivalence() {
    let make_pipe = || {
        xform!(u32 {
            flat_map(|n| [vec![n, n + 1], vec![], vec![n + 2]]) =>
            flatten() =>
            flat_map(|x| [x * 10, x * 10 + 1]) =>
            filter_map(|v| (v % 3 != 0).then_some(v))
        })
    };

    let input = [1_u32, 4_u32];
    let expected = vec![10, 11, 20, 31, 40, 41, 50, 61];

    assert_eq!(make_pipe().collect_sync(input), Ok(expected.clone()));

    let via_iter: Result<Vec<u32>, Infallible> = make_pipe().into_iter_sync(input).collect();
    assert_eq!(via_iter, Ok(expected.clone()));

    let via_async = block_on_ready(make_pipe().collect_async(input)).unwrap();
    assert_eq!(via_async, expected);
}

#[test]
fn multi_stage_method_inference_without_closure_type_annotations() {
    let tapped = AtomicUsize::new(0);
    let pipe = xform!(String {
        ["trim"]    map(|s| s.trim().to_string()) =>
        ["nonempty"] filter(|s| !s.is_empty()) =>
        ["tap"]     tap(|_| { tapped.fetch_add(1, Ordering::Relaxed); }) =>
        ["len"]     map(|s| s.len()) =>
        ["inspect"] inspect(|n| assert!(*n > 0)) =>
        ["range"]   flat_map(|n| 0..n) =>
        ["ones"]    map(|i| i.count_ones() + 1)
    });

    let out = pipe
        .collect_sync(["  hi ".to_string(), "   ".to_string(), "rust".to_string()])
        .unwrap();
    assert_eq!(tapped.load(Ordering::Relaxed), 2);
    assert_eq!(out, vec![1, 2, 1, 2, 2, 3]);
}

#[test]
fn fallible_monadic_short_circuiting_across_all_drivers() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum CalcErr {
        Negative,
        TooLarge,
    }

    let evaluated = Arc::new(AtomicUsize::new(0));

    let make_pipe = || {
        let counter = Arc::clone(&evaluated);
        xform!(i32, CalcErr {
            inspect(move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
            }) =>
            try_filter(|x| if *x < 0 { Err(CalcErr::Negative) } else { Ok(*x % 2 == 0) }) =>
            try_map(|x| u32::try_from(x).map_err(|_| CalcErr::Negative)) =>
            and_then(|x| if x > 100 { Err(CalcErr::TooLarge) } else { Ok(x * 2) }) =>
        })
    };

    let upstream = [2, 3, 4, -1, 6, 8];

    // 1. collect_sync stops immediately at `-1`
    evaluated.store(0, Ordering::SeqCst);
    assert_eq!(make_pipe().collect_sync(upstream), Err(CalcErr::Negative));
    assert_eq!(evaluated.load(Ordering::SeqCst), 4);

    // 2. into_iter_sync yields `[Ok(4), Ok(8), Err(Negative)]` and then terminates (`None`)
    evaluated.store(0, Ordering::SeqCst);
    let mut iter = make_pipe().into_iter_sync(upstream);
    assert_eq!(iter.next(), Some(Ok(4)));
    assert_eq!(iter.next(), Some(Ok(8)));
    assert_eq!(iter.next(), Some(Err(CalcErr::Negative)));
    assert_eq!(iter.next(), None);
    assert_eq!(iter.next(), None);
    assert_eq!(evaluated.load(Ordering::SeqCst), 4);

    // 3. collect_async stops immediately at `120`
    evaluated.store(0, Ordering::SeqCst);
    assert_eq!(
        block_on_ready(make_pipe().collect_async([10, 120, 20])),
        Err(CalcErr::TooLarge)
    );
    assert_eq!(evaluated.load(Ordering::SeqCst), 2);
}

#[test]
fn sink_break_returns_sink_closed_immediately() {
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_clone = Arc::clone(&seen);

    let mut pipe = xform!(u32 {
        flat_map(|x| [x, x + 1, x + 2]) =>
        inspect(move |_| {
            seen_clone.fetch_add(1, Ordering::SeqCst);
        }) =>
    });

    let mut collected = Vec::new();
    let flow = pipe
        .push_sync(10, |item| {
            collected.push(item);
            if collected.len() == 2 {
                Ok(ControlFlow::Break(()))
            } else {
                Ok(ControlFlow::Continue(()))
            }
        })
        .unwrap();

    assert_eq!(flow, StepFlow::SinkClosed);
    assert_eq!(ControlFlow::from(flow), ControlFlow::Break(()));
    assert_eq!(collected, vec![10, 11]);
    assert_eq!(seen.load(Ordering::SeqCst), 2);
}

#[test]
fn local_capture_and_non_send_rc_sync_pipeline() {
    let offset = 15_u32;
    let mut index = 0_u32;
    let capturing = xform!(u32 {
        map(move |x| {
            index += 1;
            x + offset + index
        }) =>
    });
    assert!(size_of_val(&capturing) > 0);
    assert_eq!(capturing.collect_sync([10, 20]), Ok(vec![26, 37]));

    // Verify `!Send` (`Rc<u32>`) works cleanly in `SyncTransducer` without trivial-bound errors
    let local_factor = Rc::new(3_u32);
    let non_send_pipe = xform!(Rc<u32> {
        map(move |v| (*v) * (*local_factor)) =>
    });
    assert_eq!(
        non_send_pipe.collect_sync([Rc::new(4), Rc::new(7)]),
        Ok(vec![12, 21])
    );
}

#[test]
fn async_only_operators_work_in_no_std_executor() {
    let pipe = xform!(u32, &'static str {
        ["double"]     map_async(|x| async move { x * 2 }) =>
        ["nonzero"]    filter_map_async(|x| async move { (x > 0).then_some(x + 1) }) =>
        ["under_20"]   try_filter_map_async(|x| async move {
            if x > 20 {
                Err("too_big")
            } else if x % 3 == 0 {
                Ok(None)
            } else {
                Ok(Some(x))
            }
        }) =>
        ["stringify"]  and_then_async(|x| async move { Ok(x * 10) }) =>
    });

    assert_eq!(
        block_on_ready(pipe.collect_async([0, 1, 2, 4, 5])),
        Ok(vec![50, 110])
    );

    let failing_pipe = xform!(u32, &'static str {
        try_filter_map_async(|x| async move {
            if x > 10 { Err("overflow") } else { Ok(Some(x)) }
        }) =>
    });
    assert_eq!(
        block_on_ready(failing_pipe.collect_async([1, 15, 2])),
        Err("overflow")
    );
}

define_transducer! {
    /// Reusable fallible sync+async factory.
    pub fn scale_above(min: u32, factor: u32): u32 => Result<u32, &'static str> {
        ["min"]   filter(move |x| *x >= min) =>
        ["scale"] try_map(move |x| x.checked_mul(factor).ok_or("mul_overflow")) =>
    }
}

define_transducer! {
    /// Reusable infallible sync+async factory.
    pub fn expand_pairs(delta: u32): u32 => u32 {
        flat_map(move |x| [x, x + delta]) =>
    }
}

define_transducer! {
    /// Reusable async-only factory.
    pub async fn async_adder(bonus: u32): u32 => Result<u32, &'static str> {
        ["add"] and_then_async(move |x| async move {
            x.checked_add(bonus).ok_or("add_overflow")
        }) =>
    }
}

define_transducer! {
    /// Nominal zero-arg ZST struct transducer.
    pub struct DoubleEven: u32 => u32 {
        filter(|x| *x % 2 == 0) =>
        map(|x| x * 2) =>
    }
}

define_transducer! {
    /// Nominal parameterized fallible struct transducer.
    pub struct CheckedScaler(factor: u32): u32 => Result<u32, &'static str> {
        try_map(move |x| x.checked_mul(factor).ok_or("overflow")) =>
    }
}

define_transducer! {
    /// Nominal async-only struct transducer.
    pub async struct AsyncMultiplier(factor: u32): u32 => u32 {
        map_async(move |x| async move { x * factor }) =>
    }
}

#[test]
fn define_transducer_factories_and_nominal_structs() {
    assert_eq!(scale_above(5, 3).collect_sync([2, 5, 10]), Ok(vec![15, 30]));
    assert_eq!(
        block_on_ready(scale_above(5, 3).collect_async([2, 5, 10])),
        Ok(vec![15, 30])
    );
    assert_eq!(
        scale_above(1, u32::MAX).collect_sync([2]),
        Err("mul_overflow")
    );

    assert_eq!(
        expand_pairs(100).collect_sync([1, 2]),
        Ok(vec![1, 101, 2, 102])
    );
    assert_eq!(
        block_on_ready(async_adder(7).collect_async([3, 10])),
        Ok(vec![10, 17])
    );

    let zst_struct = DoubleEven::new();
    assert_eq!(size_of_val(&zst_struct), 0);
    assert_eq!(zst_struct.collect_sync([1, 2, 3, 4]), Ok(vec![4, 8]));

    let scaler = CheckedScaler::new(4);
    assert_eq!(
        scaler.into_iter_sync([2, 5]).collect::<Result<Vec<_>, _>>(),
        Ok(vec![8, 20])
    );

    let async_mul = AsyncMultiplier::new(9);
    assert_eq!(
        block_on_ready(async_mul.collect_async([2, 3])),
        Ok(vec![18, 27])
    );
}

#[test]
fn error_mid_flat_map_halts_sub_iterator_in_into_iter_sync_and_async_sink_break() {
    let sub_seen = Arc::new(AtomicUsize::new(0));
    let sub_seen_clone = Arc::clone(&sub_seen);

    let pipe = xform!(u32, &'static str {
        flat_map(|x| [x, x + 1, x + 2]) =>
        inspect(move |_| {
            sub_seen_clone.fetch_add(1, Ordering::SeqCst);
        }) =>
        try_map(|v| if v == 11 { Err("bad_sub_item") } else { Ok(v) }) =>
    });

    let mut iter = pipe.into_iter_sync([10, 20]);
    assert_eq!(iter.next(), Some(Ok(10)));
    assert_eq!(iter.next(), Some(Err("bad_sub_item")));
    assert_eq!(iter.next(), None);
    assert_eq!(sub_seen.load(Ordering::SeqCst), 2);

    // Async drive_async stops immediately on SinkClosed without pulling further items
    let async_seen = Arc::new(AtomicUsize::new(0));
    let async_seen_clone = Arc::clone(&async_seen);
    let mut async_pipe = xform!(u32 {
        inspect(move |_| {
            async_seen_clone.fetch_add(1, Ordering::SeqCst);
        }) =>
        map_async(|x| async move { x * 3 }) =>
    });

    let mut async_out = Vec::new();
    block_on_ready(async_pipe.drive_async([1, 2, 3, 4], |v| {
        async_out.push(v);
        let flow = if async_out.len() == 2 {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        };
        ready(Ok(flow))
    }))
    .unwrap();
    assert_eq!(async_out, vec![3, 6]);
    assert_eq!(async_seen.load(Ordering::SeqCst), 2);
}

#[test]
fn deep_multi_stage_pipeline_remains_zero_sized() {
    let deep = xform!(u32, &'static str {
        map(|x| x + 1) =>
        filter(|x| *x > 0) =>
        map(|x| x * 2) =>
        filter_map(Some) =>
        inspect(|_| {}) =>
        tap(|_| {}) =>
        try_map(Ok) =>
        and_then(Ok) =>
        try_filter(|_| Ok(true)) =>
        map(|x| x + 3) =>
        filter(|x| *x % 2 == 1) =>
        map(|x| x - 1) =>
    });

    assert_eq!(size_of_val(&deep), 0);
    assert_eq!(deep.collect_sync([1, 2]), Ok(vec![6, 8]));
}

mod no_implicit_prelude_hygiene {
    #![no_implicit_prelude]

    ::xform::define_transducer! {
        pub(super) fn clean_hygiene(add: u32,): u32 => Result<u32, &'static str> {
            ["dup"] flat_map(|x| [x, x]) =>
            ["add"] map(move |x| x + add) =>
            ["ok"]  try_map(::core::result::Result::Ok) =>
        }
    }

    #[test]
    fn runs_without_implicit_prelude() {
        let mut iter = ::xform::SyncTransducer::into_iter_sync(clean_hygiene(5), [1]);
        ::core::assert!(::core::matches!(
            ::core::iter::Iterator::next(&mut iter),
            ::core::option::Option::Some(::core::result::Result::Ok(6))
        ));
        ::core::assert!(::core::matches!(
            ::core::iter::Iterator::next(&mut iter),
            ::core::option::Option::Some(::core::result::Result::Ok(6))
        ));
        ::core::assert!(::core::matches!(
            ::core::iter::Iterator::next(&mut iter),
            ::core::option::Option::None
        ));
    }
}

#[cfg(feature = "std")]
#[tokio::test]
async fn tokio_spawn_and_std_deadline_defaults() {
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_clone = Arc::clone(&counter);

    let mut pipe = xform!(Vec<u32>, &'static str {
        ["flatten"] flat_map(IntoIterator::into_iter) =>
        ["odd"]     filter(|x| *x % 2 == 1) =>
        ["count"]   inspect(move |_| {
            counter_clone.fetch_add(1, Ordering::SeqCst);
        }) =>
        ["async"]   and_then_async(|x| async move {
            tokio::task::yield_now().await;
            Ok(x * 10)
        }) =>
    });

    assert_eq!(pipe.next_deadline(), None);
    let timeout_flow = pipe
        .poll_timeout_async(std::time::Instant::now(), |_: u32| {
            ready(Ok(ControlFlow::Continue(())))
        })
        .await
        .unwrap();
    assert_eq!(timeout_flow, StepFlow::Continue);

    let handle =
        tokio::spawn(async move { pipe.collect_async(vec![vec![1, 2, 3], vec![4, 5]]).await });
    let res = handle.await.unwrap();
    assert_eq!(res, Ok(vec![10, 30, 50]));
    assert_eq!(counter.load(Ordering::SeqCst), 3);
}
