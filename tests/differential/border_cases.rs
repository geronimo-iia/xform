use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::future::ready;
use core::ops::ControlFlow;
use core::sync::atomic::{AtomicUsize, Ordering};

use xform::{AsyncTransducer, StepFlow, SyncTransducer, xform};

use super::helpers::{assert_all_four_drivers_eq, block_on_ready};

#[test]
fn empty_input_across_reduce_and_stateful_stages() {
    assert_eq!(
        assert_all_four_drivers_eq("reduce empty", &[] as &[u32], || {
            xform!(u32 { reduce(42_u32, |acc, x| *acc += x) => })
        }),
        vec![Ok(42)]
    );

    assert_eq!(
        assert_all_four_drivers_eq("stateful empty", &[] as &[u32], || {
            xform!(u32 {
                skip(2) =>
                skip_while(|x| *x < 10) =>
                enumerate() =>
                dedup() =>
                scan(0_u32, |s, (_, x)| { *s += x; *s }) =>
                take_while(|x| *x < 100) =>
                chunk(3) =>
            })
        }),
        vec![]
    );
}

#[test]
fn identity_and_boundary_stage_parameters() {
    assert_eq!(
        assert_all_four_drivers_eq("skip(0)", &[1_u32, 2, 3], || { xform!(u32 { skip(0) => }) }),
        vec![Ok(1), Ok(2), Ok(3)]
    );

    assert_eq!(
        assert_all_four_drivers_eq("skip(>len)", &[1_u32, 2, 3], || {
            xform!(u32 { skip(10) => })
        }),
        vec![]
    );

    assert_eq!(
        assert_all_four_drivers_eq("chunk(1)", &[1_u32, 2, 3], || {
            xform!(u32 { chunk(1) => })
        }),
        vec![Ok(vec![1]), Ok(vec![2]), Ok(vec![3])]
    );

    assert_eq!(
        assert_all_four_drivers_eq("batch(1)", &[1_u32, 2, 3], || {
            xform!(u32 { batch(1) => })
        }),
        vec![Ok(vec![1]), Ok(vec![2]), Ok(vec![3])]
    );
}

#[test]
fn repeated_flush_is_idempotent_for_chunk_batch_and_reduce() {
    // Sync double flush on `chunk`
    let mut chunk_pipe = xform!(u32 { chunk(3) => });
    let mut out = Vec::new();
    let _ = chunk_pipe
        .push_sync(1, |b| {
            out.push(b);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    let _ = chunk_pipe
        .flush_sync(|b| {
            out.push(b);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    let _ = chunk_pipe
        .flush_sync(|b| {
            out.push(b);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    assert_eq!(out, vec![vec![1]]);

    // Sync double flush on `batch`
    let mut batch_pipe = xform!(u32 { batch(3) => });
    let mut batch_out = Vec::new();
    let _ = batch_pipe
        .push_sync(1, |b| {
            batch_out.push(b);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    let _ = batch_pipe
        .flush_sync(|b| {
            batch_out.push(b);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    let _ = batch_pipe
        .flush_sync(|b| {
            batch_out.push(b);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    assert_eq!(batch_out, Vec::<Vec<u32>>::new());

    // Sync and async double flush on `reduce`
    let mut sync_reduce = xform!(u32 { reduce(10_u32, |a, x| *a += x) => });
    let mut sync_out = Vec::new();
    let _ = sync_reduce
        .push_sync(5, |v| {
            sync_out.push(v);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    let _ = sync_reduce
        .flush_sync(|v| {
            sync_out.push(v);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    let _ = sync_reduce
        .flush_sync(|v| {
            sync_out.push(v);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    assert_eq!(sync_out, vec![15]);

    let mut async_reduce = xform!(u32 { reduce(10_u32, |a, x| *a += x) => });
    let mut async_out = Vec::new();
    let _ = block_on_ready(async_reduce.push_async(5, |v| {
        async_out.push(v);
        ready(Ok(ControlFlow::Continue(())))
    }))
    .unwrap();
    let _ = block_on_ready(async_reduce.flush_async(|v| {
        async_out.push(v);
        ready(Ok(ControlFlow::Continue(())))
    }))
    .unwrap();
    let _ = block_on_ready(async_reduce.flush_async(|v| {
        async_out.push(v);
        ready(Ok(ControlFlow::Continue(())))
    }))
    .unwrap();
    assert_eq!(async_out, vec![15]);
}

#[test]
fn post_termination_pushes_and_fused_iterator_after_error() {
    // Pushing again after `take(1)` returned `SourceDone` never invokes downstream.
    let downstream_calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&downstream_calls);
    let mut take_pipe = xform!(u32 {
        take(1) =>
        map(move |x| {
            calls_ref.fetch_add(1, Ordering::SeqCst);
            x * 2
        }) =>
    });
    let mut out = Vec::new();
    assert_eq!(
        take_pipe
            .push_sync(5, |v| {
                out.push(v);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap(),
        StepFlow::SourceDone
    );
    assert_eq!(
        take_pipe
            .push_sync(6, |_| panic!("must not emit after SourceDone"))
            .unwrap(),
        StepFlow::SourceDone
    );
    assert_eq!(out, vec![10]);
    assert_eq!(downstream_calls.load(Ordering::SeqCst), 1);

    // Pushing again after `take_while` returned `SourceDone` (sync + async).
    let mut tw_pipe = xform!(u32 {
        take_while(|x| *x < 5) =>
    });
    assert_eq!(
        tw_pipe.push_sync(5, |_| panic!("must not emit")).unwrap(),
        StepFlow::SourceDone
    );
    assert_eq!(
        tw_pipe
            .push_sync(1, |_| panic!("must remain SourceDone"))
            .unwrap(),
        StepFlow::SourceDone
    );
    assert_eq!(
        block_on_ready(
            tw_pipe.push_async(1, |_| async { panic!("must remain SourceDone in async") })
        )
        .unwrap(),
        StepFlow::SourceDone
    );

    // `into_iter_sync` stays fused `None` after an error and after exhaustion.
    let fallible = xform!(u32, &'static str {
        try_map(|x| if x == 2 { Err("two") } else { Ok(x) }) =>
    });
    let mut it = fallible.into_iter_sync([1, 2, 3]);
    assert_eq!(it.next(), Some(Ok(1)));
    assert_eq!(it.next(), Some(Err("two")));
    assert_eq!(it.next(), None);
    assert_eq!(it.next(), None);
}

#[test]
fn flat_map_empty_iterators_and_take_cutoff_mid_expansion() {
    // All empty inner iterators
    assert_eq!(
        assert_all_four_drivers_eq("flat_map all empty", &[1_u32, 2, 3], || {
            xform!(u32 { flat_map(|_| core::iter::empty::<u32>()) => })
        }),
        vec![]
    );

    // Interleaved empty and non-empty inner iterators
    assert_eq!(
        assert_all_four_drivers_eq("flat_map mixed empty", &[0_u32, 2, 0, 1, 0], || {
            xform!(u32 { flat_map(|n| 0..n) => })
        }),
        vec![Ok(0), Ok(1), Ok(0)]
    );

    // `flat_map => take(3)` cuts off mid-expansion without pulling remaining inner/upstream items.
    let upstream_pulled = Arc::new(AtomicUsize::new(0));
    let inner_pulled = Arc::new(AtomicUsize::new(0));
    let up_c = Arc::clone(&upstream_pulled);
    let in_c = Arc::clone(&inner_pulled);

    let pipe = xform!(u32 {
        flat_map(move |base| {
            let ic = Arc::clone(&in_c);
            (0..5_u32).map(move |k| {
                ic.fetch_add(1, Ordering::SeqCst);
                base * 10 + k
            })
        }) =>
        take(3) =>
    });

    let src = [1_u32, 2, 3].into_iter().inspect(move |_| {
        up_c.fetch_add(1, Ordering::SeqCst);
    });
    let out: Vec<_> = pipe.into_iter_sync(src).map(Result::unwrap).collect();
    assert_eq!(out, vec![10, 11, 12]);
    assert_eq!(upstream_pulled.load(Ordering::SeqCst), 1);
    assert_eq!(inner_pulled.load(Ordering::SeqCst), 3);

    // Async `flat_map => and_then_async` failing mid-expansion stops expanding immediately.
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_c = Arc::clone(&seen);
    let mut async_pipe = xform!(u32, &'static str {
        flat_map(|x| [x, x + 1, x + 2, x + 3]) =>
        and_then_async(move |v| {
            let sc = Arc::clone(&seen_c);
            async move {
                sc.fetch_add(1, Ordering::SeqCst);
                if v == 2 { Err("hit_two") } else { Ok(v) }
            }
        }) =>
    });
    let mut emitted = Vec::new();
    let res = block_on_ready(async_pipe.push_async(1, |v| {
        emitted.push(v);
        ready(Ok(ControlFlow::Continue(())))
    }));
    assert_eq!(res, Err("hit_two"));
    assert_eq!(emitted, vec![1]);
    assert_eq!(seen.load(Ordering::SeqCst), 2);
}
