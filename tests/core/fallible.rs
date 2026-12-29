use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::future::ready;
use core::ops::ControlFlow;
use core::sync::atomic::{AtomicUsize, Ordering};

use xform::{AsyncTransducer, SyncTransducer, xform};

use super::block_on_ready;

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
