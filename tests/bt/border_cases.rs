use alloc::vec;
use core::sync::atomic::{AtomicUsize, Ordering};

use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, Describe, SyncTransducer, bt, define_btree};

use super::helpers::{block_on_ready, tick_sync_once};

#[test]
fn zero_and_one_count_retry_and_repeat_boundaries() {
    let calls = AtomicUsize::new(0);

    // `retry(0, child)` never invokes child and returns Failure.
    let retry_zero = bt!(u32 {
        retry(0, action(|_| {
            calls.fetch_add(1, Ordering::SeqCst);
            BtStatus::Success
        }))
    });
    assert_eq!(retry_zero.collect_sync([1]).unwrap(), vec![Tick::fail(1)]);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // `retry_ticks(0, child)` never invokes child and returns Failure.
    let rt_zero = bt!(u32 {
        retry_ticks(0, action(|_| {
            calls.fetch_add(1, Ordering::SeqCst);
            BtStatus::Success
        }))
    });
    assert_eq!(rt_zero.collect_sync([1]).unwrap(), vec![Tick::fail(1)]);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // `retry_ticks(1, child)` fails immediately on first Failure (never returns Running).
    let mut rt_one = bt!(u32 {
        retry_ticks(1, action(|x| {
            *x += 1;
            BtStatus::Failure
        }))
    });
    assert_eq!(tick_sync_once(&mut rt_one, 0).unwrap(), Tick::fail(1));
    assert_eq!(tick_sync_once(&mut rt_one, 0).unwrap(), Tick::fail(1));

    // `repeat_n(0, child)` never invokes child and returns Success.
    let rep_zero = bt!(u32 {
        repeat_n(0, action(|_| {
            calls.fetch_add(1, Ordering::SeqCst);
            BtStatus::Failure
        }))
    });
    assert_eq!(rep_zero.collect_sync([1]).unwrap(), vec![Tick::ok(1)]);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn running_and_failure_interrupt_decorators_loops_retries_and_threshold() {
    // `force_success` and `force_failure` preserve `BtStatus::Running`.
    let fs = bt!(u32 { force_success(action(|_| BtStatus::Running)) });
    let ff = bt!(u32 { force_failure(action(|_| BtStatus::Running)) });
    assert_eq!(fs.collect_sync([1]).unwrap(), vec![Tick::running(1)]);
    assert_eq!(ff.collect_sync([1]).unwrap(), vec![Tick::running(1)]);

    // `retry`, `retry_until_success`, `retry_until_failure` break immediately on `Running`.
    let r = bt!(u32 { retry(5, action(|x| { *x += 1; BtStatus::Running })) });
    let rus = bt!(u32 { retry_until_success(action(|x| { *x += 1; BtStatus::Running })) });
    let ruf = bt!(u32 { retry_until_failure(action(|x| { *x += 1; BtStatus::Running })) });
    assert_eq!(r.collect_sync([0]).unwrap(), vec![Tick::running(1)]);
    assert_eq!(rus.collect_sync([0]).unwrap(), vec![Tick::running(1)]);
    assert_eq!(ruf.collect_sync([0]).unwrap(), vec![Tick::running(1)]);

    // `repeat_n`, `repeat_while`, `repeat_until`, `do_while` break immediately on `Running` and `Failure`.
    for stop_st in [BtStatus::Running, BtStatus::Failure] {
        let rn = bt!(u32 { repeat_n(5, action(move |x| { *x += 1; stop_st })) });
        let rw = bt!(u32 { repeat_while(|x| *x < 10, action(move |x| { *x += 1; stop_st })) });
        let ru = bt!(u32 { repeat_until(|x| *x >= 10, action(move |x| { *x += 1; stop_st })) });
        let dw = bt!(u32 { do_while(action(move |x| { *x += 1; stop_st }), |x| *x < 10) });
        assert_eq!(rn.collect_sync([0]).unwrap(), vec![Tick::new(1, stop_st)]);
        assert_eq!(rw.collect_sync([0]).unwrap(), vec![Tick::new(1, stop_st)]);
        assert_eq!(ru.collect_sync([0]).unwrap(), vec![Tick::new(1, stop_st)]);
        assert_eq!(dw.collect_sync([0]).unwrap(), vec![Tick::new(1, stop_st)]);
    }

    // `sequence_threshold` returns `Running` immediately without evaluating later children.
    let thresh = bt!(u32 {
        sequence_threshold(2, [
            action(|x| { *x += 1; BtStatus::Success }),
            action(|x| { *x += 10; BtStatus::Running }),
            action(|_| panic!("must not evaluate child after Running")),
        ])
    });
    assert_eq!(thresh.collect_sync([0]).unwrap(), vec![Tick::running(11)]);
}

#[test]
fn empty_and_single_child_composites_and_run_once_failure() {
    // Empty `sequence_mem`, `fallback_mem`, `random_fallback`, and 0-arm `switch`.
    assert_eq!(
        bt!(u32 { sequence_mem [] }).collect_sync([5]).unwrap(),
        vec![Tick::ok(5)]
    );
    assert_eq!(
        bt!(u32 { fallback_mem [] }).collect_sync([5]).unwrap(),
        vec![Tick::fail(5)]
    );
    assert_eq!(
        bt!(u32 { random_fallback(|_| 0, []) })
            .collect_sync([5])
            .unwrap(),
        vec![Tick::fail(5)]
    );

    // Single-child `random_fallback` runs once without modulo-by-zero or calling rng.
    let single_rf = bt!(u32 {
        random_fallback(
            |_| panic!("rng not needed for 1 child"),
            [action(|x| {
                *x += 3;
                BtStatus::Success
            })]
        )
    });
    assert_eq!(single_rf.collect_sync([4]).unwrap(), vec![Tick::ok(7)]);

    // 0-arm `switch` always runs default.
    let empty_sw = bt!(u32 {
        switch(
            |x| *x,
            {},
            action(|x| {
                *x += 1;
                BtStatus::Success
            }),
        )
    });
    assert_eq!(empty_sw.collect_sync([9]).unwrap(), vec![Tick::ok(10)]);

    // `run_once` caches `Failure` on first non-`Running` tick and skips child thereafter.
    let mut ro = bt!(u32 {
        run_once(action(|x| {
            *x += 10;
            BtStatus::Failure
        }))
    });
    assert_eq!(tick_sync_once(&mut ro, 1).unwrap(), Tick::fail(11));
    assert_eq!(tick_sync_once(&mut ro, 2).unwrap(), Tick::fail(2));
}

#[cfg(feature = "std")]
#[test]
fn cooldown_zero_duration_never_blocks_consecutive_successes() {
    use core::time::Duration;

    let mut tree = bt!(u32 {
        cooldown(Duration::ZERO, action(|x| {
            *x += 1;
            BtStatus::Success
        }))
    });
    assert_eq!(tick_sync_once(&mut tree, 0).unwrap(), Tick::ok(1));
    assert_eq!(tick_sync_once(&mut tree, 1).unwrap(), Tick::ok(2));
    assert_eq!(tick_sync_once(&mut tree, 2).unwrap(), Tick::ok(3));
}

define_btree! {
    pub struct FallibleStruct: u32, &'static str {
        try_action(|x| if *x == 0 { Err("zero") } else { Ok(BtStatus::Success) })
    }
}

define_btree! {
    pub async struct AsyncParamStruct(delta: u32): u32 {
        action_async(move |x| async move { (x + delta, BtStatus::Success) })
    }
}

define_btree! {
    pub async struct AsyncZeroArgStruct: u32 {
        action_async(|x| async move { (x * 2, BtStatus::Success) })
    }
}

#[test]
fn define_btree_struct_variants_compile_and_describe() {
    let f = FallibleStruct::new();
    assert_eq!(f.describe().name.as_deref(), Some("FallibleStruct"));
    assert_eq!(f.collect_sync([1, 0]), Err("zero"));

    let ap = AsyncParamStruct::new(5);
    assert_eq!(ap.describe().name.as_deref(), Some("AsyncParamStruct"));
    assert!(ap.describe().is_async);
    assert_eq!(
        block_on_ready(ap.collect_async([10])),
        Ok(vec![Tick::ok(15)])
    );

    let az = AsyncZeroArgStruct::new();
    assert_eq!(az.describe().name.as_deref(), Some("AsyncZeroArgStruct"));
    assert_eq!(
        block_on_ready(az.collect_async([7])),
        Ok(vec![Tick::ok(14)])
    );
}

#[cfg(feature = "serde")]
#[test]
fn serde_round_trip_for_bt_status_and_tick() {
    for status in [BtStatus::Success, BtStatus::Failure, BtStatus::Running] {
        let tick = Tick::new(42_u32, status);
        let json = serde_json::to_string(&tick).expect("serialize Tick");
        let back: Tick<u32> = serde_json::from_str(&json).expect("deserialize Tick");
        assert_eq!(back, tick);
    }
}
