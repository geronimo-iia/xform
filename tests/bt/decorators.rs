use alloc::vec;

use xform::bt::{BtStatus, Tick};
use xform::{Describe, SyncTransducer, bt};

use super::helpers::tick_sync_once;

#[test]
fn run_once_caches_first_non_running_outcome() {
    let mut tree = bt!(u32 {
        run_once(action(|x| {
            *x += 10;
            if *x == 10 {
                BtStatus::Running
            } else {
                BtStatus::Success
            }
        }))
    });

    // Running is NOT cached.
    assert_eq!(tick_sync_once(&mut tree, 0).unwrap(), Tick::running(10));
    // First non-Running (Success) IS cached.
    assert_eq!(tick_sync_once(&mut tree, 1).unwrap(), Tick::ok(11));
    // Subsequent ticks return cached Success without executing the action (`x` stays 2).
    assert_eq!(tick_sync_once(&mut tree, 2).unwrap(), Tick::ok(2));
}

#[test]
fn retries_and_loops_cover_all_forms() {
    // 1. `retry(3, ...)` intra-tick retries on Failure
    let retry_tree = bt!(u32 {
        retry(3, action(|x| {
            *x += 1;
            if *x >= 3 {
                BtStatus::Success
            } else {
                BtStatus::Failure
            }
        }))
    });
    assert_eq!(
        retry_tree.collect_sync([0, 10]).unwrap(),
        vec![Tick::ok(3), Tick::ok(11)]
    );

    // 2. `retry_ticks(3, ...)` returns Running on failures 1..2, Failure on 3, resets on Success
    let mut rt_tree = bt!(u32 {
        retry_ticks(3, action(|x| {
            if *x == 99 {
                BtStatus::Success
            } else if *x == 50 {
                BtStatus::Running
            } else {
                *x += 1;
                BtStatus::Failure
            }
        }))
    });
    assert_eq!(tick_sync_once(&mut rt_tree, 0).unwrap(), Tick::running(1));
    assert_eq!(tick_sync_once(&mut rt_tree, 50).unwrap(), Tick::running(50));
    assert_eq!(tick_sync_once(&mut rt_tree, 1).unwrap(), Tick::running(2));
    assert_eq!(tick_sync_once(&mut rt_tree, 2).unwrap(), Tick::fail(3));
    assert_eq!(tick_sync_once(&mut rt_tree, 0).unwrap(), Tick::running(1));
    assert_eq!(tick_sync_once(&mut rt_tree, 99).unwrap(), Tick::ok(99));

    // 3. `retry_until_success` and `retry_until_failure`
    let rus = bt!(u32 {
        retry_until_success(action(|x| {
            *x += 1;
            if *x >= 4 {
                BtStatus::Success
            } else {
                BtStatus::Failure
            }
        }))
    });
    assert_eq!(rus.collect_sync([0]).unwrap(), vec![Tick::ok(4)]);

    let ruf = bt!(u32 {
        retry_until_failure(action(|x| {
            *x += 1;
            if *x >= 3 {
                BtStatus::Failure
            } else {
                BtStatus::Success
            }
        }))
    });
    assert_eq!(ruf.collect_sync([0]).unwrap(), vec![Tick::fail(3)]);

    // 4. `repeat_n`, `repeat_while`, `repeat_until`, `do_while`
    let loops = bt!(u32 {
        sequence [
            repeat_n(3, action(|x| { *x += 1; BtStatus::Success })),
            repeat_while(|x| *x < 6, action(|x| { *x += 1; BtStatus::Success })),
            repeat_until(|x| *x >= 9, action(|x| { *x += 1; BtStatus::Success })),
            // `do_while` runs once even when predicate starts false (`9 < 5` is false).
            do_while(action(|x| { *x += 1; BtStatus::Success }), |x| *x < 5),
        ]
    });
    assert_eq!(loops.collect_sync([0]).unwrap(), vec![Tick::ok(10)]);
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn cooldown_arms_on_success_and_respects_virtual_clock() {
    use core::time::Duration;

    tokio::time::pause();

    let mut tree = bt!(bool {
        cooldown(Duration::from_millis(200), action(|should_succeed| {
            if *should_succeed {
                BtStatus::Success
            } else {
                BtStatus::Failure
            }
        }))
    });

    let desc = tree.describe();
    assert_eq!(desc.stages[0].detail.as_deref(), Some("cooldown = 200ms"));

    // Failure does NOT arm the cooldown.
    assert_eq!(tick_sync_once(&mut tree, false).unwrap(), Tick::fail(false));

    // Immediate Success succeeds and arms cooldown.
    assert_eq!(tick_sync_once(&mut tree, true).unwrap(), Tick::ok(true));

    // Within 100ms (< 200ms), cooldown rejects with Failure.
    tokio::time::advance(Duration::from_millis(100)).await;
    assert_eq!(tick_sync_once(&mut tree, true).unwrap(), Tick::fail(true));

    // After 200ms total, cooldown allows execution again.
    tokio::time::advance(Duration::from_millis(100)).await;
    assert_eq!(tick_sync_once(&mut tree, true).unwrap(), Tick::ok(true));
}

#[test]
fn describe_formats_parameterized_node_details() {
    let tree = bt!(u32 {
        sequence [
            sequence_threshold(2, [condition(|x| *x > 0), condition(|x| *x > 1)]),
            retry(3, condition(|x| *x > 2)),
            retry_ticks(4, condition(|x| *x > 3)),
            repeat_n(5, condition(|x| *x > 4)),
        ]
    });

    let root = &tree.describe().stages[0];
    assert_eq!(root.children[0].detail.as_deref(), Some("k = 2"));
    assert_eq!(root.children[1].detail.as_deref(), Some("n = 3"));
    assert_eq!(root.children[2].detail.as_deref(), Some("n = 4"));
    assert_eq!(root.children[3].detail.as_deref(), Some("n = 5"));
}
