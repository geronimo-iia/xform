use alloc::vec;
use alloc::vec::Vec;
use core::mem::size_of_val;
use core::ops::ControlFlow;

use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, StepFlow, SyncTransducer, bt};

use super::helpers::{Drone, assert_send, block_on_ready};

#[test]
fn stateless_behavior_tree_is_zero_sized() {
    let tree = bt!(Drone {
        ["root"] sequence [
            ["battery"] condition(|d| d.battery > 20),
            ["acquire"] fallback [
                condition(|d| d.target_visible),
                invert(condition(|d| d.armed)),
            ],
            ["engage"] decision(
                |d| d.armed,
                guard(|d| d.safe, action(|d| {
                    d.fired = true;
                    BtStatus::Success
                })),
                force_success(force_failure(action(|_| BtStatus::Success))),
            ),
        ]
    });

    assert_eq!(size_of_val(&tree), 0);

    let out = tree
        .collect_sync([
            Drone::new(80, true, true, true),
            Drone::new(10, true, true, true),
            Drone::new(80, true, true, false),
            Drone::new(80, false, false, false),
        ])
        .unwrap();

    assert_eq!(out[0].status, BtStatus::Success);
    assert!(out[0].ctx.fired);

    // Low battery fails immediately in sequence.
    assert_eq!(out[1].status, BtStatus::Failure);
    assert!(!out[1].ctx.fired);

    // Guard skips firing and returns Success when `!safe`.
    assert_eq!(out[2].status, BtStatus::Success);
    assert!(!out[2].ctx.fired);

    // Fallback succeeds via `invert(armed)` then decision takes else branch (`force_success`).
    assert_eq!(out[3].status, BtStatus::Success);
    assert!(!out[3].ctx.fired);
}

#[test]
fn sequence_fallback_selector_running_and_empty_identities() {
    let tree = bt!(Drone {
        sequence [
            action(|d| {
                d.trace.push("s1");
                if d.battery == 0 {
                    BtStatus::Running
                } else {
                    BtStatus::Success
                }
            }),
            selector [
                condition(|d| d.target_visible),
                action(|d| {
                    d.trace.push("fb2");
                    if d.armed {
                        BtStatus::Running
                    } else {
                        BtStatus::Success
                    }
                }),
                action(|d| {
                    d.trace.push("fb3");
                    BtStatus::Success
                }),
            ],
            invert(action(|d| {
                d.trace.push("inv");
                if d.safe {
                    BtStatus::Running
                } else {
                    BtStatus::Failure
                }
            })),
        ]
    });

    // Running in s1 stops sequence immediately.
    let r1 = tree
        .clone()
        .collect_sync([Drone::new(0, false, false, false)])
        .unwrap();
    assert_eq!(r1[0].status, BtStatus::Running);
    assert_eq!(r1[0].ctx.trace, vec!["s1"]);

    // Running in selector stops selector and outer sequence.
    let r2 = tree
        .clone()
        .collect_sync([Drone::new(50, false, true, false)])
        .unwrap();
    assert_eq!(r2[0].status, BtStatus::Running);
    assert_eq!(r2[0].ctx.trace, vec!["s1", "fb2"]);

    // Running is preserved through `invert`.
    let r3 = tree
        .clone()
        .collect_sync([Drone::new(50, true, false, true)])
        .unwrap();
    assert_eq!(r3[0].status, BtStatus::Running);
    assert_eq!(r3[0].ctx.trace, vec!["s1", "inv"]);

    // Failure inverted to Success.
    let r4 = tree
        .collect_sync([Drone::new(50, false, false, false)])
        .unwrap();
    assert_eq!(r4[0].status, BtStatus::Success);
    assert_eq!(r4[0].ctx.trace, vec!["s1", "fb2", "inv"]);

    // Empty sequence = Success, empty fallback = Failure.
    let empty_seq = bt!(u32 { sequence [] });
    let empty_fb = bt!(u32 { fallback [] });
    assert_eq!(empty_seq.collect_sync([1]).unwrap(), vec![Tick::ok(1)]);
    assert_eq!(empty_fb.collect_sync([1]).unwrap(), vec![Tick::fail(1)]);
}

#[test]
fn fallible_try_action_short_circuits_sync_and_iter() {
    let tree = bt!(u32, &'static str {
        sequence [
            try_action(|x| {
                if *x == 0 {
                    Err("zero_input")
                } else {
                    *x *= 10;
                    Ok(BtStatus::Success)
                }
            }),
            action(|x| {
                *x += 1;
                BtStatus::Success
            }),
        ]
    });

    let iter_out: Vec<_> = tree.into_iter_sync([2, 0, 5]).collect();
    assert_eq!(iter_out, vec![Ok(Tick::ok(21)), Err("zero_input")]);

    let async_out = block_on_ready(tree.collect_async([2, 0, 5]));
    assert_eq!(async_out, Err("zero_input"));
}

#[test]
fn async_bt_capture_send_bound_and_future_size() {
    let bonus: u32 = 7;
    let mut tree = bt!(u32, &'static str {
        sequence [
            condition(|x| *x > 0),
            action_async(move |x| async move { (x + bonus, BtStatus::Success) }),
            try_action_async(|x| async move {
                if x > 100 {
                    Err("overflow")
                } else {
                    Ok(Tick::ok(x * 2))
                }
            }),
        ]
    });

    {
        let fut = tree.push_async(10, |_| async { Ok(ControlFlow::Continue(())) });
        assert_send(&fut);
        assert!(
            size_of_val(&fut) <= 256,
            "async BT future unexpectedly large: {} bytes",
            size_of_val(&fut)
        );
    }

    let ok = block_on_ready(tree.collect_async([0, 10])).unwrap();
    assert_eq!(ok, vec![Tick::fail(0), Tick::ok(34)]);

    let err = block_on_ready(tree.collect_async([99]));
    assert_eq!(err, Err("overflow"));
}

#[test]
fn sink_break_returns_sink_closed_on_bt() {
    let mut tree = bt!(u32 {
        action(|x| {
            *x += 1;
            BtStatus::Success
        })
    });
    let flow = tree
        .push_sync(5, |tick| {
            assert_eq!(tick, Tick::ok(6));
            Ok(ControlFlow::Break(()))
        })
        .unwrap();
    assert_eq!(flow, StepFlow::SinkClosed);
}
