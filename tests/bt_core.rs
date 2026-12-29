#![cfg(feature = "bt")]

extern crate alloc;

use alloc::vec;
use alloc::vec::Vec;
use core::future::Future;
use core::mem::size_of_val;
use core::ops::ControlFlow;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

use xform::bt::{BtStatus, Tick};
use xform::{
    AsyncTransducer, Describe, StageKind, StepFlow, SyncTransducer, bt, define_btree, xform,
};

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
struct Drone {
    battery: u8,
    target_visible: bool,
    armed: bool,
    safe: bool,
    fired: bool,
    trace: Vec<&'static str>,
}

impl Drone {
    fn new(battery: u8, target_visible: bool, armed: bool, safe: bool) -> Self {
        Self {
            battery,
            target_visible,
            armed,
            safe,
            fired: false,
            trace: Vec::new(),
        }
    }
}

fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("future unexpectedly returned Pending"),
    }
}

fn assert_send<T: Send>(_: &T) {}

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

define_btree! {
    pub fn check_battery(min_pct: u8): Drone {
        ["battery_ok"] condition(move |d| d.battery >= min_pct)
    }
}

define_btree! {
    pub struct ArmSystem: Drone {
        ["arm_seq"] sequence [
            condition(|d| d.safe),
            action(|d| {
                d.armed = true;
                BtStatus::Success
            }),
        ]
    }
}

define_btree! {
    pub async fn async_scan(boost: u8): Drone, &'static str {
        ["scan"] try_action_async(move |mut d| async move {
            if d.battery == 0 {
                Err("dead_battery")
            } else {
                d.battery = d.battery.saturating_add(boost);
                d.target_visible = true;
                Ok((d, BtStatus::Success))
            }
        })
    }
}

#[test]
fn define_btree_subtrees_xform_pipe_and_describe_mermaid() {
    let sync_mission = bt!(Drone {
        ["mission"] sequence [
            ["power"] sub(check_battery(30)),
            ["arm"]   sub(ArmSystem::new()),
        ]
    });

    // Embed sync BT directly inside an `xform!` stream pipeline via `pipe(...)`.
    let pipeline = xform!(u8 {
        ["non_zero"] filter(|b| *b > 0) =>
        ["to_drone"] map(|b| Drone::new(b, false, false, true)) =>
        ["bt"]       pipe(sync_mission) =>
    });

    let desc = pipeline.describe();
    let mermaid = desc.to_mermaid();
    let tree_str = desc.to_tree_string();

    assert_eq!(desc.stages.len(), 3);
    assert_eq!(desc.stages[2].kind, StageKind::Composite);
    assert!(
        mermaid.contains("subgraph"),
        "expected nested subgraphs:\n{mermaid}"
    );
    assert!(
        mermaid.contains("check_battery"),
        "expected named subtree:\n{mermaid}"
    );
    assert!(
        mermaid.contains("ArmSystem"),
        "expected named struct subtree:\n{mermaid}"
    );
    assert!(tree_str.contains("sequence (Composite)"));
    assert!(tree_str.contains("check_battery"));

    let out = pipeline.collect_sync([0, 20, 50]).unwrap();
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].status, BtStatus::Failure);
    assert!(!out[0].ctx.armed);
    assert_eq!(out[1].status, BtStatus::Success);
    assert!(out[1].ctx.armed);

    // Async subtree splicing (`sub` + `sub_async`) and `pipe_async`.
    let power_ok = bt!(Drone, &'static str {
        condition(|d| d.battery >= 10)
    });
    let async_mission = bt!(Drone, &'static str {
        sequence [
            sub(power_ok),
            sub_async(async_scan(5)),
        ]
    });
    let async_pipe = xform!(u8, &'static str {
        map(|b| Drone::new(b, false, false, true)) =>
        ["async_bt"] pipe_async(async_mission) =>
    });
    let async_out = block_on_ready(async_pipe.collect_async([20])).unwrap();
    assert_eq!(async_out.len(), 1);
    assert_eq!(async_out[0].status, BtStatus::Success);
    assert_eq!(async_out[0].ctx.battery, 25);
    assert!(async_out[0].ctx.target_visible);
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn bt_runs_through_into_stream_and_run_channel() {
    use futures_util::StreamExt as _;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    let make_pipe = || {
        let mission = bt!(u32 {
            sequence [
                condition(|x| *x % 2 == 0),
                action_async(|x| async move { (x * 10, BtStatus::Success) }),
            ]
        });
        xform!(u32 {
            map(|x| x + 1) =>
            ["bt"] pipe_async(mission) =>
        })
    };

    // Async pull (`into_stream`)
    let stream_out: Vec<_> = make_pipe()
        .into_stream(futures_util::stream::iter([1_u32, 2, 3]))
        .collect()
        .await;
    assert_eq!(
        stream_out,
        vec![Ok(Tick::ok(20)), Ok(Tick::fail(3)), Ok(Tick::ok(40))]
    );

    // Async push (`run_channel`)
    let (in_tx, in_rx) = mpsc::channel(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let cancel = CancellationToken::new();
    let worker = tokio::spawn(make_pipe().run_channel(in_rx, out_tx, cancel));

    for v in [1_u32, 2, 3] {
        in_tx.send(v).await.unwrap();
    }
    drop(in_tx);

    let mut chan_out = Vec::new();
    while let Some(item) = out_rx.recv().await {
        chan_out.push(item);
    }
    assert_eq!(worker.await.unwrap(), xform::StopReason::UpstreamClosed);
    assert_eq!(chan_out, stream_out);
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

#[cfg(feature = "tracing")]
#[test]
fn bt_tracing_emits_for_labeled_nodes_and_fallible_errors() {
    use std::sync::{Arc, Mutex};
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Level, Metadata, Subscriber};

    type TraceEvent = (Level, Option<String>, Option<String>);

    #[derive(Default)]
    struct Capture {
        events: Arc<Mutex<Vec<TraceEvent>>>,
    }

    #[derive(Default)]
    struct Visitor {
        stage: Option<String>,
        operator: Option<String>,
    }

    impl Visit for Visitor {
        fn record_str(&mut self, field: &Field, value: &str) {
            match field.name() {
                "stage" => self.stage = Some(value.to_owned()),
                "operator" => self.operator = Some(value.to_owned()),
                _ => {}
            }
        }
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            let s = format!("{value:?}").trim_matches('"').to_owned();
            match field.name() {
                "stage" => self.stage = Some(s),
                "operator" => self.operator = Some(s),
                _ => {}
            }
        }
    }

    impl Subscriber for Capture {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut v = Visitor::default();
            event.record(&mut v);
            self.events
                .lock()
                .unwrap()
                .push((*event.metadata().level(), v.stage, v.operator));
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    let sub = Capture::default();
    let captured = Arc::clone(&sub.events);

    tracing::subscriber::with_default(sub, || {
        let tree = bt!(u32, &'static str {
            ["root"] sequence [
                condition(|x| *x > 0),
                ["check"] try_action(|x| if *x == 1 { Err("one") } else { Ok(BtStatus::Success) }),
            ]
        });
        assert_eq!(tree.collect_sync([1]), Err("one"));
    });

    let events = captured.lock().unwrap();
    assert!(events.iter().all(|e| e.2.as_deref() != Some("condition")));
    assert_eq!(
        *events,
        vec![
            (
                Level::TRACE,
                Some("root".to_owned()),
                Some("sequence".to_owned()),
            ),
            (
                Level::TRACE,
                Some("check".to_owned()),
                Some("try_action".to_owned()),
            ),
            (
                Level::DEBUG,
                Some("check".to_owned()),
                Some("try_action".to_owned()),
            ),
        ]
    );
}

mod no_implicit_prelude_bt {
    #![no_implicit_prelude]

    ::xform::define_btree! {
        pub(super) fn clean_bt(min: u32): u32, &'static str {
            ["root"] sequence [
                ["min"] condition(move |x| *x >= min),
                ["inc"] try_action(|x| {
                    *x += 1;
                    ::core::result::Result::Ok(::xform::bt::BtStatus::Success)
                }),
            ]
        }
    }

    #[test]
    fn bt_compiles_and_runs_without_implicit_prelude() {
        let out = ::xform::SyncTransducer::collect_sync(clean_bt(5), [3_u32, 5_u32]);
        ::core::assert!(::core::matches!(
            out,
            ::core::result::Result::Ok(ref v) if v.len() == 2
        ));
    }
}
