use xform::bt::BtStatus;
use xform::{AsyncTransducer, Describe, StageKind, SyncTransducer, bt, define_btree, xform};

use super::helpers::{Drone, block_on_ready};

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
    use alloc::vec;
    use alloc::vec::Vec;
    use futures_util::StreamExt as _;
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;
    use xform::bt::Tick;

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
