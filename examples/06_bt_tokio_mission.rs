//! Example 06: Async Behavior Trees on Tokio (`bt` + `tokio`) demonstrating:
//! - `timeout` rolling back partial blackboard mutations to a clean snapshot
//! - `parallel_race` cancelling slower branches as soon as the fastest branch wins
//! - Lock-free `parallel_join` splitting a blackboard into disjoint `(Sensors, Actuators)` halves
//! - `run_channel` preempting an infinite `retry_until_success` loop via `CancellationToken`

use core::ops::ControlFlow;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, StopReason, bt, xform};

#[derive(Debug, Clone, PartialEq, Eq)]
struct Sensors {
    distance_cm: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Actuators {
    motor_rpm: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Robot {
    sensors: Sensors,
    actuators: Actuators,
    source: &'static str,
}

async fn tick_once<T, B>(tree: &mut T, bb: B) -> Tick<B>
where
    T: AsyncTransducer<B, Out = Tick<B>, Err = core::convert::Infallible>,
    B: Send,
{
    let mut out = None;
    let _ = tree
        .push_async(bb, |t| {
            out = Some(t);
            core::future::ready(Ok(ControlFlow::Continue(())))
        })
        .await
        .unwrap();
    out.expect("behavior tree emits one tick")
}

async fn demo_timeout_rollback() {
    let mut bounded = bt!(Robot {
        ["bounded"] timeout(
            Duration::from_millis(20),
            sequence [
                action(|r| {
                    r.source = "mutated_before_timeout";
                    BtStatus::Success
                }),
                delay_async(
                    Duration::from_millis(100),
                    action(|r| {
                        r.source = "finished";
                        BtStatus::Success
                    }),
                ),
            ],
        )
    });

    let initial = Robot {
        sensors: Sensors { distance_cm: 120 },
        actuators: Actuators { motor_rpm: 0 },
        source: "clean",
    };
    let timed_out = tick_once(&mut bounded, initial.clone()).await;
    println!(
        "timeout rollback : status={:?}, source={}",
        timed_out.status, timed_out.ctx.source
    );
    assert_eq!(timed_out, Tick::fail(initial));
}

async fn demo_parallel_race_and_join() {
    let mut race_tree = bt!(Robot {
        ["acquire"] parallel_race([
            ["lidar"] delay_async(
                Duration::from_millis(60),
                action(|r| {
                    r.source = "lidar";
                    BtStatus::Success
                }),
            ),
            ["camera"] delay_async(
                Duration::from_millis(10),
                action(|r| {
                    r.source = "camera";
                    BtStatus::Success
                }),
            ),
        ])
    });

    let winner = tick_once(
        &mut race_tree,
        Robot {
            sensors: Sensors { distance_cm: 50 },
            actuators: Actuators { motor_rpm: 0 },
            source: "none",
        },
    )
    .await;
    println!(
        "parallel_race    : status={:?}, winner={}",
        winner.status, winner.ctx.source
    );
    assert_eq!(winner.status, BtStatus::Success);
    assert_eq!(winner.ctx.source, "camera");

    let sensor_bt = bt!(Sensors {
        delay_async(
            Duration::from_millis(15),
            action(|s| {
                s.distance_cm = 42;
                BtStatus::Success
            }),
        )
    });
    let actuator_bt = bt!(Actuators {
        delay_async(
            Duration::from_millis(15),
            action(|a| {
                a.motor_rpm = 1500;
                BtStatus::Success
            }),
        )
    });

    let mut joined = bt!(Robot {
        ["sync_io"] parallel_join(
            2,
            |r| (r.sensors, r.actuators),
            |sensors, actuators| Robot {
                sensors,
                actuators,
                source: "joined",
            },
            sensor_bt,
            actuator_bt,
        )
    });

    let out = tick_once(&mut joined, winner.ctx).await;
    println!(
        "parallel_join    : status={:?}, distance={}cm, rpm={}",
        out.status, out.ctx.sensors.distance_cm, out.ctx.actuators.motor_rpm
    );
    assert_eq!(out.status, BtStatus::Success);
    assert_eq!(out.ctx.sensors.distance_cm, 42);
    assert_eq!(out.ctx.actuators.motor_rpm, 1500);
}

async fn demo_channel_preemption() {
    let retry_loop = bt!(u32 {
        retry_until_success(delay_async(
            Duration::from_secs(30),
            action(|_| BtStatus::Failure),
        ))
    });
    let actor_pipe = xform!(u32 {
        ["bt"] pipe_async(retry_loop) =>
    });

    let (in_tx, in_rx) = mpsc::channel(4);
    let (out_tx, _out_rx) = mpsc::channel(4);
    let cancel = CancellationToken::new();

    let driver = tokio::spawn(actor_pipe.run_channel(in_rx, out_tx, cancel.clone()));
    in_tx.send(1).await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    cancel.cancel();

    let reason = driver.await.unwrap();
    println!("channel stop     : {reason:?}");
    assert_eq!(reason, StopReason::Cancelled);
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    demo_timeout_rollback().await;
    demo_parallel_race_and_join().await;
    demo_channel_preemption().await;
}
