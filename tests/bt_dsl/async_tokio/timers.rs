//! Virtual-clock `delay_async`, `cooldown` + `delay_async`, `timeout` snapshot rollback & error
//! propagation, and `run_channel` `< 10ms` `CancellationToken` preemption tests.

use alloc::vec;
use alloc::vec::Vec;
use core::time::Duration;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use xform::bt::dsl::BtRegistry;
use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, Describe, StopReason, xform};

use super::{parse_spec, tick_async_once};

#[tokio::test(start_paused = true)]
async fn virtual_clock_delay_async_and_cooldown() {
    let mut reg = BtRegistry::<u32>::new();
    reg.register_action("inc", |(): ()| {
        |n: &mut u32| {
            *n += 1;
            BtStatus::Success
        }
    });

    let mut tree = reg
        .compile_async(&parse_spec(
            r#"{
              "version": "0.3",
              "root": {
                "cooldown": {
                  "duration": "1s",
                  "child": {
                    "delay_async": {
                      "duration": "250ms",
                      "child": { "action": "inc" }
                    }
                  }
                }
              }
            }"#,
        ))
        .unwrap();

    let desc = tree.describe();
    assert_eq!(desc.stages[0].detail.as_deref(), Some("cooldown = 1s"));
    assert_eq!(
        desc.stages[0].children[0].detail.as_deref(),
        Some("delay = 250ms")
    );

    let t0 = tokio::time::Instant::now();
    assert_eq!(tick_async_once(&mut tree, 0).await.unwrap(), Tick::ok(1));
    assert_eq!(t0.elapsed(), Duration::from_millis(250));

    // Cooldown rejects immediately without sleeping 250ms.
    assert_eq!(tick_async_once(&mut tree, 1).await.unwrap(), Tick::fail(1));
    assert_eq!(t0.elapsed(), Duration::from_millis(250));

    tokio::time::advance(Duration::from_millis(999)).await;
    assert_eq!(tick_async_once(&mut tree, 1).await.unwrap(), Tick::fail(1));

    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(tick_async_once(&mut tree, 1).await.unwrap(), Tick::ok(2));
    assert_eq!(t0.elapsed(), Duration::from_millis(1_500));
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Mission {
    dirty: bool,
    steps: Vec<&'static str>,
    mode: &'static str,
}

fn mission_registry() -> BtRegistry<Mission, &'static str> {
    let mut reg = BtRegistry::<Mission, &'static str>::new_clonable();
    reg.register_action("mark_pre", |(): ()| {
        |m: &mut Mission| {
            m.dirty = true;
            m.steps.push("pre");
            BtStatus::Success
        }
    })
    .register_action("mark_outer", |(): ()| {
        |m: &mut Mission| {
            m.steps.push("outer_pre");
            BtStatus::Success
        }
    })
    .register_action("mark_recovered", |(): ()| {
        |m: &mut Mission| {
            m.steps.push("recovered");
            BtStatus::Success
        }
    })
    .register_try_action_async("work", |(): ()| {
        |mut m: Mission| async move {
            if m.mode == "err" {
                return Err("boom");
            }
            let wait = if m.mode == "fast" {
                Duration::from_millis(10)
            } else {
                Duration::from_millis(200)
            };
            tokio::time::sleep(wait).await;
            m.steps.push("post");
            Ok(Tick::ok(m))
        }
    });
    reg
}

#[tokio::test(start_paused = true)]
async fn timeout_snapshot_rollback_error_propagation_and_nested_recovery() {
    let reg = mission_registry();
    let mut tree = reg
        .compile_async(&parse_spec(
            r#"{
              "version": "0.3",
              "root": {
                "timeout": {
                  "duration": "50ms",
                  "child": {
                    "sequence": [
                      { "action": "mark_pre" },
                      { "try_action_async": "work" }
                    ]
                  }
                }
              }
            }"#,
        ))
        .unwrap();

    assert_eq!(
        tree.describe().stages[0].detail.as_deref(),
        Some("timeout = 50ms")
    );

    let t0 = tokio::time::Instant::now();
    let slow_in = Mission {
        dirty: false,
        steps: vec!["init"],
        mode: "slow",
    };
    assert_eq!(
        tick_async_once(&mut tree, slow_in.clone()).await.unwrap(),
        Tick::fail(slow_in)
    );
    assert_eq!(t0.elapsed(), Duration::from_millis(50));

    let fast_in = Mission {
        dirty: false,
        steps: vec!["init"],
        mode: "fast",
    };
    assert_eq!(
        tick_async_once(&mut tree, fast_in).await.unwrap(),
        Tick::ok(Mission {
            dirty: true,
            steps: vec!["init", "pre", "post"],
            mode: "fast",
        })
    );
    assert_eq!(t0.elapsed(), Duration::from_millis(60));

    let err_in = Mission {
        dirty: false,
        steps: vec!["init"],
        mode: "err",
    };
    assert_eq!(
        tick_async_once(&mut tree, err_in).await.unwrap_err(),
        "boom"
    );
    assert_eq!(t0.elapsed(), Duration::from_millis(60));
}

#[tokio::test(start_paused = true)]
async fn nested_timeout_rolls_back_inner_branch_while_preserving_outer_recovery() {
    let reg = mission_registry();
    let mut nested = reg
        .compile_async(&parse_spec(
            r#"{
              "version": "0.3",
              "root": {
                "timeout": {
                  "duration": "100ms",
                  "child": {
                    "sequence": [
                      { "action": "mark_outer" },
                      {
                        "fallback": [
                          {
                            "timeout": {
                              "duration": "15ms",
                              "child": {
                                "sequence": [
                                  { "action": "mark_pre" },
                                  { "try_action_async": "work" }
                                ]
                              }
                            }
                          },
                          { "action": "mark_recovered" }
                        ]
                      }
                    ]
                  }
                }
              }
            }"#,
        ))
        .unwrap();

    let clean = Mission {
        dirty: false,
        steps: vec!["clean"],
        mode: "slow",
    };
    assert_eq!(
        tick_async_once(&mut nested, clean).await.unwrap(),
        Tick::ok(Mission {
            dirty: false,
            steps: vec!["clean", "outer_pre", "recovered"],
            mode: "slow",
        })
    );
}

#[tokio::test]
async fn run_channel_preempts_compiled_async_bt_retry_delay_under_10ms() {
    let mut reg = BtRegistry::<u32>::new();
    reg.register_action("always_fail", |(): ()| {
        |n: &mut u32| {
            *n += 1;
            BtStatus::Failure
        }
    });

    let compiled_async_bt = reg
        .compile_async(&parse_spec(
            r#"{
              "version": "0.3",
              "name": "spin_wait",
              "root": {
                "retry_until_success": {
                  "delay_async": {
                    "duration": "10s",
                    "child": { "action": "always_fail" }
                  }
                }
              }
            }"#,
        ))
        .unwrap();

    let pipeline = xform!(u32 {
        ["bt"] pipe_async(compiled_async_bt) =>
    });

    let (in_tx, in_rx) = mpsc::channel(4);
    let (out_tx, _out_rx) = mpsc::channel(4);
    let cancel = CancellationToken::new();

    let driver = tokio::spawn(pipeline.run_channel(in_rx, out_tx, cancel.clone()));

    in_tx.send(1).await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;

    let cancel_start = std::time::Instant::now();
    cancel.cancel();
    let reason = driver.await.unwrap();
    let elapsed = cancel_start.elapsed();

    assert_eq!(reason, StopReason::Cancelled);
    assert!(
        elapsed < Duration::from_millis(10),
        "expected cancellation in < 10ms, took {elapsed:?}"
    );
}
