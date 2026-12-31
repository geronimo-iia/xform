//! Integration tests for `definitions` state isolation, `define_btree!` subtree registration,
//! `xform!` `pipe(...)` splicing, `Describe` (`to_mermaid()`, `to_tree_string()`, details),
//! and virtual-clock `cooldown`.

use alloc::vec;
use serde::Deserialize;
use xform::bt::dsl::{BtRegistry, CompiledSyncBt};
use xform::bt::{BtStatus, Tick};
use xform::{Describe, StageKind, SyncTransducer, define_btree, xform};

use super::parse_spec;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Rover {
    battery: u8,
    calibrated_count: u8,
    parked: bool,
    steps: u32,
}

#[derive(Deserialize)]
struct MinBattery {
    min_pct: u8,
}

define_btree! {
    fn emergency_park(): Rover {
        ["park_leaf"] action(|r| {
            r.parked = true;
            BtStatus::Success
        })
    }
}

fn compile_rover_brain() -> CompiledSyncBt<Rover> {
    let mut reg = BtRegistry::<Rover>::new();
    reg.register_condition("battery_above", |cfg: MinBattery| {
        move |r: &Rover| r.battery >= cfg.min_pct
    })
    .register_action("calibrate_once", |(): ()| {
        |r: &mut Rover| {
            r.calibrated_count += 1;
            BtStatus::Success
        }
    })
    .register_action("step", |(): ()| {
        |r: &mut Rover| {
            r.steps += 1;
            BtStatus::Success
        }
    })
    .register_subtree("emergency_park", |(): ()| emergency_park());

    let spec = parse_spec(
        r#"{
          "version": "0.3",
          "name": "rover_brain",
          "definitions": {
            "calib": {
              "run_once": { "label": "cal", "action": "calibrate_once" }
            }
          },
          "root": {
            "label": "root_seq",
            "sequence": [
              { "label": "c1", "sub": "calib" },
              { "sub": "calib" },
              {
                "fallback": [
                  {
                    "sequence_threshold": {
                      "k": 2,
                      "children": [
                        { "condition": "battery_above", "with": { "min_pct": 50 } },
                        { "retry": { "n": 3, "child": { "action": "step" } } },
                        { "retry_ticks": { "n": 4, "child": { "condition": "battery_above", "with": { "min_pct": 90 } } } }
                      ]
                    }
                  },
                  { "label": "park_sub", "sub": "emergency_park" }
                ]
              }
            ]
          }
        }"#,
    );

    reg.compile_sync(&spec).expect("compile rover_brain")
}

#[test]
fn rover_describe_matches_bt_hierarchy_and_mermaid() {
    let brain = compile_rover_brain();
    let desc = brain.describe();
    assert_eq!(desc.name.as_deref(), Some("rover_brain"));
    assert!(!desc.is_async);

    let root_stage = &desc.stages[0];
    assert_eq!(root_stage.operator, "sequence");
    assert_eq!(root_stage.label.as_deref(), Some("root_seq"));
    assert_eq!(root_stage.children[0].operator, "sub");
    assert_eq!(root_stage.children[0].detail.as_deref(), Some("calib"));
    assert_eq!(
        root_stage.children[2].children[0].detail.as_deref(),
        Some("k = 2")
    );
    assert_eq!(
        root_stage.children[2].children[0].children[1]
            .detail
            .as_deref(),
        Some("n = 3")
    );
    assert_eq!(
        root_stage.children[2].children[0].children[2]
            .detail
            .as_deref(),
        Some("n = 4")
    );
    assert_eq!(
        root_stage.children[2].children[1].detail.as_deref(),
        Some("emergency_park")
    );

    let mermaid = desc.to_mermaid();
    let tree_str = desc.to_tree_string();
    assert!(mermaid.starts_with("flowchart LR"));
    assert!(mermaid.contains("emergency_park"));
    assert!(mermaid.contains("k = 2"));
    assert!(tree_str.contains("pipeline rover_brain [sync]"));
}

#[test]
fn definitions_dag_state_isolation_define_btree_and_xform_pipe() {
    let brain = compile_rover_brain();
    let pipe = xform!(Rover {
        ["alive"] filter(|r| r.battery > 0) =>
        ["brain"] pipe(brain) =>
    });
    assert_eq!(pipe.describe().stages[1].kind, StageKind::Composite);
    assert_eq!(
        pipe.describe().stages[1].detail.as_deref(),
        Some("rover_brain")
    );

    let low_battery = Rover {
        battery: 20,
        calibrated_count: 0,
        parked: false,
        steps: 0,
    };
    let out = pipe
        .collect_sync([
            Rover {
                battery: 0,
                ..low_battery.clone()
            },
            Rover {
                battery: 60,
                ..low_battery.clone()
            },
            low_battery.clone(),
            low_battery.clone(),
            low_battery.clone(),
            low_battery,
        ])
        .unwrap();

    assert_eq!(
        out,
        vec![
            Tick::ok(Rover {
                battery: 60,
                calibrated_count: 2,
                parked: false,
                steps: 1,
            }),
            Tick::running(Rover {
                battery: 20,
                calibrated_count: 0,
                parked: false,
                steps: 1,
            }),
            Tick::running(Rover {
                battery: 20,
                calibrated_count: 0,
                parked: false,
                steps: 1,
            }),
            Tick::running(Rover {
                battery: 20,
                calibrated_count: 0,
                parked: false,
                steps: 1,
            }),
            Tick::ok(Rover {
                battery: 20,
                calibrated_count: 0,
                parked: true,
                steps: 1,
            }),
        ]
    );
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn cooldown_respects_virtual_clock_and_formats_describe_detail() {
    use super::tick_once;
    use core::time::Duration;

    tokio::time::pause();

    let mut reg = BtRegistry::<bool>::new();
    reg.register_action("pass_if_true", |(): ()| {
        |ok: &mut bool| {
            if *ok {
                BtStatus::Success
            } else {
                BtStatus::Failure
            }
        }
    });

    let mut tree = reg
        .compile_sync(&parse_spec(
            r#"{"version":"0.3","root":{"cooldown":{"duration":"200ms","child":{"action":"pass_if_true"}}}}"#,
        ))
        .unwrap();

    assert_eq!(
        tree.describe().stages[0].detail.as_deref(),
        Some("cooldown = 200ms")
    );

    assert_eq!(tick_once(&mut tree, false).unwrap(), Tick::fail(false));
    assert_eq!(tick_once(&mut tree, true).unwrap(), Tick::ok(true));
    tokio::time::advance(Duration::from_millis(100)).await;
    assert_eq!(tick_once(&mut tree, true).unwrap(), Tick::fail(true));
    tokio::time::advance(Duration::from_millis(100)).await;
    assert_eq!(tick_once(&mut tree, true).unwrap(), Tick::ok(true));
}
