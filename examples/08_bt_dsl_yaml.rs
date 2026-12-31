//! Example 08: External YAML Behavior Tree DSL (`bt-dsl-yaml` + `tokio`) demonstrating:
//! - Loading a drone patrol mission from YAML with `definitions`, `switch`, `timeout`, and `parallel_race`
//! - Rendering `.describe().to_mermaid()` before running a single tick
//! - Splicing the runtime-compiled tree into an `xform!` Tokio `run_channel` pipeline
//! - Hot-swapping a second YAML strategy at runtime against the same `BtRegistry` without recompiling

use std::time::Duration;

use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use xform::bt::dsl::{BtRegistry, BtSpec, DslKey};
use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, Describe, StopReason, define_btree, xform};

#[derive(Debug, Clone, PartialEq, Eq)]
struct Drone {
    id: u32,
    battery: u8,
    mode: &'static str,
    calibrated: bool,
    target: String,
}

#[derive(Deserialize)]
struct MinBattery {
    min_pct: u8,
}

#[derive(Deserialize)]
struct DetectCfg {
    label: String,
    delay_ms: u64,
}

define_btree! {
    fn safe_hover(): Drone {
        ["hover"] action(|d| {
            d.target = "hover_hold".to_string();
            BtStatus::Success
        })
    }
}

const AGGRESSIVE_YAML: &str = r#"
version: "0.3"
name: drone_patrol_v1

definitions:
  preflight:
    label: preflight_checks
    sequence:
      - condition: battery_above
        with: { min_pct: 25 }
      - run_once:
          label: imu_boot
          action: calibrate_imu

root:
  label: mission_root
  sequence:
    - sub: preflight
    - label: mode_router
      switch:
        key: flight_mode
        cases:
          patrol:
            timeout:
              duration: "100ms"
              child:
                parallel_race:
                  - label: camera_track
                    action_async: detect_target
                    with: { label: "camera", delay_ms: 10 }
                  - label: lidar_track
                    delay_async:
                      duration: "40ms"
                      child:
                        action_async: detect_target
                        with: { label: "lidar", delay_ms: 5 }
          dock:
            action: align_pad
        default:
          sub: safe_hover
"#;

const CONSERVATIVE_YAML: &str = r#"
version: "0.3"
name: drone_patrol_v2_conservative

root:
  label: conservative_root
  fallback:
    - sequence:
        - condition: battery_above
          with: { min_pct: 60 }
        - action_async: detect_target
          with: { label: "low_power_camera", delay_ms: 5 }
    - label: rtb_fallback
      action: align_pad
"#;

fn build_registry() -> BtRegistry<Drone> {
    let mut reg = BtRegistry::<Drone>::new_clonable();

    reg.register_condition("battery_above", |cfg: MinBattery| {
        move |d: &Drone| d.battery >= cfg.min_pct
    });
    reg.register_action("calibrate_imu", |(): ()| {
        |d: &mut Drone| {
            d.calibrated = true;
            BtStatus::Success
        }
    });
    reg.register_action("align_pad", |(): ()| {
        |d: &mut Drone| {
            d.target = "charging_pad".to_string();
            BtStatus::Success
        }
    });
    reg.register_action_async("detect_target", |cfg: DetectCfg| {
        move |mut d: Drone| {
            let label = cfg.label.clone();
            let delay_ms = cfg.delay_ms;
            async move {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                d.target = label;
                Tick::ok(d)
            }
        }
    });
    reg.register_key("flight_mode", |d: &Drone| DslKey::from(d.mode));
    reg.register_subtree("safe_hover", |(): ()| safe_hover());

    reg
}

async fn run_batch(
    reg: &BtRegistry<Drone>,
    yaml: &str,
    frames: Vec<Drone>,
    print_mermaid: bool,
) -> Vec<Tick<Drone>> {
    let spec = BtSpec::from_yaml_str(yaml).expect("valid YAML mission");
    let brain = reg.compile_async(&spec).expect("valid registry bindings");

    if print_mermaid {
        println!("Mermaid ({}):", spec.name.as_deref().unwrap_or("bt"));
        println!("{}", brain.describe().to_mermaid());
    }

    let actor = xform!(Drone {
        ["active"] filter(|d| d.battery > 0) =>
        ["mission"] pipe_async(brain) =>
    });

    let (in_tx, in_rx) = mpsc::channel(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let cancel = CancellationToken::new();

    let driver = tokio::spawn(actor.run_channel(in_rx, out_tx, cancel));
    for frame in frames {
        in_tx.send(frame).await.unwrap();
    }
    drop(in_tx);

    let mut ticks = Vec::new();
    while let Some(Ok(tick)) = out_rx.recv().await {
        ticks.push(tick);
    }
    let reason = driver.await.unwrap();
    assert_eq!(reason, StopReason::UpstreamClosed);
    ticks
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let reg = build_registry();

    let sample_frames = vec![
        Drone {
            id: 1,
            battery: 45,
            mode: "patrol",
            calibrated: false,
            target: "none".to_string(),
        },
        Drone {
            id: 2,
            battery: 45,
            mode: "idle",
            calibrated: false,
            target: "none".to_string(),
        },
    ];

    let v1_ticks = run_batch(&reg, AGGRESSIVE_YAML, sample_frames.clone(), true).await;
    for tick in &v1_ticks {
        println!(
            "v1 drone {}: status={:?}, calibrated={}, target={}",
            tick.ctx.id, tick.status, tick.ctx.calibrated, tick.ctx.target
        );
    }
    assert_eq!(v1_ticks[0].status, BtStatus::Success);
    assert_eq!(v1_ticks[0].ctx.target, "camera");
    assert_eq!(v1_ticks[1].ctx.target, "hover_hold");

    // Hot-swap to conservative YAML policy at runtime without recompiling Rust.
    let v2_ticks = run_batch(&reg, CONSERVATIVE_YAML, sample_frames, false).await;
    for tick in &v2_ticks {
        println!(
            "v2 drone {}: status={:?}, target={}",
            tick.ctx.id, tick.status, tick.ctx.target
        );
    }
    assert_eq!(v2_ticks[0].status, BtStatus::Success);
    assert_eq!(v2_ticks[0].ctx.target, "charging_pad");
    assert_eq!(v2_ticks[1].ctx.target, "charging_pad");
}
