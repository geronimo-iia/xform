//! Demonstrates `on_error` hook observability with effective fallback labels on a
//! `CompiledAsyncBt` built inline from a `BtSpec` (no YAML/JSON parser required).
//!
//! Run with: `cargo run --example 09_bt_dsl_error_hook --features "bt-dsl,tokio"`

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use xform::AsyncTransducer;
use xform::bt::dsl::{BtNodeKind, BtNodeSpec, BtRegistry, BtSpec, SPEC_VERSION};
use xform::bt::{BtStatus, Tick};

struct Drone {
    battery: u8,
    armed: bool,
    waypoint: Option<&'static str>,
}

fn leaf(kind: BtNodeKind) -> BtNodeSpec {
    BtNodeSpec {
        label: None,
        with: None,
        kind,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut reg = BtRegistry::<Drone, &'static str>::new();
    reg.register_condition("battery_ok", |(): ()| |d: &Drone| d.battery >= 20)
        .register_try_action("arm_motors", |(): ()| {
            |d: &mut Drone| {
                if d.battery < 50 {
                    Err("motor_fault")
                } else {
                    d.armed = true;
                    Ok(BtStatus::Success)
                }
            }
        })
        .register_action_async("fly_to_wp", |(): ()| {
            |mut d: Drone| async move {
                d.waypoint = Some("alpha");
                Tick::ok(d)
            }
        });

    let spec = BtSpec {
        version: SPEC_VERSION.to_owned(),
        name: Some("drone_mission".to_owned()),
        definitions: BTreeMap::new(),
        root: leaf(BtNodeKind::Sequence(vec![
            leaf(BtNodeKind::Condition("battery_ok".to_owned())),
            leaf(BtNodeKind::TryAction("arm_motors".to_owned())),
            leaf(BtNodeKind::ActionAsync("fly_to_wp".to_owned())),
        ])),
    };

    let failures: Arc<Mutex<Vec<String>>> = Arc::default();
    let captured = Arc::clone(&failures);

    let tree = reg
        .compile_async(&spec)
        .expect("compile mission BT")
        .on_error(move |ctx, err| {
            let entry = format!("{}/{}: {err}", ctx.operator, ctx.label.unwrap_or(""));
            println!("on_error -> {entry}");
            captured.lock().unwrap().push(entry);
        });

    let drone = Drone {
        battery: 35,
        armed: false,
        waypoint: None,
    };

    let result = tree.collect_async([drone]).await;
    assert_eq!(result.err(), Some("motor_fault"));

    let log = failures.lock().unwrap();
    assert_eq!(log.as_slice(), ["try_action/arm_motors: motor_fault"]);
    println!("Captured {} failure(s).", log.len());
}
