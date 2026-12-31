//! Tests for `CompiledSyncBt::on_error` hook and `ErrorContext`.

use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use std::sync::Mutex;

use xform::SyncTransducer;
use xform::bt::BtStatus;
use xform::bt::dsl::BtRegistry;

use super::parse_spec;

#[test]
fn sync_on_error_hook_receives_operator_and_label() {
    let mut reg = BtRegistry::<u32, &'static str>::new();
    reg.register_try_action("arm_motors", |(): ()| {
        |x: &mut u32| {
            if *x == 0 {
                Err("motor_fault")
            } else {
                Ok(BtStatus::Success)
            }
        }
    });

    let spec = parse_spec(
        r#"{
          "version": "0.3",
          "root": { "try_action": "arm_motors" }
        }"#,
    );

    let captured: Arc<Mutex<Vec<String>>> = Arc::default();
    let cap_clone = Arc::clone(&captured);
    let tree = reg.compile_sync(&spec).unwrap().on_error(move |ctx, err| {
        cap_clone.lock().unwrap().push(format!(
            "{}/{}: {err}",
            ctx.operator,
            ctx.label.unwrap_or("")
        ));
    });

    assert_eq!(tree.collect_sync([0]), Err("motor_fault"));
    assert_eq!(
        *captured.lock().unwrap(),
        vec!["try_action/arm_motors: motor_fault"]
    );
}

#[test]
fn sync_on_error_hook_not_called_on_bt_failure() {
    let mut reg = BtRegistry::<u32, &'static str>::new();
    reg.register_try_action("check_val", |(): ()| |_: &mut u32| Ok(BtStatus::Failure));

    let spec = parse_spec(
        r#"{
          "version": "0.3",
          "root": { "label": "chk", "try_action": "check_val" }
        }"#,
    );

    let captured: Arc<Mutex<Vec<String>>> = Arc::default();
    let cap_clone = Arc::clone(&captured);
    let tree = reg.compile_sync(&spec).unwrap().on_error(move |ctx, err| {
        cap_clone.lock().unwrap().push(format!(
            "{}/{}: {err}",
            ctx.operator,
            ctx.label.unwrap_or("")
        ));
    });

    let out = tree.collect_sync([1]).unwrap();
    assert_eq!(out[0].status, BtStatus::Failure);
    assert!(captured.lock().unwrap().is_empty());
}

#[test]
fn sync_on_error_hook_called_once_per_failing_tick_even_under_retry() {
    let mut reg = BtRegistry::<u32, &'static str>::new();
    reg.register_try_action("flaky", |(): ()| |_: &mut u32| Err("boom"));

    let spec = parse_spec(
        r#"{
          "version": "0.3",
          "root": { "retry": { "n": 5, "child": { "label": "step", "try_action": "flaky" } } }
        }"#,
    );

    let captured: Arc<Mutex<Vec<String>>> = Arc::default();
    let cap_clone = Arc::clone(&captured);
    let tree = reg.compile_sync(&spec).unwrap().on_error(move |ctx, err| {
        cap_clone.lock().unwrap().push(format!(
            "{}/{}: {err}",
            ctx.operator,
            ctx.label.unwrap_or("")
        ));
    });

    assert_eq!(tree.collect_sync([1]), Err("boom"));
    assert_eq!(*captured.lock().unwrap(), vec!["try_action/step: boom"]);
}

#[test]
fn sync_without_error_hook_runs_normally() {
    let mut reg = BtRegistry::<u32, &'static str>::new();
    reg.register_try_action("ok_op", |(): ()| |_: &mut u32| Ok(BtStatus::Success));

    let spec = parse_spec(r#"{"version":"0.3","root":{"try_action":"ok_op"}}"#);
    let tree = reg.compile_sync(&spec).unwrap();
    assert!(format!("{tree:?}").contains("on_error: false"));
    assert_eq!(
        tree.collect_sync([42]).unwrap()[0].status,
        BtStatus::Success
    );
}
