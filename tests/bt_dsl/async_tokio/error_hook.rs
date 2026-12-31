//! Tests for `CompiledAsyncBt::on_error` hook and `ErrorContext`.

use alloc::format;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use std::sync::Mutex;

use xform::AsyncTransducer;
use xform::bt::Tick;
use xform::bt::dsl::BtRegistry;

use super::parse_spec;

#[tokio::test]
async fn async_on_error_hook_captures_context_and_fallback_label() {
    let mut reg = BtRegistry::<u32, &'static str>::new();
    reg.register_try_action_async("launch_seq", |(): ()| {
        |_: u32| async move { Err::<Tick<u32>, _>("ignition_fail") }
    });

    let spec = parse_spec(
        r#"{
          "version": "0.3",
          "root": { "try_action_async": "launch_seq" }
        }"#,
    );

    let captured: Arc<Mutex<Vec<String>>> = Arc::default();
    let cap_clone = Arc::clone(&captured);
    let tree = reg.compile_async(&spec).unwrap().on_error(move |ctx, err| {
        cap_clone.lock().unwrap().push(format!(
            "{}/{}: {err}",
            ctx.operator,
            ctx.label.unwrap_or("")
        ));
    });
    assert!(format!("{tree:?}").contains("on_error: true"));

    assert_eq!(tree.collect_async([1]).await, Err("ignition_fail"));
    assert_eq!(
        *captured.lock().unwrap(),
        vec!["try_action_async/launch_seq: ignition_fail"]
    );
}
