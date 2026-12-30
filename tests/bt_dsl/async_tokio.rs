//! Tests for `BtRegistry::compile_async`, `CompiledAsyncBt`, non-`Clone` vs clonable registries,
//! compile error diagnostics, and Tokio async/concurrent submodules.

#[cfg(feature = "tokio")]
#[path = "async_tokio/error_hook.rs"]
mod error_hook;
#[cfg(feature = "tokio")]
#[path = "async_tokio/parallel.rs"]
mod parallel;
#[cfg(feature = "tokio")]
#[path = "async_tokio/timers.rs"]
mod timers;

use alloc::vec::Vec;
#[cfg(feature = "tokio")]
use core::ops::ControlFlow;

use serde::Deserialize;
#[cfg(feature = "tokio")]
use xform::AsyncTransducer;
#[cfg(feature = "tokio")]
use xform::bt::dsl::CompiledAsyncBt;
use xform::bt::dsl::{BtRegistry, BtSpec, DslError};
use xform::bt::{BtStatus, Tick};
use xform::{Describe, StageKind};

pub(super) fn parse_spec(json: &str) -> BtSpec {
    #[cfg(feature = "bt-dsl-json")]
    {
        BtSpec::from_json_str(json).expect("parse BtSpec JSON")
    }
    #[cfg(not(feature = "bt-dsl-json"))]
    {
        serde_json::from_str(json).expect("parse BtSpec via dev serde_json")
    }
}

#[cfg(feature = "tokio")]
pub(super) async fn tick_async_once<B, Err>(
    tree: &mut CompiledAsyncBt<B, Err>,
    bb: B,
) -> Result<Tick<B>, Err>
where
    B: Send,
    Err: Send,
{
    let mut out = None;
    let _ = tree
        .push_async(bb, |t| {
            out = Some(t);
            core::future::ready(Ok(ControlFlow::Continue(())))
        })
        .await?;
    Ok(out.expect("CompiledAsyncBt must emit one Tick per input"))
}

// Intentionally NOT `Clone` to prove `BtRegistry::new()` works for non-Clone blackboards in async mode.
struct NonCloneDrone {
    altitude: i32,
    log: Vec<&'static str>,
}

#[derive(Deserialize)]
struct StepCfg {
    delta: i32,
}

#[test]
fn non_clone_registry_compiles_async_leaves() {
    let mut reg = BtRegistry::<NonCloneDrone, &'static str>::new();
    reg.register_condition("high_enough", |(): ()| |d: &NonCloneDrone| d.altitude >= 10)
        .register_action("tag_sync", |(): ()| {
            |d: &mut NonCloneDrone| {
                d.log.push("sync");
                BtStatus::Success
            }
        })
        .register_action_async("climb", |cfg: StepCfg| {
            move |mut d: NonCloneDrone| async move {
                d.altitude += cfg.delta;
                d.log.push("climb");
                Tick::ok(d)
            }
        })
        .register_try_action_async("verify_ceiling", |(): ()| {
            |d: NonCloneDrone| {
                alloc::boxed::Box::pin(async move {
                    if d.altitude > 100 {
                        Err("ceiling")
                    } else {
                        Ok((d, BtStatus::Success))
                    }
                })
            }
        });

    assert!(alloc::format!("{reg:?}").contains("climb"));

    let spec = parse_spec(
        r#"{
          "version": "0.3",
          "name": "non_clone_async",
          "root": {
            "sequence": [
              { "action": "tag_sync" },
              { "action_async": "climb", "with": { "delta": 15 } },
              { "condition": "high_enough" },
              { "try_action_async": "verify_ceiling" }
            ]
          }
        }"#,
    );

    let bt = reg.compile_async(&spec).expect("compile_async");
    assert!(alloc::format!("{bt:?}").contains("CompiledAsyncBt"));
    let desc = bt.describe();
    assert!(desc.is_async);
    assert_eq!(desc.name.as_deref(), Some("non_clone_async"));
    assert_eq!(desc.stages[0].children[1].kind, StageKind::Async);
    assert_eq!(desc.stages[0].children[3].kind, StageKind::Async);
}

#[test]
fn compile_async_reports_unknown_operators_invalid_params_and_feature_gates() {
    let mut reg = BtRegistry::<NonCloneDrone, &'static str>::new();
    reg.register_action("tag_sync", |(): ()| {
        |_: &mut NonCloneDrone| BtStatus::Success
    })
    .register_action_async("climb", |cfg: StepCfg| {
        move |mut d: NonCloneDrone| async move {
            d.altitude += cfg.delta;
            Tick::ok(d)
        }
    });

    assert_eq!(
        reg.compile_async(&parse_spec(
            r#"{"version":"0.3","root":{"action_async":"missing"}}"#
        ))
        .unwrap_err(),
        DslError::UnknownOperator {
            path: "root".into(),
            kind: "action_async",
            name: "missing".into(),
        }
    );
    assert_eq!(
        reg.compile_async(&parse_spec(
            r#"{"version":"0.3","root":{"try_action_async":"missing"}}"#
        ))
        .unwrap_err(),
        DslError::UnknownOperator {
            path: "root".into(),
            kind: "try_action_async",
            name: "missing".into(),
        }
    );
    assert!(matches!(
        reg.compile_async(&parse_spec(
            r#"{"version":"0.3","root":{"action_async":"climb","with":{"delta":"bad"}}}"#
        )),
        Err(DslError::InvalidParams { .. })
    ));

    // Async subtree registered on `reg` is rejected by `compile_sync` with `AsyncInSyncCompile`.
    let mut host_reg = BtRegistry::<u32>::new();
    host_reg.register_subtree_async("async_child", |(): ()| {
        BtRegistry::<u32>::new()
            .compile_async(&parse_spec(r#"{"version":"0.3","root":{"sequence":[]}}"#))
            .unwrap()
    });
    assert_eq!(
        host_reg
            .compile_sync(&parse_spec(
                r#"{"version":"0.3","root":{"sub":"async_child"}}"#
            ))
            .unwrap_err(),
        DslError::AsyncInSyncCompile {
            path: "root".into(),
            operator: "sub",
        }
    );

    #[cfg(not(feature = "tokio"))]
    {
        for (src, op) in [
            (
                r#"{"version":"0.3","root":{"delay_async":{"duration":10,"child":{"action":"tag_sync"}}}}"#,
                "delay_async",
            ),
            (
                r#"{"version":"0.3","root":{"timeout":{"duration":10,"child":{"action":"tag_sync"}}}}"#,
                "timeout",
            ),
            (
                r#"{"version":"0.3","root":{"parallel_race":[]}}"#,
                "parallel_race",
            ),
            (
                r#"{"version":"0.3","root":{"parallel_join":{"join":"j","k":1,"left":{"action":"a"},"right":{"action":"b"}}}}"#,
                "parallel_join",
            ),
        ] {
            assert_eq!(
                reg.compile_async(&parse_spec(src)).unwrap_err(),
                DslError::FeatureRequired {
                    path: "root".into(),
                    operator: op,
                    feature: "tokio",
                }
            );
        }
    }
}

#[cfg(feature = "tokio")]
#[test]
fn clone_required_enforced_on_non_clonable_registry_for_timeout_and_parallel_race() {
    let mut non_clonable = BtRegistry::<u32>::new();
    non_clonable.register_action("noop", |(): ()| |_: &mut u32| BtStatus::Success);

    let timeout_spec = parse_spec(
        r#"{"version":"0.3","root":{"sequence":[{"timeout":{"duration":"50ms","child":{"action":"noop"}}}]}}"#,
    );
    assert_eq!(
        non_clonable.compile_async(&timeout_spec).unwrap_err(),
        DslError::CloneRequired {
            path: "root.sequence[0]".into(),
            operator: "timeout",
        }
    );

    let race_spec = parse_spec(r#"{"version":"0.3","root":{"parallel_race":[{"action":"noop"}]}}"#);
    assert_eq!(
        non_clonable.compile_async(&race_spec).unwrap_err(),
        DslError::CloneRequired {
            path: "root".into(),
            operator: "parallel_race",
        }
    );

    assert_eq!(
        non_clonable
            .compile_async(&parse_spec(
                r#"{"version":"0.3","root":{"parallel_join":{"join":"missing_j","k":1,"left":{"action":"noop"},"right":{"action":"noop"}}}}"#
            ))
            .unwrap_err(),
        DslError::UnknownOperator {
            path: "root".into(),
            kind: "join",
            name: "missing_j".into(),
        }
    );

    let clonable = non_clonable.with_clone();
    assert!(clonable.compile_async(&timeout_spec).is_ok());
    assert!(clonable.compile_async(&race_spec).is_ok());
}
