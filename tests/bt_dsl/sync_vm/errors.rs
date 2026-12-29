//! Compile-time error diagnostics tests for `BtRegistry::compile_sync`:
//! `UnknownOperator`, `InvalidParams`, `AsyncInSyncCompile`, and `no_std` `FeatureRequired`.

use serde::Deserialize;
use xform::bt::dsl::{BtRegistry, DslError};

use super::parse_spec;

#[derive(Deserialize)]
struct ThresholdCfg {
    min: i32,
}

#[test]
fn compile_sync_reports_unknown_operators_and_invalid_params() {
    let mut reg = BtRegistry::<i32>::new();
    reg.register_condition("min_val", |cfg: ThresholdCfg| move |x: &i32| *x >= cfg.min);

    let unknown_cases = [
        (
            r#"{"version":"0.3","root":{"condition":"missing_c"}}"#,
            "condition",
            "missing_c",
            "root",
        ),
        (
            r#"{"version":"0.3","root":{"action":"missing_a"}}"#,
            "action",
            "missing_a",
            "root",
        ),
        (
            r#"{"version":"0.3","root":{"try_action":"missing_ta"}}"#,
            "try_action",
            "missing_ta",
            "root",
        ),
        (
            r#"{"version":"0.3","root":{"sub":"missing_sub"}}"#,
            "sub",
            "missing_sub",
            "root",
        ),
        (
            r#"{"version":"0.3","root":{"switch":{"key":"missing_k","cases":{},"default":{"condition":"min_val","with":{"min":0}}}}}"#,
            "key",
            "missing_k",
            "root",
        ),
        (
            r#"{"version":"0.3","root":{"random_fallback":{"rng":"missing_r","children":[]}}}"#,
            "rng",
            "missing_r",
            "root",
        ),
    ];
    for (src, expected_kind, expected_name, expected_path) in unknown_cases {
        let err = reg.compile_sync(&parse_spec(src)).unwrap_err();
        assert_eq!(
            err,
            DslError::UnknownOperator {
                path: expected_path.into(),
                kind: expected_kind,
                name: expected_name.into(),
            }
        );
    }

    let bad_param = parse_spec(
        r#"{"version":"0.3","root":{"sequence":[{"condition":"min_val","with":{"min":"oops"}}]}}"#,
    );
    match reg.compile_sync(&bad_param).unwrap_err() {
        DslError::InvalidParams {
            path,
            operator,
            error,
        } => {
            assert_eq!(path, "root.sequence[0]");
            assert_eq!(operator, "min_val");
            assert_eq!(error.path(), "min");
        }
        other => panic!("expected InvalidParams, got {other:?}"),
    }

    let bad_seq_with = parse_spec(r#"{"version":"0.3","root":{"sequence":[],"with":{"bad":1}}}"#);
    assert!(matches!(
        reg.compile_sync(&bad_seq_with),
        Err(DslError::InvalidParams { .. })
    ));
}

#[test]
fn compile_sync_rejects_async_and_tokio_operators() {
    let mut reg = BtRegistry::<i32>::new();
    reg.register_condition("min_val", |cfg: ThresholdCfg| move |x: &i32| *x >= cfg.min);

    let async_cases = [
        (
            r#"{"version":"0.3","root":{"action_async":"a"}}"#,
            "action_async",
            "root",
        ),
        (
            r#"{"version":"0.3","root":{"try_action_async":"a"}}"#,
            "try_action_async",
            "root",
        ),
        (
            r#"{"version":"0.3","root":{"delay_async":{"duration":10,"child":{"condition":"min_val","with":{"min":0}}}}}"#,
            "delay_async",
            "root",
        ),
        (
            r#"{"version":"0.3","root":{"timeout":{"duration":10,"child":{"condition":"min_val","with":{"min":0}}}}}"#,
            "timeout",
            "root",
        ),
        (
            r#"{"version":"0.3","root":{"parallel_race":[]}}"#,
            "parallel_race",
            "root",
        ),
        (
            r#"{"version":"0.3","definitions":{"p":{"parallel_join":{"join":"j","k":1,"left":{"action":"l"},"right":{"action":"r"}}}},"root":{"sub":"p"}}"#,
            "parallel_join",
            "root.sub[p]",
        ),
    ];
    for (src, expected_op, expected_path) in async_cases {
        assert_eq!(
            reg.compile_sync(&parse_spec(src)).unwrap_err(),
            DslError::AsyncInSyncCompile {
                path: expected_path.into(),
                operator: expected_op,
            }
        );
    }

    #[cfg(not(feature = "std"))]
    {
        let cd = parse_spec(
            r#"{"version":"0.3","root":{"cooldown":{"duration":50,"child":{"condition":"min_val","with":{"min":0}}}}}"#,
        );
        assert_eq!(
            reg.compile_sync(&cd).unwrap_err(),
            DslError::FeatureRequired {
                path: "root".into(),
                operator: "cooldown",
                feature: "std",
            }
        );
    }
}
