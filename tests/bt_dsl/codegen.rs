//! Tests for static `::xform::bt!(...)` source generation (`emit_bt_macro_source`).

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::string::ToString as _;
use alloc::vec;

use xform::bt::dsl::{
    BtNodeKind, BtNodeSpec, BtSpec, CountChildSpec, DecisionSpec, DslDuration, DslError, DslKey,
    DurationChildSpec, GuardSpec, ParallelJoinSpec, ParamValue, RandomFallbackSpec,
    RepeatUntilSpec, RepeatWhileSpec, SPEC_VERSION, SequenceThresholdSpec, SwitchSpec,
    emit_bt_macro_source,
};

fn spec_with_root(root: BtNodeSpec) -> BtSpec {
    BtSpec {
        version: SPEC_VERSION.to_string(),
        name: Some("rover_firmware".to_string()),
        definitions: BTreeMap::new(),
        root,
    }
}

fn node(kind: BtNodeKind) -> BtNodeSpec {
    BtNodeSpec::new(kind)
}

fn labeled(label: &str, kind: BtNodeKind) -> BtNodeSpec {
    BtNodeSpec {
        label: Some(label.to_string()),
        with: None,
        kind,
    }
}

#[test]
fn emits_inlined_definitions_and_external_sub() {
    let mut defs = BTreeMap::new();
    defs.insert(
        "preflight".to_string(),
        node(BtNodeKind::Sequence(vec![
            labeled("bat", BtNodeKind::Condition("sensors::battery_ok".into())),
            node(BtNodeKind::RunOnce(Box::new(node(BtNodeKind::Action(
                "calibrate_imu".into(),
            ))))),
        ])),
    );

    let spec = BtSpec {
        version: SPEC_VERSION.to_string(),
        name: Some("mission".to_string()),
        definitions: defs,
        root: labeled(
            "root_seq",
            BtNodeKind::Sequence(vec![
                labeled("pre", BtNodeKind::Sub("preflight".into())),
                node(BtNodeKind::Sub("emergency_park".into())),
            ]),
        ),
    };

    let src = emit_bt_macro_source(&spec, "Rover", "::core::convert::Infallible").unwrap();
    assert!(src.starts_with("::xform::bt!(Rover, ::core::convert::Infallible {\n"));
    assert!(src.contains("[\"root_seq\"] sequence ["));
    assert!(src.contains("[\"pre\"] sequence ["));
    assert!(src.contains("[\"bat\"] condition(sensors::battery_ok)"));
    assert!(src.contains("run_once(\n"));
    assert!(src.contains("action(calibrate_imu)"));
    assert!(src.contains("sub(emergency_park())"));
    assert!(src.ends_with("\n})\n"));
}

#[test]
fn emits_composites_decorators_and_loops() {
    let root = node(BtNodeKind::SequenceMem(vec![
        node(BtNodeKind::SequenceThreshold(SequenceThresholdSpec {
            k: 1,
            children: vec![node(BtNodeKind::Condition("ok_a".into()))],
        })),
        node(BtNodeKind::RandomFallback(RandomFallbackSpec {
            rng: "pick_idx".into(),
            with: None,
            children: vec![node(BtNodeKind::Action("act_a".into()))],
        })),
        node(BtNodeKind::Decision(DecisionSpec {
            cond: "is_ready".into(),
            with: None,
            then: Box::new(node(BtNodeKind::Guard(GuardSpec {
                cond: "is_safe".into(),
                with: None,
                child: Box::new(node(BtNodeKind::Invert(Box::new(node(
                    BtNodeKind::ForceSuccess(Box::new(node(BtNodeKind::ForceFailure(Box::new(
                        node(BtNodeKind::Retry(CountChildSpec {
                            n: 2,
                            child: Box::new(node(BtNodeKind::RepeatN(CountChildSpec {
                                n: 4,
                                child: Box::new(node(BtNodeKind::Action("step".into()))),
                            }))),
                        })),
                    ))))),
                ))))),
            }))),
            otherwise: Box::new(node(BtNodeKind::FallbackMem(vec![
                node(BtNodeKind::RetryUntilSuccess(Box::new(node(
                    BtNodeKind::RepeatWhile(RepeatWhileSpec {
                        cond: "keep_going".into(),
                        with: None,
                        child: Box::new(node(BtNodeKind::Action("tick_a".into()))),
                    }),
                )))),
                node(BtNodeKind::RetryUntilFailure(Box::new(node(
                    BtNodeKind::RepeatUntil(RepeatUntilSpec {
                        cond: "is_done".into(),
                        with: None,
                        child: Box::new(node(BtNodeKind::DoWhile(RepeatWhileSpec {
                            cond: "more".into(),
                            with: None,
                            child: Box::new(node(BtNodeKind::Action("tick_b".into()))),
                        }))),
                    }),
                )))),
            ]))),
        })),
    ]));

    let src = emit_bt_macro_source(&spec_with_root(root), "Drone", "&'static str").unwrap();

    for expected in [
        "sequence_mem [",
        "sequence_threshold(1, [",
        "random_fallback(pick_idx, [",
        "decision(",
        "guard(is_safe,",
        "invert(",
        "force_success(",
        "force_failure(",
        "retry(2,",
        "repeat_n(4,",
        "fallback_mem [",
        "retry_until_success(",
        "repeat_while(keep_going,",
        "retry_until_failure(",
        "repeat_until(is_done,",
        "do_while(",
    ] {
        assert!(src.contains(expected), "missing `{expected}` in:\n{src}");
    }
}

#[test]
fn emits_switch_and_tokio_timers() {
    let mut cases = BTreeMap::new();
    cases.insert(
        DslKey::String("patrol".into()),
        node(BtNodeKind::Timeout(DurationChildSpec {
            duration: DslDuration::from_millis(250),
            child: Box::new(node(BtNodeKind::ParallelRace(vec![
                node(BtNodeKind::ActionAsync("camera_track".into())),
                node(BtNodeKind::DelayAsync(DurationChildSpec {
                    duration: DslDuration::parse_str("1.5s").unwrap(),
                    child: Box::new(node(BtNodeKind::TryActionAsync("lidar_sweep".into()))),
                })),
            ]))),
        })),
    );
    cases.insert(
        DslKey::I64(2),
        node(BtNodeKind::RetryTicks(CountChildSpec {
            n: 3,
            child: Box::new(node(BtNodeKind::TryAction("dock".into()))),
        })),
    );
    cases.insert(
        DslKey::Bool(true),
        node(BtNodeKind::Cooldown(DurationChildSpec {
            duration: DslDuration::parse_str("2s").unwrap(),
            child: Box::new(node(BtNodeKind::Action("ping".into()))),
        })),
    );

    let root = node(BtNodeKind::Switch(SwitchSpec {
        key: "flight_mode".into(),
        cases,
        default: Box::new(node(BtNodeKind::Action("hover".into()))),
    }));

    let src = emit_bt_macro_source(&spec_with_root(root), "Drone", "&'static str").unwrap();

    for expected in [
        "switch(",
        "flight_mode,",
        "\"patrol\" =>",
        "timeout(::core::time::Duration::from_millis(250u64),",
        "parallel_race([",
        "delay_async(::core::time::Duration::new(1u64, 500000000u32),",
        "try_action_async(lidar_sweep)",
        "2 =>",
        "retry_ticks(3,",
        "true =>",
        "cooldown(::core::time::Duration::from_secs(2u64),",
    ] {
        assert!(src.contains(expected), "missing `{expected}` in:\n{src}");
    }
}

#[test]
fn rejects_non_null_with_parameters() {
    let mut map = BTreeMap::new();
    map.insert("min_pct".to_string(), ParamValue::U64(25));
    let spec = spec_with_root(BtNodeSpec {
        label: None,
        with: Some(ParamValue::Map(map)),
        kind: BtNodeKind::Condition("battery_above".into()),
    });

    let err = emit_bt_macro_source(&spec, "Rover", "Infallible").unwrap_err();
    assert!(matches!(err, DslError::InvalidParams { ref path, .. } if path == "root"));
    assert!(err.to_string().contains("with"));

    // Explicit `ParamValue::Null` is treated as parameterless and succeeds.
    let null_spec = spec_with_root(BtNodeSpec {
        label: None,
        with: Some(ParamValue::Null),
        kind: BtNodeKind::Condition("battery_ok".into()),
    });
    assert!(emit_bt_macro_source(&null_spec, "Rover", "Infallible").is_ok());
}

#[test]
fn rejects_inner_with_invalid_identifiers_empty_types_and_parallel_join() {
    // Inner `with` on guard
    let guard_spec = spec_with_root(node(BtNodeKind::Guard(GuardSpec {
        cond: "check".into(),
        with: Some(ParamValue::Bool(true)),
        child: Box::new(node(BtNodeKind::Action("go".into()))),
    })));
    assert!(matches!(
        emit_bt_macro_source(&guard_spec, "Rover", "Infallible"),
        Err(DslError::InvalidParams { .. })
    ));

    // Invalid Rust identifier
    let bad_id = spec_with_root(node(BtNodeKind::Action("bad-ident".into())));
    assert!(matches!(
        emit_bt_macro_source(&bad_id, "Rover", "Infallible"),
        Err(DslError::InvalidParams { .. })
    ));

    // Empty bb_ty / err_ty
    let ok_spec = spec_with_root(node(BtNodeKind::Action("go".into())));
    assert!(matches!(
        emit_bt_macro_source(&ok_spec, "  ", "Infallible"),
        Err(DslError::InvalidParams { .. })
    ));
    assert!(matches!(
        emit_bt_macro_source(&ok_spec, "Rover", ""),
        Err(DslError::InvalidParams { .. })
    ));

    // parallel_join cannot be emitted statically
    let join_spec = spec_with_root(node(BtNodeKind::ParallelJoin(ParallelJoinSpec {
        join: "io_bus".into(),
        k: 2,
        left: Box::new(node(BtNodeKind::Action("left_op".into()))),
        right: Box::new(node(BtNodeKind::Action("right_op".into()))),
    })));
    let err = emit_bt_macro_source(&join_spec, "Drone", "Infallible").unwrap_err();
    assert!(
        matches!(err, DslError::InvalidParams { ref operator, .. } if operator == "parallel_join")
    );
}

#[test]
fn propagates_validation_errors_before_emission() {
    let mut bad_version = spec_with_root(node(BtNodeKind::Action("go".into())));
    bad_version.version = "0.1".to_string();
    assert!(matches!(
        emit_bt_macro_source(&bad_version, "Rover", "Infallible"),
        Err(DslError::UnsupportedVersion { .. })
    ));

    let mut defs = BTreeMap::new();
    defs.insert("a".to_string(), node(BtNodeKind::Sub("b".into())));
    defs.insert("b".to_string(), node(BtNodeKind::Sub("a".into())));
    let cyclic = BtSpec {
        version: SPEC_VERSION.to_string(),
        name: None,
        definitions: defs,
        root: node(BtNodeKind::Sub("a".into())),
    };
    assert!(matches!(
        emit_bt_macro_source(&cyclic, "Rover", "Infallible"),
        Err(DslError::CyclicDefinition { .. })
    ));
}
