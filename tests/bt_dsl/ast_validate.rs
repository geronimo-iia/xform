//! `BtSpec` AST parsing (JSON + YAML parity), all 32 operator forms, `DslDuration`, and malformed
//! node rejection tests.

use core::time::Duration;

use xform::bt::dsl::DslDuration;
#[cfg(feature = "bt-dsl-json")]
use xform::bt::dsl::DslError;
#[cfg(all(feature = "bt-dsl-json", feature = "bt-dsl-yaml"))]
use xform::bt::dsl::{BtNodeKind, BtSpec, CompileLimits, DslKey};

#[cfg(all(feature = "bt-dsl-json", feature = "bt-dsl-yaml"))]
const MISSION_JSON: &str = r#"{
  "version": "0.3",
  "name": "drone_patrol",
  "definitions": {
    "preflight": {
      "label": "preflight_checks",
      "sequence": [
        { "condition": "battery_above", "with": { "min_pct": 25 } },
        { "run_once": { "label": "imu_boot", "action": "calibrate_imu" } }
      ]
    }
  },
  "root": {
    "label": "mission_root",
    "sequence": [
      { "sub": "preflight" },
      {
        "label": "mode_router",
        "switch": {
          "key": "flight_mode",
          "cases": {
            "patrol": {
              "timeout": {
                "duration": "300ms",
                "child": {
                  "parallel_race": [
                    {
                      "label": "camera_track",
                      "action_async": "detect_visual_target",
                      "with": { "confidence": 0.85 }
                    },
                    {
                      "label": "lidar_track",
                      "delay_async": {
                        "duration": "20ms",
                        "child": { "action_async": "sweep_lidar" }
                      }
                    }
                  ]
                }
              }
            },
            "dock": {
              "retry_ticks": {
                "n": 3,
                "child": { "try_action": "align_charging_pad" }
              }
            }
          },
          "default": { "action": "hover_hold" }
        }
      }
    ]
  }
}"#;

#[cfg(all(feature = "bt-dsl-json", feature = "bt-dsl-yaml"))]
const MISSION_YAML: &str = r#"
version: "0.3"
name: drone_patrol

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
              duration: "300ms"
              child:
                parallel_race:
                  - label: camera_track
                    action_async: detect_visual_target
                    with: { confidence: 0.85 }
                  - label: lidar_track
                    delay_async:
                      duration: "20ms"
                      child:
                        action_async: sweep_lidar
          dock:
            retry_ticks:
              n: 3
              child:
                try_action: align_charging_pad
        default:
          action: hover_hold
"#;

#[cfg(all(feature = "bt-dsl-json", feature = "bt-dsl-yaml"))]
#[test]
fn mission_json_and_yaml_parity_and_round_trip() {
    let from_json = BtSpec::from_json_str(MISSION_JSON).expect("parse JSON mission");
    let from_slice = BtSpec::from_json_slice(MISSION_JSON.as_bytes()).expect("parse JSON slice");
    let from_yaml = BtSpec::from_yaml_str(MISSION_YAML).expect("parse YAML mission");

    assert_eq!(from_json, from_slice);
    assert_eq!(from_json, from_yaml);
    from_json
        .validate(&CompileLimits::default())
        .expect("mission spec should validate");

    let serialized_json = serde_json::to_string(&from_json).expect("serialize JSON");
    let round_tripped = BtSpec::from_json_str(&serialized_json).expect("re-parse JSON");
    assert_eq!(round_tripped, from_json);

    let serialized_yaml = serde_saphyr::to_string(&from_yaml).expect("serialize YAML");
    let round_tripped_yaml = BtSpec::from_yaml_str(&serialized_yaml).expect("re-parse YAML");
    assert_eq!(round_tripped_yaml, from_yaml);
}

#[cfg(all(feature = "bt-dsl-json", feature = "bt-dsl-yaml"))]
#[test]
fn all_operators_and_selector_alias_parse_and_round_trip() {
    let full_json = r#"{
      "version": "0.3",
      "name": "all_ops",
      "definitions": {
        "helper": { "try_action_async": "remote_call" }
      },
      "root": {
        "sequence": [
          { "condition": "c1" },
          { "action": "a1" },
          { "try_action": "ta1" },
          { "action_async": "aa1" },
          { "sub": "helper" },
          { "sequence_mem": [{ "action": "sm" }] },
          { "sequence_threshold": { "k": 1, "children": [{ "action": "st" }] } },
          { "selector": [{ "action": "sel" }] },
          { "fallback_mem": [{ "action": "fm" }] },
          { "random_fallback": { "rng": "rng1", "children": [{ "action": "rf" }] } },
          { "decision": { "if": "dcond", "then": { "action": "t" }, "else": { "action": "e" } } },
          { "guard": { "if": "gcond", "child": { "action": "g" } } },
          { "switch": { "key": "k1", "cases": { "a": { "action": "sa" } }, "default": { "action": "sd" } } },
          { "invert": { "action": "inv" } },
          { "force_success": { "action": "fs" } },
          { "force_failure": { "action": "ff" } },
          { "run_once": { "action": "ro" } },
          { "cooldown": { "duration": 250, "child": { "action": "cd" } } },
          { "retry": { "n": 2, "child": { "action": "r" } } },
          { "retry_ticks": { "n": 3, "child": { "action": "rt" } } },
          { "retry_until_success": { "action": "rus" } },
          { "retry_until_failure": { "action": "ruf" } },
          { "repeat_n": { "n": 4, "child": { "action": "rn" } } },
          { "repeat_while": { "while": "rwc", "child": { "action": "rw" } } },
          { "repeat_until": { "until": "ruc", "child": { "action": "ru" } } },
          { "do_while": { "while": "dwc", "child": { "action": "dw" } } },
          { "delay_async": { "duration": "500us", "child": { "action": "da" } } },
          { "timeout": { "duration": "1.5s", "child": { "action": "to" } } },
          { "parallel_race": [{ "action": "pr1" }, { "action": "pr2" }] },
          { "parallel_join": { "join": "j1", "k": 2, "left": { "action": "l" }, "right": { "action": "r" } } }
        ]
      }
    }"#;

    let spec = BtSpec::from_json_str(full_json).expect("parse all 32 operator forms");
    spec.validate(&CompileLimits::default())
        .expect("all operators valid");

    let yaml = serde_saphyr::to_string(&spec).expect("to YAML");
    let from_yaml = BtSpec::from_yaml_str(&yaml).expect("from YAML");
    assert_eq!(spec, from_yaml);

    // Confirm YAML integer and boolean switch keys deserialize cleanly.
    let typed_keys_yaml = r#"
version: "0.3"
root:
  switch:
    key: status_code
    cases:
      1: { action: one }
      -2: { action: neg_two }
      true: { action: yes }
    default: { action: other }
"#;
    let keyed = BtSpec::from_yaml_str(typed_keys_yaml).expect("parse typed YAML keys");
    let BtNodeKind::Switch(sw) = &keyed.root.kind else {
        panic!("expected switch");
    };
    assert!(sw.cases.contains_key(&DslKey::I64(1)));
    assert!(sw.cases.contains_key(&DslKey::I64(-2)));
    assert!(sw.cases.contains_key(&DslKey::Bool(true)));
}

#[test]
fn dsl_duration_parsing_and_rejections() {
    assert_eq!(
        serde_json::from_str::<DslDuration>("250").unwrap(),
        DslDuration::from_duration(Duration::from_millis(250))
    );
    assert_eq!(
        serde_json::from_str::<DslDuration>(r#""250ms""#).unwrap(),
        DslDuration::from_duration(Duration::from_millis(250))
    );
    assert_eq!(
        serde_json::from_str::<DslDuration>(r#""1.5s""#).unwrap(),
        DslDuration::from_duration(Duration::from_millis(1_500))
    );
    assert_eq!(
        serde_json::from_str::<DslDuration>(r#""500us""#).unwrap(),
        DslDuration::from_duration(Duration::from_micros(500))
    );
    assert_eq!(
        serde_json::from_str::<DslDuration>(r#""2m""#).unwrap(),
        DslDuration::from_duration(Duration::from_mins(2))
    );
    assert_eq!(DslDuration::parse_str("0ms").unwrap().to_string(), "0ms");

    let sub_us = DslDuration::from_duration(Duration::from_nanos(1_234));
    let json = serde_json::to_string(&sub_us).unwrap();
    assert_eq!(serde_json::from_str::<DslDuration>(&json).unwrap(), sub_us);

    for bad in [
        "-5",
        r#""-10ms""#,
        r#""""#,
        r#""10h""#,
        r#""10ns""#,
        r#""10""#,
        r#"".5s""#,
        r#""5.s""#,
        r#""1.2.3s""#,
    ] {
        assert!(
            serde_json::from_str::<DslDuration>(bad).is_err(),
            "expected `{bad}` to fail"
        );
    }
}

#[cfg(feature = "bt-dsl-json")]
#[test]
fn malformed_node_objects_are_rejected() {
    let missing_op = r#"{"version":"0.3","root":{"label":"empty"}}"#;
    assert!(matches!(
        BtSpec::from_json_str(missing_op),
        Err(DslError::Parse { format: "json", .. })
    ));

    let two_ops = r#"{"version":"0.3","root":{"action":"a","condition":"b"}}"#;
    assert!(matches!(
        BtSpec::from_json_str(two_ops),
        Err(DslError::Parse { format: "json", .. })
    ));

    let unknown_op = r#"{"version":"0.3","root":{"warp_drive":"a"}}"#;
    assert!(matches!(
        BtSpec::from_json_str(unknown_op),
        Err(DslError::Parse { format: "json", .. })
    ));
}
