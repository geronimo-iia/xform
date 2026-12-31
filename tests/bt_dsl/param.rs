//! `ParamValue` serialization, deserialization, cross-format parity, and path-preserving
//! `ParamValue::deserialize_into` tests.

use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use serde::Deserialize;
use xform::bt::dsl::ParamValue;

#[derive(Debug, PartialEq, Deserialize)]
struct InnerCfg {
    threshold: u8,
    #[serde(default = "default_gain")]
    gain: f32,
}

fn default_gain() -> f32 {
    1.5
}

#[derive(Debug, PartialEq, Deserialize)]
struct NestedCfg {
    name: String,
    enabled: bool,
    offset: i32,
    inner: InnerCfg,
    items: Vec<ItemCfg>,
    #[serde(default)]
    optional_note: Option<String>,
}

#[derive(Debug, PartialEq, Deserialize)]
struct ItemCfg {
    id: u32,
    weight: f64,
}

#[derive(Debug, PartialEq, Deserialize)]
enum ModeCfg {
    Idle,
    Speed(u32),
    Range(i32, i32),
    Patrol { laps: u16, reverse: bool },
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(tag = "kind")]
enum TaggedCfg {
    Linear { slope: f64 },
    Step { cutoff: u32 },
}

#[derive(Debug, PartialEq, Deserialize)]
struct AllDefaultCfg {
    #[serde(default = "default_retries")]
    retries: usize,
    #[serde(default)]
    verbose: bool,
}

fn default_retries() -> usize {
    3
}

#[derive(Debug, PartialEq, Deserialize)]
struct NewtypeId(u64);

#[derive(Debug, PartialEq, Deserialize)]
struct UnitMarker;

#[test]
fn deserialize_nested_struct_with_defaults_and_options() {
    let val: ParamValue = serde_json::from_str(
        r#"{
            "name": "rover",
            "enabled": true,
            "offset": -12,
            "inner": { "threshold": 42 },
            "items": [
                { "id": 1, "weight": 0.25 },
                { "id": 2, "weight": 2 }
            ]
        }"#,
    )
    .expect("parse ParamValue");

    let cfg: NestedCfg = val.deserialize_into().expect("deserialize NestedCfg");
    assert_eq!(
        cfg,
        NestedCfg {
            name: "rover".into(),
            enabled: true,
            offset: -12,
            inner: InnerCfg {
                threshold: 42,
                gain: 1.5,
            },
            items: vec![
                ItemCfg {
                    id: 1,
                    weight: 0.25,
                },
                ItemCfg { id: 2, weight: 2.0 },
            ],
            optional_note: None,
        }
    );
}

#[test]
fn deserialize_unit_newtype_and_all_default_from_null_or_empty_map() {
    let empty_map = ParamValue::Map(BTreeMap::new());

    ParamValue::Null
        .deserialize_into::<()>()
        .expect("Null -> ()");
    empty_map.deserialize_into::<()>().expect("empty Map -> ()");
    ParamValue::Null
        .deserialize_into::<UnitMarker>()
        .expect("Null -> UnitMarker");
    assert_eq!(
        ParamValue::Null
            .deserialize_into::<Option<u32>>()
            .expect("Null -> None"),
        None
    );
    assert_eq!(
        ParamValue::U64(99)
            .deserialize_into::<Option<u32>>()
            .expect("U64 -> Some"),
        Some(99)
    );
    assert_eq!(
        ParamValue::U64(7)
            .deserialize_into::<NewtypeId>()
            .expect("NewtypeId"),
        NewtypeId(7)
    );
    assert_eq!(
        ParamValue::Null
            .deserialize_into::<AllDefaultCfg>()
            .expect("Null -> AllDefaultCfg"),
        AllDefaultCfg {
            retries: 3,
            verbose: false,
        }
    );
    assert_eq!(
        empty_map
            .deserialize_into::<AllDefaultCfg>()
            .expect("empty Map -> AllDefaultCfg"),
        AllDefaultCfg {
            retries: 3,
            verbose: false,
        }
    );

    let non_empty: ParamValue = serde_json::from_str(r#"{"unexpected": 1}"#).unwrap();
    assert!(non_empty.deserialize_into::<()>().is_err());
}

#[test]
fn deserialize_enums_externally_and_internally_tagged() {
    let idle: ParamValue = serde_json::from_str(r#""Idle""#).unwrap();
    assert_eq!(idle.deserialize_into::<ModeCfg>().unwrap(), ModeCfg::Idle);

    let idle_null: ParamValue = serde_json::from_str(r#"{"Idle": null}"#).unwrap();
    assert_eq!(
        idle_null.deserialize_into::<ModeCfg>().unwrap(),
        ModeCfg::Idle
    );

    let speed: ParamValue = serde_json::from_str(r#"{"Speed": 120}"#).unwrap();
    assert_eq!(
        speed.deserialize_into::<ModeCfg>().unwrap(),
        ModeCfg::Speed(120)
    );

    let range: ParamValue = serde_json::from_str(r#"{"Range": [-10, 25]}"#).unwrap();
    assert_eq!(
        range.deserialize_into::<ModeCfg>().unwrap(),
        ModeCfg::Range(-10, 25)
    );

    let patrol: ParamValue =
        serde_json::from_str(r#"{"Patrol": {"laps": 4, "reverse": true}}"#).unwrap();
    assert_eq!(
        patrol.deserialize_into::<ModeCfg>().unwrap(),
        ModeCfg::Patrol {
            laps: 4,
            reverse: true,
        }
    );

    let tagged: ParamValue = serde_json::from_str(r#"{"kind": "Step", "cutoff": 50}"#).unwrap();
    assert_eq!(
        tagged.deserialize_into::<TaggedCfg>().unwrap(),
        TaggedCfg::Step { cutoff: 50 }
    );
}

#[test]
fn deserialize_reports_nested_field_and_index_error_paths() {
    let bad_inner: ParamValue = serde_json::from_str(
        r#"{
            "name": "rover",
            "enabled": true,
            "offset": 0,
            "inner": { "threshold": "high" },
            "items": []
        }"#,
    )
    .unwrap();
    let err = bad_inner.deserialize_into::<NestedCfg>().unwrap_err();
    assert_eq!(err.path(), "inner.threshold");
    assert!(err.to_string().contains("at `inner.threshold`:"));

    let bad_seq_item: ParamValue = serde_json::from_str(
        r#"{
            "name": "rover",
            "enabled": true,
            "offset": 0,
            "inner": { "threshold": 10 },
            "items": [
                { "id": 1, "weight": 1.0 },
                { "id": 2, "weight": "heavy" }
            ]
        }"#,
    )
    .unwrap();
    let err = bad_seq_item.deserialize_into::<NestedCfg>().unwrap_err();
    assert_eq!(err.path(), "items[1].weight");

    let bad_enum_field: ParamValue =
        serde_json::from_str(r#"{"Patrol": {"laps": "many", "reverse": false}}"#).unwrap();
    let err = bad_enum_field.deserialize_into::<ModeCfg>().unwrap_err();
    assert_eq!(err.path(), "Patrol.laps");

    let bad_vec_elem: ParamValue = serde_json::from_str(r#"[1, 2, "three"]"#).unwrap();
    let err = bad_vec_elem.deserialize_into::<Vec<u32>>().unwrap_err();
    assert_eq!(err.path(), "[2]");

    // Confirm `core::error::Error` trait implementation compiles and formats.
    let dyn_err: &dyn core::error::Error = &err;
    assert!(dyn_err.to_string().contains("[2]"));
}

#[cfg(feature = "bt-dsl-yaml")]
#[test]
fn param_value_json_and_yaml_round_trip_parity() {
    let json_val: ParamValue = serde_json::from_str(
        r#"{"flag": true, "neg": -7, "pos": 25, "ratio": 0.5, "empty": null, "list": [1, "a"]}"#,
    )
    .unwrap();
    let yaml_val: ParamValue = serde_saphyr::from_str(
        "flag: true\nneg: -7\npos: 25\nratio: 0.5\nempty: null\nlist:\n  - 1\n  - a\n",
    )
    .unwrap();
    assert_eq!(json_val, yaml_val);

    let re_json = serde_json::to_string(&json_val).unwrap();
    let back: ParamValue = serde_json::from_str(&re_json).unwrap();
    assert_eq!(back, json_val);
}
