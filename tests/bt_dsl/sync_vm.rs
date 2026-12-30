//! Comprehensive tests for `BtRegistry`, `CompiledSyncBt` leaves/composites/decorators/loops,
//! compile error diagnostics, `definitions` reuse, `define_btree!` splicing, `xform!` `pipe`,
//! `Describe::to_mermaid()`, virtual-clock `cooldown`, and `tracing`.

#[cfg(feature = "std")]
#[path = "sync_vm/error_hook.rs"]
mod error_hook;
#[path = "sync_vm/errors.rs"]
mod errors;
#[path = "sync_vm/integration.rs"]
mod integration;
#[cfg(all(feature = "std", feature = "tracing"))]
#[path = "sync_vm/tracing.rs"]
mod tracing_tests;

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::ops::ControlFlow;
use core::sync::atomic::{AtomicUsize, Ordering};

use serde::Deserialize;
use xform::bt::dsl::{BtRegistry, BtSpec, CompiledSyncBt, DslKey};
use xform::bt::{BtStatus, Tick};
use xform::{StepFlow, SyncTransducer};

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

pub(super) fn tick_once<B, Err>(tree: &mut CompiledSyncBt<B, Err>, bb: B) -> Result<Tick<B>, Err> {
    let mut out = None;
    let _ = tree.push_sync(bb, |t| {
        out = Some(t);
        Ok(ControlFlow::Continue(()))
    })?;
    Ok(out.expect("BT must emit one Tick per input"))
}

#[derive(Clone, Copy)]
pub(super) struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    pub(super) const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub(super) fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub(super) fn range_usize(&mut self, upper: usize) -> usize {
        usize::try_from(self.next_u64() % (upper as u64)).expect("fits usize")
    }
}

// Intentionally NOT `Clone`, `Copy`, `Default`, or `Debug` to verify non-Clone blackboard support.
struct RawBb {
    val: i32,
    tag: &'static str,
    log: Vec<&'static str>,
}

impl RawBb {
    fn new(val: i32, tag: &'static str) -> Self {
        Self {
            val,
            tag,
            log: Vec::new(),
        }
    }
}

#[derive(Deserialize)]
struct ThresholdCfg {
    min: i32,
}

#[derive(Deserialize)]
struct DeltaCfg {
    delta: i32,
}

#[test]
fn registry_deserializes_params_once_and_supports_non_clone_blackboard() {
    static PARSE_CALLS: AtomicUsize = AtomicUsize::new(0);

    let mut reg = BtRegistry::<RawBb, &'static str>::default();
    reg.register_condition("at_least", |cfg: ThresholdCfg| {
        PARSE_CALLS.fetch_add(1, Ordering::SeqCst);
        move |b: &RawBb| b.val >= cfg.min
    })
    .register_action("add", |cfg: DeltaCfg| {
        move |b: &mut RawBb| {
            b.val += cfg.delta;
            b.log.push("add");
            BtStatus::Success
        }
    })
    .register_try_action("fail_on_neg", |(): ()| {
        |b: &mut RawBb| {
            if b.val < 0 {
                Err("negative")
            } else {
                Ok(BtStatus::Success)
            }
        }
    });

    assert!(alloc::format!("{reg:?}").contains("at_least"));

    let spec = parse_spec(
        r#"{
          "version": "0.3",
          "root": {
            "sequence": [
              { "try_action": "fail_on_neg" },
              { "condition": "at_least", "with": { "min": 10 } },
              { "action": "add", "with": { "delta": 5 } }
            ]
          }
        }"#,
    );

    PARSE_CALLS.store(0, Ordering::SeqCst);
    let mut bt = reg.compile_sync(&spec).expect("compile sync");
    assert_eq!(PARSE_CALLS.load(Ordering::SeqCst), 1);
    assert!(alloc::format!("{bt:?}").contains("CompiledSyncBt"));

    let t1 = tick_once(&mut bt, RawBb::new(12, "a")).expect("ok");
    assert_eq!(t1.status, BtStatus::Success);
    assert_eq!(t1.ctx.val, 17);
    assert_eq!(t1.ctx.tag, "a");
    assert_eq!(t1.ctx.log, vec!["add"]);

    let t2 = tick_once(&mut bt, RawBb::new(5, "b")).expect("ok");
    assert_eq!(t2.status, BtStatus::Failure);
    assert_eq!(t2.ctx.val, 5);
    assert_eq!(t2.ctx.tag, "b");
    assert_eq!(PARSE_CALLS.load(Ordering::SeqCst), 1);

    assert_eq!(
        bt.push_sync(RawBb::new(-1, "err"), |_| Ok(ControlFlow::Continue(()))),
        Err("negative")
    );
    let flow = bt
        .push_sync(RawBb::new(20, "brk"), |_| Ok(ControlFlow::Break(())))
        .expect("ok");
    assert_eq!(flow, StepFlow::SinkClosed);
}

#[test]
#[allow(clippy::too_many_lines)]
fn all_sync_composites_switch_and_decorators_behave_identically_to_bt() {
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Bot {
        x: i32,
        mode: String,
        flag: bool,
        visited: Vec<&'static str>,
    }

    impl Bot {
        fn new(x: i32, mode: &str, flag: bool) -> Self {
            Self {
                x,
                mode: mode.into(),
                flag,
                visited: Vec::new(),
            }
        }
    }

    let mut reg = BtRegistry::<Bot>::new();
    reg.register_condition("flag_on", |(): ()| |b: &Bot| b.flag)
        .register_condition("x_lt", |cfg: ThresholdCfg| move |b: &Bot| b.x < cfg.min)
        .register_condition("x_ge", |cfg: ThresholdCfg| move |b: &Bot| b.x >= cfg.min)
        .register_action("inc", |cfg: DeltaCfg| {
            move |b: &mut Bot| {
                b.x += cfg.delta;
                BtStatus::Success
            }
        })
        .register_action("step_a", |(): ()| {
            |b: &mut Bot| {
                b.visited.push("a");
                BtStatus::Success
            }
        })
        .register_action("step_b_cmd", |(): ()| {
            |b: &mut Bot| {
                b.visited.push("b");
                match b.x {
                    1 => BtStatus::Running,
                    2 => BtStatus::Success,
                    _ => BtStatus::Failure,
                }
            }
        })
        .register_action("step_c", |(): ()| {
            |b: &mut Bot| {
                b.visited.push("c");
                BtStatus::Success
            }
        })
        .register_action("fail_push", |cfg: String| {
            move |b: &mut Bot| {
                b.x += cfg.parse::<i32>().unwrap();
                BtStatus::Failure
            }
        })
        .register_key("mode_str", |b: &Bot| DslKey::from(b.mode.as_str()))
        .register_key("x_key", |b: &Bot| DslKey::from(i64::from(b.x)))
        .register_key("flag_key", |b: &Bot| DslKey::from(b.flag))
        .register_rng("seeded", |seed: u64| {
            let mut r = SplitMix64::new(seed);
            move |bound| r.range_usize(bound)
        });

    let mut seq_mem = reg
        .compile_sync(&parse_spec(
            r#"{"version":"0.3","root":{"sequence_mem":[{"action":"step_a"},{"action":"step_b_cmd"},{"action":"step_c"}]}}"#,
        ))
        .unwrap();
    let t1 = tick_once(&mut seq_mem, Bot::new(1, "", false)).unwrap();
    assert_eq!(
        (t1.status, t1.ctx.visited),
        (BtStatus::Running, vec!["a", "b"])
    );
    let t2 = tick_once(&mut seq_mem, Bot::new(2, "", false)).unwrap();
    assert_eq!(
        (t2.status, t2.ctx.visited),
        (BtStatus::Success, vec!["b", "c"])
    );
    let t3 = tick_once(&mut seq_mem, Bot::new(0, "", false)).unwrap();
    assert_eq!(
        (t3.status, t3.ctx.visited),
        (BtStatus::Failure, vec!["a", "b"])
    );

    let mut fb_mem = reg
        .compile_sync(&parse_spec(
            r#"{
              "version": "0.3",
              "root": {
                "fallback_mem": [
                  { "retry": { "n": 0, "child": { "action": "step_a" } } },
                  { "action": "step_b_cmd" },
                  { "selector": [{ "repeat_n": { "n": 0, "child": { "action": "step_a" } } }] }
                ]
              }
            }"#,
        ))
        .unwrap();
    let f1 = tick_once(&mut fb_mem, Bot::new(1, "", false)).unwrap();
    assert_eq!((f1.status, f1.ctx.visited), (BtStatus::Running, vec!["b"]));
    let f2 = tick_once(&mut fb_mem, Bot::new(0, "", false)).unwrap();
    assert_eq!((f2.status, f2.ctx.visited), (BtStatus::Success, vec!["b"]));

    let router = reg
        .compile_sync(&parse_spec(
            r#"{
              "version": "0.3",
              "root": {
                "sequence": [
                  { "guard": { "if": "flag_on", "child": { "action": "inc", "with": { "delta": 10 } } } },
                  {
                    "switch": {
                      "key": "mode_str",
                      "cases": {
                        "alpha": { "action": "inc", "with": { "delta": 1 } },
                        "beta": { "decision": { "if": "flag_on", "then": { "action": "inc", "with": { "delta": 2 } }, "else": { "action": "inc", "with": { "delta": 3 } } } }
                      },
                      "default": { "action": "inc", "with": { "delta": 100 } }
                    }
                  }
                ]
              }
            }"#,
        ))
        .unwrap();
    let out = router
        .collect_sync([
            Bot::new(0, "alpha", true),
            Bot::new(0, "beta", false),
            Bot::new(0, "other", false),
        ])
        .unwrap();
    assert_eq!(out[0].ctx.x, 11);
    assert_eq!(out[1].ctx.x, 3);
    assert_eq!(out[2].ctx.x, 100);

    // 2b. `switch` over typed `DslKey::I64` and `DslKey::Bool` loaded from JSON string keys
    let typed_sw = reg
        .compile_sync(&parse_spec(
            r#"{
              "version": "0.3",
              "root": {
                "sequence": [
                  {
                    "switch": {
                      "key": "x_key",
                      "cases": { "-2": { "action": "inc", "with": { "delta": 20 } } },
                      "default": { "action": "inc", "with": { "delta": 1 } }
                    }
                  },
                  {
                    "switch": {
                      "key": "flag_key",
                      "cases": { "true": { "action": "inc", "with": { "delta": 5 } } },
                      "default": { "action": "inc", "with": { "delta": 2 } }
                    }
                  }
                ]
              }
            }"#,
        ))
        .unwrap();
    let typed_out = typed_sw
        .collect_sync([Bot::new(-2, "", true), Bot::new(0, "", false)])
        .unwrap();
    assert_eq!(typed_out[0].ctx.x, 23);
    assert_eq!(typed_out[1].ctx.x, 3);

    let full_loops = reg
        .compile_sync(&parse_spec(
            r#"{
              "version": "0.3",
              "root": {
                "sequence": [
                  { "repeat_n": { "n": 3, "child": { "action": "inc", "with": { "delta": 1 } } } },
                  { "repeat_while": { "while": "x_lt", "with": { "min": 5 }, "child": { "action": "inc", "with": { "delta": 1 } } } },
                  { "repeat_until": { "until": "x_ge", "with": { "min": 7 }, "child": { "action": "inc", "with": { "delta": 1 } } } },
                  { "do_while": { "while": "x_lt", "with": { "min": 0 }, "child": { "action": "inc", "with": { "delta": 1 } } } },
                  { "invert": { "force_failure": { "force_success": { "condition": "x_lt", "with": { "min": 0 } } } } },
                  { "retry": { "n": 3, "child": { "decision": { "if": "x_ge", "with": { "min": 10 }, "then": { "action": "step_a" }, "else": { "action": "fail_push", "with": "1" } } } } },
                  { "retry_until_success": { "decision": { "if": "x_ge", "with": { "min": 12 }, "then": { "action": "step_c" }, "else": { "action": "fail_push", "with": "1" } } } },
                  { "invert": { "retry_until_failure": { "decision": { "if": "x_ge", "with": { "min": 14 }, "then": { "action": "fail_push", "with": "0" }, "else": { "action": "inc", "with": { "delta": 1 } } } } } },
                  { "random_fallback": { "rng": "seeded", "with": 42, "children": [
                      { "action": "fail_push", "with": "10" },
                      { "action": "inc", "with": { "delta": 100 } }
                  ] } }
                ]
              }
            }"#,
        ))
        .unwrap();
    let res = full_loops.collect_sync([Bot::new(0, "", false)]).unwrap();
    assert_eq!(res[0].status, BtStatus::Success);
    assert!(res[0].ctx.x == 114 || res[0].ctx.x == 124);
}
