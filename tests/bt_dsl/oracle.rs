//! 100-sequence `SplitMix64` differential parity oracle asserting exact equality between
//! `CompiledSyncBt` (compiled from JSON) and an identical compile-time `bt!` tree across
//! `Describe`, `into_iter_sync`, `drive_sync`, `push_sync`, `push_async`, and `into_stream`.

use alloc::vec::Vec;
use core::future::{Future, ready};
use core::ops::ControlFlow;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

use serde::Deserialize;
use xform::bt::dsl::{BtRegistry, DslKey};
use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, Describe, SyncTransducer, bt};

use super::sync_vm::{SplitMix64, parse_spec};

fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("sync BT future unexpectedly returned Pending"),
    }
}

#[derive(Deserialize)]
struct SeedCfg {
    seed: u64,
}

fn build_oracle_registry() -> BtRegistry<i32> {
    let mut reg = BtRegistry::<i32>::new();
    reg.register_condition("non_neg", |(): ()| |x: &i32| *x >= 0)
        .register_condition("lt_3", |(): ()| |x: &i32| *x < 3)
        .register_condition("gt_0", |(): ()| |x: &i32| *x > 0)
        .register_condition("gt_20", |(): ()| |x: &i32| *x > 20)
        .register_condition("is_even", |(): ()| |x: &i32| *x % 2 == 0)
        .register_condition("ge_8", |(): ()| |x: &i32| *x >= 8)
        .register_action("inc_1", |(): ()| {
            |x: &mut i32| {
                *x += 1;
                BtStatus::Success
            }
        })
        .register_action("step_mod4", |(): ()| {
            |x: &mut i32| {
                *x += 2;
                if *x % 4 == 0 {
                    BtStatus::Success
                } else {
                    BtStatus::Failure
                }
            }
        })
        .register_action("add_5", |(): ()| {
            |x: &mut i32| {
                *x += 5;
                BtStatus::Success
            }
        })
        .register_action("dec_1", |(): ()| {
            |x: &mut i32| {
                *x -= 1;
                BtStatus::Success
            }
        })
        .register_action("inc_fail", |(): ()| {
            |x: &mut i32| {
                *x += 1;
                BtStatus::Failure
            }
        })
        .register_action("dbl_ok", |(): ()| {
            |x: &mut i32| {
                *x = x.saturating_mul(2);
                BtStatus::Success
            }
        })
        .register_action("running_on_7", |(): ()| {
            |x: &mut i32| {
                if *x == 7 {
                    *x += 1;
                    BtStatus::Running
                } else {
                    BtStatus::Success
                }
            }
        })
        .register_key("mod3", |x: &i32| DslKey::from(i64::from(x.rem_euclid(3))))
        .register_rng("splitmix", |cfg: SeedCfg| {
            let mut rng = SplitMix64::new(cfg.seed);
            move |bound| rng.range_usize(bound)
        });
    reg
}

fn oracle_spec_json(seed: u64) -> alloc::string::String {
    alloc::format!(
        r#"{{
          "version": "0.3",
          "root": {{
            "label": "oracle_root",
            "sequence_mem": [
              {{
                "guard": {{
                  "if": "non_neg",
                  "child": {{
                    "repeat_while": {{
                      "while": "lt_3",
                      "child": {{ "action": "inc_1" }}
                    }}
                  }}
                }}
              }},
              {{ "action": "running_on_7" }},
              {{
                "fallback_mem": [
                  {{
                    "switch": {{
                      "key": "mod3",
                      "cases": {{
                        "0": {{
                          "retry_ticks": {{
                            "n": 2,
                            "child": {{ "action": "step_mod4" }}
                          }}
                        }},
                        "1": {{
                          "sequence_threshold": {{
                            "k": 2,
                            "children": [
                              {{ "condition": "gt_0" }},
                              {{ "action": "add_5" }},
                              {{ "condition": "gt_20" }}
                            ]
                          }}
                        }}
                      }},
                      "default": {{
                        "sequence": [
                          {{ "run_once": {{ "action": "dec_1" }} }},
                          {{
                            "decision": {{
                              "if": "is_even",
                              "then": {{ "repeat_n": {{ "n": 2, "child": {{ "action": "inc_1" }} }} }},
                              "else": {{
                                "do_while": {{
                                  "while": "lt_3",
                                  "child": {{ "action": "inc_1" }}
                                }}
                              }}
                            }}
                          }},
                          {{ "invert": {{ "force_failure": {{ "repeat_until": {{ "until": "ge_8", "child": {{ "action": "inc_1" }} }} }} }} }}
                        ]
                      }}
                    }}
                  }},
                  {{
                    "random_fallback": {{
                      "rng": "splitmix",
                      "with": {{ "seed": {seed} }},
                      "children": [
                        {{ "retry": {{ "n": 2, "child": {{ "action": "inc_fail" }} }} }},
                        {{ "force_success": {{ "action": "dbl_ok" }} }}
                      ]
                    }}
                  }}
                ]
              }}
            ]
          }}
        }}"#
    )
}

#[test]
#[allow(clippy::too_many_lines)]
fn differential_parity_between_compiled_sync_bt_and_macro_bt_across_100_sequences() {
    let reg = build_oracle_registry();
    let mut input_rng = SplitMix64::new(0xB703_D512_CAFE_BEEF);

    for case in 0..100_usize {
        let seed = 0x1234 + (case as u64);
        let spec = parse_spec(&oracle_spec_json(seed));

        let make_dsl = || reg.compile_sync(&spec).expect("compile oracle DSL tree");

        let make_macro = || {
            let mut local_rng = SplitMix64::new(seed);
            bt!(i32 {
                ["oracle_root"] sequence_mem [
                    guard(|x| *x >= 0, repeat_while(|x| *x < 3, action(|x| {
                        *x += 1;
                        BtStatus::Success
                    }))),
                    action(|x| {
                        if *x == 7 {
                            *x += 1;
                            BtStatus::Running
                        } else {
                            BtStatus::Success
                        }
                    }),
                    fallback_mem [
                        switch(
                            |x| x.rem_euclid(3),
                            {
                                0 => retry_ticks(2, action(|x| {
                                    *x += 2;
                                    if *x % 4 == 0 {
                                        BtStatus::Success
                                    } else {
                                        BtStatus::Failure
                                    }
                                })),
                                1 => sequence_threshold(2, [
                                    condition(|x| *x > 0),
                                    action(|x| { *x += 5; BtStatus::Success }),
                                    condition(|x| *x > 20),
                                ]),
                            },
                            sequence [
                                run_once(action(|x| { *x -= 1; BtStatus::Success })),
                                decision(
                                    |x| *x % 2 == 0,
                                    repeat_n(2, action(|x| { *x += 1; BtStatus::Success })),
                                    do_while(
                                        action(|x| { *x += 1; BtStatus::Success }),
                                        |x| *x < 3,
                                    ),
                                ),
                                invert(force_failure(repeat_until(
                                    |x| *x >= 8,
                                    action(|x| { *x += 1; BtStatus::Success }),
                                ))),
                            ],
                        ),
                        random_fallback(
                            move |b| local_rng.range_usize(b),
                            [
                                retry(2, action(|x| { *x += 1; BtStatus::Failure })),
                                force_success(action(|x| {
                                    *x = x.saturating_mul(2);
                                    BtStatus::Success
                                })),
                            ]
                        ),
                    ],
                ]
            })
        };

        if case == 0 {
            assert_eq!(make_dsl().describe(), make_macro().describe());
        }

        let len = 1 + input_rng.range_usize(14);
        let inputs: Vec<i32> = (0..len)
            .map(|_| i32::try_from(input_rng.next_u64() % 15).unwrap() - 4)
            .collect();

        // Ground truth from macro `bt!`
        let expected: Vec<Tick<i32>> = make_macro()
            .into_iter_sync(inputs.iter().copied())
            .map(Result::unwrap)
            .collect();

        // 1. DSL `into_iter_sync`
        let dsl_iter: Vec<Tick<i32>> = make_dsl()
            .into_iter_sync(inputs.iter().copied())
            .map(Result::unwrap)
            .collect();
        assert_eq!(dsl_iter, expected, "into_iter_sync mismatch on case {case}");

        // 2. DSL `drive_sync`
        let mut dsl_drive = Vec::new();
        make_dsl()
            .drive_sync(inputs.iter().copied(), |t| {
                dsl_drive.push(t);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        assert_eq!(dsl_drive, expected, "drive_sync mismatch on case {case}");

        // 3. DSL `push_sync` + `flush_sync`
        let mut dsl_push = Vec::new();
        let mut ps = make_dsl();
        for &x in &inputs {
            let _ = ps
                .push_sync(x, |t| {
                    dsl_push.push(t);
                    Ok(ControlFlow::Continue(()))
                })
                .unwrap();
        }
        let _ = ps
            .flush_sync(|t| {
                dsl_push.push(t);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        assert_eq!(dsl_push, expected, "push_sync mismatch on case {case}");

        // 4. DSL `push_async` + `flush_async`
        let mut dsl_async = Vec::new();
        let mut pa = make_dsl();
        for &x in &inputs {
            let _ = block_on_ready(pa.push_async(x, |t| {
                dsl_async.push(t);
                ready(Ok(ControlFlow::Continue(())))
            }))
            .unwrap();
        }
        let _ = block_on_ready(pa.flush_async(|t| {
            dsl_async.push(t);
            ready(Ok(ControlFlow::Continue(())))
        }))
        .unwrap();
        assert_eq!(dsl_async, expected, "push_async mismatch on case {case}");

        // 5. DSL `into_stream` (`futures`)
        #[cfg(feature = "futures")]
        {
            use futures_util::StreamExt as _;
            let dsl_stream: Vec<Tick<i32>> = block_on_ready(
                make_dsl()
                    .into_stream(futures_util::stream::iter(inputs.clone()))
                    .map(Result::unwrap)
                    .collect(),
            );
            assert_eq!(dsl_stream, expected, "into_stream mismatch on case {case}");
        }
    }
}
