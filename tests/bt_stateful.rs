#![cfg(feature = "bt")]

extern crate alloc;

use alloc::vec;
use alloc::vec::Vec;
use core::future::{Future, ready};
use core::ops::ControlFlow;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, Describe, SyncTransducer, bt};

fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("future unexpectedly returned Pending"),
    }
}

#[derive(Clone, Copy)]
struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range_usize(&mut self, upper: usize) -> usize {
        usize::try_from(self.next_u64() % (upper as u64)).unwrap()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MemBb {
    step_cmd: u8,
    visited: Vec<&'static str>,
}

impl MemBb {
    fn new(step_cmd: u8) -> Self {
        Self {
            step_cmd,
            visited: Vec::new(),
        }
    }
}

#[test]
fn sequence_mem_resumes_running_child_without_rerunning_earlier_siblings() {
    let mut tree = bt!(MemBb {
        sequence_mem [
            action(|b| {
                b.visited.push("a");
                BtStatus::Success
            }),
            action(|b| {
                b.visited.push("b");
                if b.step_cmd == 1 {
                    BtStatus::Running
                } else if b.step_cmd == 2 {
                    BtStatus::Success
                } else {
                    BtStatus::Failure
                }
            }),
            action(|b| {
                b.visited.push("c");
                BtStatus::Success
            }),
        ]
    });

    let mut tick = |cmd: u8| {
        let mut out = None;
        let _ = tree
            .push_sync(MemBb::new(cmd), |t| {
                out = Some(t);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        out.unwrap()
    };

    // Tick 1: runs a -> b (Running); remembers index 1.
    let t1 = tick(1);
    assert_eq!(t1.status, BtStatus::Running);
    assert_eq!(t1.ctx.visited, vec!["a", "b"]);

    // Tick 2: skips a, resumes at b (Running again).
    let t2 = tick(1);
    assert_eq!(t2.status, BtStatus::Running);
    assert_eq!(t2.ctx.visited, vec!["b"]);

    // Tick 3: skips a, resumes b (Success) -> runs c (Success); resets index to 0.
    let t3 = tick(2);
    assert_eq!(t3.status, BtStatus::Success);
    assert_eq!(t3.ctx.visited, vec!["b", "c"]);

    // Tick 4: starts fresh from a -> b (Failure); resets index to 0.
    let t4 = tick(0);
    assert_eq!(t4.status, BtStatus::Failure);
    assert_eq!(t4.ctx.visited, vec!["a", "b"]);
}

#[test]
fn fallback_mem_resumes_running_child_and_resets_after_completion() {
    let mut tree = bt!(MemBb {
        fallback_mem [
            action(|b| {
                b.visited.push("f0");
                BtStatus::Failure
            }),
            action(|b| {
                b.visited.push("f1");
                if b.step_cmd == 1 {
                    BtStatus::Running
                } else if b.step_cmd == 2 {
                    BtStatus::Failure
                } else {
                    BtStatus::Success
                }
            }),
            action(|b| {
                b.visited.push("f2");
                BtStatus::Success
            }),
        ]
    });

    let mut tick = |cmd: u8| {
        let mut out = None;
        let _ = tree
            .push_sync(MemBb::new(cmd), |t| {
                out = Some(t);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        out.unwrap()
    };

    // Tick 1: f0 fails -> f1 returns Running (saved index 1).
    let t1 = tick(1);
    assert_eq!(t1.status, BtStatus::Running);
    assert_eq!(t1.ctx.visited, vec!["f0", "f1"]);

    // Tick 2: skips f0, resumes f1 (fails) -> runs f2 (Success); resets index to 0.
    let t2 = tick(2);
    assert_eq!(t2.status, BtStatus::Success);
    assert_eq!(t2.ctx.visited, vec!["f1", "f2"]);

    // Tick 3: starts fresh from f0 -> f1 (Success).
    let t3 = tick(0);
    assert_eq!(t3.status, BtStatus::Success);
    assert_eq!(t3.ctx.visited, vec!["f0", "f1"]);
}

#[test]
fn sequence_threshold_generalizes_fallback_and_sequence() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct Flags(bool, bool, bool, usize);

    let make_thresh = |k: usize| {
        bt!(Flags {
            sequence_threshold(k, [
                action(|f| {
                    f.3 += 1;
                    if f.0 { BtStatus::Success } else { BtStatus::Failure }
                }),
                action(|f| {
                    f.3 += 1;
                    if f.1 { BtStatus::Success } else { BtStatus::Failure }
                }),
                action(|f| {
                    f.3 += 1;
                    if f.2 { BtStatus::Success } else { BtStatus::Failure }
                }),
            ])
        })
    };

    // k = 2 out of 3: early success at child 2 when (T, T, _), early failure at child 2 when (F, F, _).
    let t2 = make_thresh(2);
    let out = t2
        .collect_sync([
            Flags(true, true, false, 0),
            Flags(false, false, true, 0),
            Flags(false, true, true, 0),
            Flags(true, false, false, 0),
        ])
        .unwrap();
    assert_eq!(out[0], Tick::ok(Flags(true, true, false, 2)));
    assert_eq!(out[1], Tick::fail(Flags(false, false, true, 2)));
    assert_eq!(out[2], Tick::ok(Flags(false, true, true, 3)));
    assert_eq!(out[3], Tick::fail(Flags(true, false, false, 3)));

    // k = 1 matches fallback; k = 3 matches sequence.
    assert_eq!(
        make_thresh(1)
            .collect_sync([Flags(false, true, false, 0)])
            .unwrap()[0],
        Tick::ok(Flags(false, true, false, 2))
    );
    assert_eq!(
        make_thresh(3)
            .collect_sync([Flags(true, false, true, 0)])
            .unwrap()[0],
        Tick::fail(Flags(true, false, true, 2))
    );
}

#[test]
#[should_panic(expected = "1 <= k <= children.len()")]
fn sequence_threshold_zero_panics() {
    let _ = bt!(u32 {
        sequence_threshold(0, [condition(|x| *x > 0)])
    });
}

#[test]
#[should_panic(expected = "1 <= k <= children.len()")]
fn sequence_threshold_exceeding_len_panics() {
    let _ = bt!(u32 {
        sequence_threshold(3, [condition(|x| *x > 0), condition(|x| *x > 1)])
    });
}

#[test]
fn random_fallback_shuffles_deterministically() {
    let mut rng = SplitMix64::new(0xBEEF_CAFE);
    let tree = bt!(Vec<u8> {
        random_fallback(
            move |bound| rng.range_usize(bound),
            [
                action(|v| {
                    v.push(0);
                    BtStatus::Failure
                }),
                action(|v| {
                    v.push(1);
                    BtStatus::Failure
                }),
                action(|v| {
                    v.push(2);
                    BtStatus::Failure
                }),
                action(|v| {
                    v.push(3);
                    BtStatus::Failure
                }),
            ]
        )
    });

    let out = tree
        .collect_sync([Vec::new(), Vec::new(), Vec::new()])
        .unwrap();
    for tick in &out {
        assert_eq!(tick.status, BtStatus::Failure);
        let mut sorted = tick.ctx.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, vec![0, 1, 2, 3]);
    }
    // At least two ticks should observe distinct permutations.
    assert!(out[0].ctx != out[1].ctx || out[1].ctx != out[2].ctx);
}

#[test]
fn switch_routes_enum_patterns_and_default() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Mode {
        Idle,
        Patrol,
        Chase,
        Dock,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct Bot {
        mode: Mode,
        score: i32,
    }

    let tree = bt!(Bot {
        switch(
            |b| b.mode,
            {
                Mode::Idle => action(|b| {
                    b.score += 1;
                    BtStatus::Success
                }),
                Mode::Patrol | Mode::Chase => action_async(|mut b| async move {
                    b.score += 10;
                    (b, BtStatus::Success)
                }),
            },
            action(|b| {
                b.score -= 5;
                BtStatus::Failure
            }),
        )
    });

    let out = block_on_ready(tree.collect_async([
        Bot {
            mode: Mode::Idle,
            score: 0,
        },
        Bot {
            mode: Mode::Patrol,
            score: 1,
        },
        Bot {
            mode: Mode::Chase,
            score: 0,
        },
        Bot {
            mode: Mode::Dock,
            score: 0,
        },
    ]))
    .unwrap();

    assert_eq!(
        out,
        vec![
            Tick::ok(Bot {
                mode: Mode::Idle,
                score: 1,
            }),
            Tick::ok(Bot {
                mode: Mode::Patrol,
                score: 11,
            }),
            Tick::ok(Bot {
                mode: Mode::Chase,
                score: 10,
            }),
            Tick::fail(Bot {
                mode: Mode::Dock,
                score: -5,
            }),
        ]
    );
}

#[test]
fn run_once_caches_first_non_running_outcome() {
    let mut tree = bt!(u32 {
        run_once(action(|x| {
            *x += 10;
            if *x == 10 {
                BtStatus::Running
            } else {
                BtStatus::Success
            }
        }))
    });

    let mut tick = |v: u32| {
        let mut out = None;
        let _ = tree
            .push_sync(v, |t| {
                out = Some(t);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        out.unwrap()
    };

    // Running is NOT cached.
    assert_eq!(tick(0), Tick::running(10));
    // First non-Running (Success) IS cached.
    assert_eq!(tick(1), Tick::ok(11));
    // Subsequent ticks return cached Success without executing the action (`x` stays 2).
    assert_eq!(tick(2), Tick::ok(2));
}

#[test]
fn retries_and_loops_cover_all_forms() {
    // 1. `retry(3, ...)` intra-tick retries on Failure
    let retry_tree = bt!(u32 {
        retry(3, action(|x| {
            *x += 1;
            if *x >= 3 {
                BtStatus::Success
            } else {
                BtStatus::Failure
            }
        }))
    });
    assert_eq!(
        retry_tree.collect_sync([0, 10]).unwrap(),
        vec![Tick::ok(3), Tick::ok(11)]
    );

    // 2. `retry_ticks(3, ...)` returns Running on failures 1..2, Failure on 3, resets on Success
    let mut rt_tree = bt!(u32 {
        retry_ticks(3, action(|x| {
            if *x == 99 {
                BtStatus::Success
            } else if *x == 50 {
                BtStatus::Running
            } else {
                *x += 1;
                BtStatus::Failure
            }
        }))
    });
    let mut tick_rt = |v: u32| {
        let mut out = None;
        let _ = rt_tree
            .push_sync(v, |t| {
                out = Some(t);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        out.unwrap()
    };
    assert_eq!(tick_rt(0), Tick::running(1)); // attempt 1 fails -> Running
    assert_eq!(tick_rt(50), Tick::running(50)); // child Running does not burn attempt
    assert_eq!(tick_rt(1), Tick::running(2)); // attempt 2 fails -> Running
    assert_eq!(tick_rt(2), Tick::fail(3)); // attempt 3 fails -> Failure + reset
    assert_eq!(tick_rt(0), Tick::running(1)); // fresh attempt 1 -> Running
    assert_eq!(tick_rt(99), Tick::ok(99)); // Success resets counter

    // 3. `retry_until_success` and `retry_until_failure`
    let rus = bt!(u32 {
        retry_until_success(action(|x| {
            *x += 1;
            if *x >= 4 {
                BtStatus::Success
            } else {
                BtStatus::Failure
            }
        }))
    });
    assert_eq!(rus.collect_sync([0]).unwrap(), vec![Tick::ok(4)]);

    let ruf = bt!(u32 {
        retry_until_failure(action(|x| {
            *x += 1;
            if *x >= 3 {
                BtStatus::Failure
            } else {
                BtStatus::Success
            }
        }))
    });
    assert_eq!(ruf.collect_sync([0]).unwrap(), vec![Tick::fail(3)]);

    // 4. `repeat_n`, `repeat_while`, `repeat_until`, `do_while`
    let loops = bt!(u32 {
        sequence [
            repeat_n(3, action(|x| { *x += 1; BtStatus::Success })),
            repeat_while(|x| *x < 6, action(|x| { *x += 1; BtStatus::Success })),
            repeat_until(|x| *x >= 9, action(|x| { *x += 1; BtStatus::Success })),
            // `do_while` runs once even when predicate starts false (`9 < 5` is false).
            do_while(action(|x| { *x += 1; BtStatus::Success }), |x| *x < 5),
        ]
    });
    assert_eq!(loops.collect_sync([0]).unwrap(), vec![Tick::ok(10)]);
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn cooldown_arms_on_success_and_respects_virtual_clock() {
    use core::time::Duration;

    tokio::time::pause();

    let mut tree = bt!(bool {
        cooldown(Duration::from_millis(200), action(|should_succeed| {
            if *should_succeed {
                BtStatus::Success
            } else {
                BtStatus::Failure
            }
        }))
    });

    let desc = tree.describe();
    assert_eq!(desc.stages[0].detail.as_deref(), Some("cooldown = 200ms"));

    // Failure does NOT arm the cooldown.
    let mut out = None;
    let _ = tree
        .push_sync(false, |t| {
            out = Some(t);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    assert_eq!(out, Some(Tick::fail(false)));

    // Immediate Success succeeds and arms cooldown.
    let _ = tree
        .push_sync(true, |t| {
            out = Some(t);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    assert_eq!(out, Some(Tick::ok(true)));

    // Within 100ms (< 200ms), cooldown rejects with Failure.
    tokio::time::advance(Duration::from_millis(100)).await;
    let _ = tree
        .push_sync(true, |t| {
            out = Some(t);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    assert_eq!(out, Some(Tick::fail(true)));

    // After 200ms total, cooldown allows execution again.
    tokio::time::advance(Duration::from_millis(100)).await;
    let _ = tree
        .push_sync(true, |t| {
            out = Some(t);
            Ok(ControlFlow::Continue(()))
        })
        .unwrap();
    assert_eq!(out, Some(Tick::ok(true)));
}

#[test]
fn describe_formats_parameterized_node_details() {
    let tree = bt!(u32 {
        sequence [
            sequence_threshold(2, [condition(|x| *x > 0), condition(|x| *x > 1)]),
            retry(3, condition(|x| *x > 2)),
            retry_ticks(4, condition(|x| *x > 3)),
            repeat_n(5, condition(|x| *x > 4)),
        ]
    });

    let root = &tree.describe().stages[0];
    assert_eq!(root.children[0].detail.as_deref(), Some("k = 2"));
    assert_eq!(root.children[1].detail.as_deref(), Some("n = 3"));
    assert_eq!(root.children[2].detail.as_deref(), Some("n = 4"));
    assert_eq!(root.children[3].detail.as_deref(), Some("n = 5"));
}

#[test]
#[allow(clippy::too_many_lines)]
fn differential_parity_across_100_random_tick_sequences() {
    let mut rng = SplitMix64::new(0xB702_CAFE_D00D);

    for case in 0..100_usize {
        let len = 1 + rng.range_usize(12);
        let inputs: Vec<i32> = (0..len)
            .map(|_| i32::try_from(rng.next_u64() % 11).unwrap() - 3)
            .collect();

        let make_tree = || {
            let mut local_rng = SplitMix64::new(0x1234 + case as u64);
            bt!(i32 {
                sequence_mem [
                    guard(|x| *x >= 0, repeat_while(|x| *x < 3, action(|x| {
                        *x += 1;
                        BtStatus::Success
                    }))),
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
                            run_once(action(|x| { *x -= 1; BtStatus::Success })),
                        ),
                        random_fallback(
                            move |b| local_rng.range_usize(b),
                            [
                                action(|x| { *x += 1; BtStatus::Failure }),
                                action(|x| { *x *= 2; BtStatus::Success }),
                            ]
                        ),
                    ],
                ]
            })
        };

        // 1. into_iter_sync
        let iter_res: Vec<Tick<i32>> = make_tree()
            .into_iter_sync(inputs.iter().copied())
            .map(Result::unwrap)
            .collect();

        // 2. drive_sync
        let mut drive_res = Vec::new();
        make_tree()
            .drive_sync(inputs.iter().copied(), |t| {
                drive_res.push(t);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();

        // 3. item-by-item push_sync + flush_sync
        let mut push_sync_res = Vec::new();
        let mut ps = make_tree();
        for &x in &inputs {
            let _ = ps
                .push_sync(x, |t| {
                    push_sync_res.push(t);
                    Ok(ControlFlow::Continue(()))
                })
                .unwrap();
        }
        let _ = ps
            .flush_sync(|t| {
                push_sync_res.push(t);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();

        // 4. push_async + flush_async
        let mut async_push_res = Vec::new();
        let mut pa = make_tree();
        for &x in &inputs {
            let _ = block_on_ready(pa.push_async(x, |t| {
                async_push_res.push(t);
                ready(Ok(ControlFlow::Continue(())))
            }))
            .unwrap();
        }
        let _ = block_on_ready(pa.flush_async(|t| {
            async_push_res.push(t);
            ready(Ok(ControlFlow::Continue(())))
        }))
        .unwrap();

        assert_eq!(iter_res, drive_res, "drive_sync mismatch on case {case}");
        assert_eq!(iter_res, push_sync_res, "push_sync mismatch on case {case}");
        assert_eq!(
            iter_res, async_push_res,
            "push_async mismatch on case {case}"
        );

        // 5. into_stream (when `futures` feature enabled)
        #[cfg(feature = "futures")]
        {
            use futures_util::StreamExt as _;
            let stream_res: Vec<Tick<i32>> = block_on_ready(
                make_tree()
                    .into_stream(futures_util::stream::iter(inputs.clone()))
                    .map(Result::unwrap)
                    .collect(),
            );
            assert_eq!(iter_res, stream_res, "into_stream mismatch on case {case}");
        }
    }
}
