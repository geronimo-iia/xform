use alloc::vec;
use alloc::vec::Vec;

use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, SyncTransducer, bt};

use super::helpers::{SplitMix64, block_on_ready, tick_sync_once};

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

    // Tick 1: runs a -> b (Running); remembers index 1.
    let t1 = tick_sync_once(&mut tree, MemBb::new(1)).unwrap();
    assert_eq!(t1.status, BtStatus::Running);
    assert_eq!(t1.ctx.visited, vec!["a", "b"]);

    // Tick 2: skips a, resumes at b (Running again).
    let t2 = tick_sync_once(&mut tree, MemBb::new(1)).unwrap();
    assert_eq!(t2.status, BtStatus::Running);
    assert_eq!(t2.ctx.visited, vec!["b"]);

    // Tick 3: skips a, resumes b (Success) -> runs c (Success); resets index to 0.
    let t3 = tick_sync_once(&mut tree, MemBb::new(2)).unwrap();
    assert_eq!(t3.status, BtStatus::Success);
    assert_eq!(t3.ctx.visited, vec!["b", "c"]);

    // Tick 4: starts fresh from a -> b (Failure); resets index to 0.
    let t4 = tick_sync_once(&mut tree, MemBb::new(0)).unwrap();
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

    // Tick 1: f0 fails -> f1 returns Running (saved index 1).
    let t1 = tick_sync_once(&mut tree, MemBb::new(1)).unwrap();
    assert_eq!(t1.status, BtStatus::Running);
    assert_eq!(t1.ctx.visited, vec!["f0", "f1"]);

    // Tick 2: skips f0, resumes f1 (fails) -> runs f2 (Success); resets index to 0.
    let t2 = tick_sync_once(&mut tree, MemBb::new(2)).unwrap();
    assert_eq!(t2.status, BtStatus::Success);
    assert_eq!(t2.ctx.visited, vec!["f1", "f2"]);

    // Tick 3: starts fresh from f0 -> f1 (Success).
    let t3 = tick_sync_once(&mut tree, MemBb::new(0)).unwrap();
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
