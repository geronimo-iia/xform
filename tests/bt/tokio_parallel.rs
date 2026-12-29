use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::sync::Arc;

use xform::bt::{BtStatus, Tick};
use xform::{Describe, StageKind, bt, define_btree};

use super::helpers::tick_async_once;

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RaceMission {
    steps: Vec<&'static str>,
    winner: &'static str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LeftHalf(u32);

#[derive(Debug, Clone, PartialEq, Eq)]
struct RightHalf(u32);

#[derive(Debug, Clone, PartialEq, Eq)]
struct Whole {
    left: LeftHalf,
    right: RightHalf,
}

#[tokio::test(start_paused = true)]
async fn parallel_race_winner_cancels_and_drops_losers_immediately() {
    let slow_dropped = Arc::new(AtomicBool::new(false));
    let med_dropped = Arc::new(AtomicBool::new(false));
    let slow_flag = Arc::clone(&slow_dropped);
    let med_flag = Arc::clone(&med_dropped);

    let mut tree = bt!(RaceMission {
        ["race"] parallel_race([
            ["slow"] action_async(move |mut m| {
                let flag = Arc::clone(&slow_flag);
                async move {
                    let _guard = DropFlag(flag);
                    m.steps.push("slow_started");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    m.winner = "slow";
                    (m, BtStatus::Success)
                }
            }),
            ["fast"] delay_async(
                Duration::from_millis(20),
                action(|m| {
                    m.winner = "fast";
                    m.steps.push("fast_done");
                    BtStatus::Success
                }),
            ),
            ["med"] action_async(move |mut m| {
                let flag = Arc::clone(&med_flag);
                async move {
                    let _guard = DropFlag(flag);
                    m.steps.push("med_started");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    m.winner = "med";
                    (m, BtStatus::Success)
                }
            }),
        ])
    });

    let t0 = tokio::time::Instant::now();
    let out = tick_async_once(
        &mut tree,
        RaceMission {
            steps: vec!["start"],
            winner: "",
        },
    )
    .await
    .unwrap();

    assert_eq!(t0.elapsed(), Duration::from_millis(20));
    assert_eq!(
        out,
        Tick::ok(RaceMission {
            steps: vec!["start", "fast_done"],
            winner: "fast",
        })
    );
    assert!(slow_dropped.load(Ordering::SeqCst));
    assert!(med_dropped.load(Ordering::SeqCst));

    let mut empty = bt!(u32 { parallel_race([]) });
    assert_eq!(tick_async_once(&mut empty, 7).await.unwrap(), Tick::fail(7));

    let mut single = bt!(u32 {
        parallel_race([action(|n| {
            *n += 5;
            BtStatus::Success
        })])
    });
    assert_eq!(tick_async_once(&mut single, 7).await.unwrap(), Tick::ok(12));

    let loser_dropped = Arc::new(AtomicBool::new(false));
    let loser_flag = Arc::clone(&loser_dropped);
    let mut err_race = bt!(u32, &'static str {
        parallel_race([
            try_action_async(|_| async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                Err::<Tick<u32>, _>("fast_err")
            }),
            action_async(move |n| {
                let flag = Arc::clone(&loser_flag);
                async move {
                    let _guard = DropFlag(flag);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    (n, BtStatus::Success)
                }
            }),
        ])
    });
    assert_eq!(
        tick_async_once(&mut err_race, 1).await.unwrap_err(),
        "fast_err"
    );
    assert!(loser_dropped.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn parallel_join_lock_free_concurrent_mutation() {
    let left_tree = bt!(LeftHalf {
        ["left"] delay_async(
            Duration::from_millis(40),
            action(|l| {
                l.0 += 10;
                BtStatus::Success
            }),
        )
    });
    let right_tree = bt!(RightHalf {
        ["right"] delay_async(
            Duration::from_millis(60),
            action(|r| {
                r.0 *= 3;
                BtStatus::Success
            }),
        )
    });

    let mut tree = bt!(Whole {
        ["both"] parallel_join(
            2,
            |w| (w.left, w.right),
            |left, right| Whole { left, right },
            left_tree,
            right_tree,
        )
    });

    let t0 = tokio::time::Instant::now();
    let out = tick_async_once(
        &mut tree,
        Whole {
            left: LeftHalf(5),
            right: RightHalf(7),
        },
    )
    .await
    .unwrap();

    // Ran concurrently: max(40ms, 60ms) = 60ms, not 40 + 60 = 100ms.
    assert_eq!(t0.elapsed(), Duration::from_millis(60));
    assert_eq!(
        out,
        Tick::ok(Whole {
            left: LeftHalf(15),
            right: RightHalf(21),
        })
    );
}

#[tokio::test(start_paused = true)]
async fn parallel_join_threshold_truth_table_and_errors() {
    use BtStatus::{Failure as F, Running as R, Success as S};

    let cases = [
        (S, S, S, S),
        (S, F, S, F),
        (F, S, S, F),
        (S, R, S, R),
        (R, S, S, R),
        (R, R, R, R),
        (R, F, R, F),
        (F, R, R, F),
        (F, F, F, F),
    ];

    for (sa, sb, expect_k1, expect_k2) in cases {
        let mut t1 = bt!((u32, u32) {
            parallel_join(
                1,
                |(a, b)| (a, b),
                |a, b| (a, b),
                bt!(u32 { action(move |_| sa) }),
                bt!(u32 { action(move |_| sb) }),
            )
        });
        assert_eq!(
            tick_async_once(&mut t1, (1, 2)).await.unwrap().status,
            expect_k1,
            "k = 1 failed for ({sa:?}, {sb:?})"
        );

        let mut t2 = bt!((u32, u32) {
            parallel_join(
                2,
                |(a, b)| (a, b),
                |a, b| (a, b),
                bt!(u32 { action(move |_| sa) }),
                bt!(u32 { action(move |_| sb) }),
            )
        });
        assert_eq!(
            tick_async_once(&mut t2, (1, 2)).await.unwrap().status,
            expect_k2,
            "k = 2 failed for ({sa:?}, {sb:?})"
        );
    }

    let mut err_join = bt!((u32, u32), &'static str {
        parallel_join(
            2,
            |(a, b)| (a, b),
            |a, b| (a, b),
            bt!(u32, &'static str { try_action(|_| Err("left_err")) }),
            bt!(u32, &'static str { action(|_| BtStatus::Success) }),
        )
    });
    assert_eq!(
        tick_async_once(&mut err_join, (0, 0)).await.unwrap_err(),
        "left_err"
    );
}

#[test]
#[should_panic(expected = "k in 1..=2")]
fn parallel_join_zero_k_panics() {
    let _ = bt!((u32, u32) {
        parallel_join(
            0,
            |(a, b)| (a, b),
            |a, b| (a, b),
            bt!(u32 { action(|_| BtStatus::Success) }),
            bt!(u32 { action(|_| BtStatus::Success) }),
        )
    });
}

#[test]
#[should_panic(expected = "k in 1..=2")]
fn parallel_join_gt_two_k_panics() {
    let _ = bt!((u32, u32) {
        parallel_join(
            3,
            |(a, b)| (a, b),
            |a, b| (a, b),
            bt!(u32 { action(|_| BtStatus::Success) }),
            bt!(u32 { action(|_| BtStatus::Success) }),
        )
    });
}

define_btree! {
    pub fn named_tokio_bt(limit: Duration): Whole {
        ["root"] timeout(
            limit,
            ["join"] parallel_join(
                2,
                |w| (w.left, w.right),
                |left, right| Whole { left, right },
                bt!(LeftHalf {
                    ["left_race"] parallel_race([
                        ["fast"] delay_async(Duration::from_millis(10), action(|l| { l.0 += 1; BtStatus::Success })),
                        ["slow"] delay_async(Duration::from_millis(80), action(|l| { l.0 += 99; BtStatus::Success })),
                    ])
                }),
                bt!(RightHalf {
                    ["right_ok"] action(|r| { r.0 += 2; BtStatus::Success })
                }),
            ),
        )
    }
}

#[tokio::test(start_paused = true)]
async fn define_btree_and_describe_for_tokio_nodes() {
    let mut tree = named_tokio_bt(Duration::from_millis(100));
    let desc = tree.describe();

    assert_eq!(desc.name.as_deref(), Some("named_tokio_bt"));
    assert!(desc.is_async);

    let root = &desc.stages[0];
    assert_eq!(root.operator, "timeout");
    assert_eq!(root.label.as_deref(), Some("root"));
    assert_eq!(root.kind, StageKind::Composite);
    assert_eq!(root.detail.as_deref(), Some("timeout = 100ms"));

    let join = &root.children[0];
    assert_eq!(join.operator, "parallel_join");
    assert_eq!(join.detail.as_deref(), Some("k = 2"));
    assert_eq!(join.children.len(), 2);

    let race = &join.children[0];
    assert_eq!(race.operator, "parallel_race");
    assert_eq!(race.label.as_deref(), Some("left_race"));
    assert_eq!(race.children.len(), 2);
    assert_eq!(race.children[0].operator, "delay_async");
    assert_eq!(race.children[0].detail.as_deref(), Some("delay = 10ms"));

    let mermaid = desc.to_mermaid();
    assert!(mermaid.contains("timeout"));
    assert!(mermaid.contains("parallel_join"));
    assert!(mermaid.contains("parallel_race"));
    assert!(mermaid.contains("delay_async"));

    let out = tick_async_once(
        &mut tree,
        Whole {
            left: LeftHalf(1),
            right: RightHalf(2),
        },
    )
    .await
    .unwrap();
    assert_eq!(
        out,
        Tick::ok(Whole {
            left: LeftHalf(2),
            right: RightHalf(4),
        })
    );
}

#[tokio::test(start_paused = true)]
async fn parallel_race_non_success_winners_bracket_syntax_and_subtree_errors() {
    // Fast branch returning `Failure` or `Running` wins and cancels slower branch.
    for win_status in [BtStatus::Failure, BtStatus::Running] {
        let slow_dropped = Arc::new(AtomicBool::new(false));
        let slow_flag = Arc::clone(&slow_dropped);

        // Also exercises paren-less `parallel_race [...]` bracket syntax.
        let mut tree = bt!(u32 {
            parallel_race [
                action_async(move |x| {
                    let flag = Arc::clone(&slow_flag);
                    async move {
                        let _guard = DropFlag(flag);
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        (x + 99, BtStatus::Success)
                    }
                }),
                delay_async(Duration::from_millis(5), action(move |x| {
                    *x += 1;
                    win_status
                })),
            ]
        });

        assert_eq!(
            tick_async_once(&mut tree, 10).await.unwrap(),
            Tick::new(11, win_status)
        );
        assert!(slow_dropped.load(Ordering::SeqCst));
    }

    // Subtree error propagation through `sub` / `sub_async` inside `timeout`, `parallel_race`, and `parallel_join`.
    let sync_err_tree = bt!(u32, &'static str { try_action(|_| Err("sub_sync_err")) });
    let mut in_timeout = bt!(u32, &'static str {
        timeout(Duration::from_secs(1), sub(sync_err_tree))
    });
    assert_eq!(
        tick_async_once(&mut in_timeout, 1).await.unwrap_err(),
        "sub_sync_err"
    );

    let async_err_tree = bt!(u32, &'static str {
        try_action_async(|_| async { Err::<Tick<u32>, _>("sub_async_err") })
    });
    let mut in_race = bt!(u32, &'static str {
        parallel_race([
            sub_async(async_err_tree),
            delay_async(Duration::from_secs(1), action(|_| BtStatus::Success)),
        ])
    });
    assert_eq!(
        tick_async_once(&mut in_race, 1).await.unwrap_err(),
        "sub_async_err"
    );
}
