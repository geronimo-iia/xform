#![cfg(all(feature = "bt", feature = "tokio"))]

use core::ops::ControlFlow;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::sync::Arc;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, Describe, StageKind, StopReason, bt, define_btree, xform};

async fn tick_once<T, B, Err>(tree: &mut T, bb: B) -> Result<Tick<B>, Err>
where
    T: AsyncTransducer<B, Out = Tick<B>, Err = Err>,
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
    Ok(out.expect("behavior tree emits one tick per input"))
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Mission {
    dirty: bool,
    steps: Vec<&'static str>,
    winner: &'static str,
}

#[tokio::test(start_paused = true)]
async fn virtual_clock_cooldown_and_delay_async() {
    let mut tree = bt!(u32 {
        ["gated"] cooldown(
            Duration::from_secs(1),
            ["wait"] delay_async(
                Duration::from_millis(250),
                action(|n| {
                    *n += 1;
                    BtStatus::Success
                }),
            ),
        )
    });

    let t0 = tokio::time::Instant::now();

    // First tick sleeps 250ms, succeeds, and arms the 1s cooldown at t = 250ms.
    let first = tick_once(&mut tree, 0).await.unwrap();
    assert_eq!(first, Tick::ok(1));
    assert_eq!(t0.elapsed(), Duration::from_millis(250));

    // Immediate second tick is rejected by cooldown without incurring the 250ms delay.
    let second = tick_once(&mut tree, 1).await.unwrap();
    assert_eq!(second, Tick::fail(1));
    assert_eq!(t0.elapsed(), Duration::from_millis(250));

    // Advance 999ms: still inside the 1s cooldown window.
    tokio::time::advance(Duration::from_millis(999)).await;
    let third = tick_once(&mut tree, 1).await.unwrap();
    assert_eq!(third, Tick::fail(1));

    // Advance 1ms more (total 1000ms since last success): cooldown expires, delay runs again.
    tokio::time::advance(Duration::from_millis(1)).await;
    let fourth = tick_once(&mut tree, 1).await.unwrap();
    assert_eq!(fourth, Tick::ok(2));
    assert_eq!(t0.elapsed(), Duration::from_millis(1_500));
}

#[tokio::test(start_paused = true)]
async fn timeout_rolls_back_partial_mutations_and_preserves_success() {
    let mut tree = bt!(Mission, &'static str {
        ["bounded"] timeout(
            Duration::from_millis(50),
            sequence [
                action(|m| {
                    m.dirty = true;
                    m.steps.push("pre");
                    BtStatus::Success
                }),
                try_action_async(|mut m| async move {
                    if m.winner == "err" {
                        return Err("boom");
                    }
                    let wait = if m.winner == "fast" {
                        Duration::from_millis(10)
                    } else {
                        Duration::from_millis(200)
                    };
                    tokio::time::sleep(wait).await;
                    m.steps.push("post");
                    Ok(Tick::ok(m))
                }),
            ],
        )
    });

    // Slow run exceeds 50ms: partial mutations (`dirty = true`, `"pre"`) roll back to snapshot.
    let t0 = tokio::time::Instant::now();
    let initial_slow = Mission {
        dirty: false,
        steps: vec!["init"],
        winner: "slow",
    };
    let timed_out = tick_once(&mut tree, initial_slow.clone()).await.unwrap();
    assert_eq!(timed_out, Tick::fail(initial_slow));
    assert_eq!(t0.elapsed(), Duration::from_millis(50));

    // Fast run finishes in 10ms: mutations are preserved.
    let initial_fast = Mission {
        dirty: false,
        steps: vec!["init"],
        winner: "fast",
    };
    let fast_out = tick_once(&mut tree, initial_fast).await.unwrap();
    assert_eq!(
        fast_out,
        Tick::ok(Mission {
            dirty: true,
            steps: vec!["init", "pre", "post"],
            winner: "fast",
        })
    );
    assert_eq!(t0.elapsed(), Duration::from_millis(60));

    // Fallible error inside timeout propagates cleanly without waiting for deadline.
    let err_in = Mission {
        dirty: false,
        steps: vec!["init"],
        winner: "err",
    };
    let err = tick_once(&mut tree, err_in).await.unwrap_err();
    assert_eq!(err, "boom");
    assert_eq!(t0.elapsed(), Duration::from_millis(60));
}

#[tokio::test(start_paused = true)]
async fn parallel_race_winner_cancels_and_drops_losers_immediately() {
    let slow_dropped = Arc::new(AtomicBool::new(false));
    let med_dropped = Arc::new(AtomicBool::new(false));
    let slow_flag = Arc::clone(&slow_dropped);
    let med_flag = Arc::clone(&med_dropped);

    let mut tree = bt!(Mission {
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
    let out = tick_once(
        &mut tree,
        Mission {
            dirty: false,
            steps: vec!["start"],
            winner: "",
        },
    )
    .await
    .unwrap();

    assert_eq!(t0.elapsed(), Duration::from_millis(20));
    assert_eq!(
        out,
        Tick::ok(Mission {
            dirty: false,
            steps: vec!["start", "fast_done"],
            winner: "fast",
        })
    );
    assert!(
        slow_dropped.load(Ordering::SeqCst),
        "slow losing branch must be dropped immediately"
    );
    assert!(
        med_dropped.load(Ordering::SeqCst),
        "medium losing branch must be dropped immediately"
    );

    // Verify 0-branch, 1-branch, and error-propagating parallel_race forms.
    let mut empty = bt!(u32 { parallel_race([]) });
    assert_eq!(tick_once(&mut empty, 7).await.unwrap(), Tick::fail(7));

    let mut single = bt!(u32 {
        parallel_race([action(|n| {
            *n += 5;
            BtStatus::Success
        })])
    });
    assert_eq!(tick_once(&mut single, 7).await.unwrap(), Tick::ok(12));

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
    assert_eq!(tick_once(&mut err_race, 1).await.unwrap_err(), "fast_err");
    assert!(loser_dropped.load(Ordering::SeqCst));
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
    let out = tick_once(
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

    // Exhaustively verify all 9 (BtStatus, BtStatus) combinations for k = 1 and k = 2.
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
            tick_once(&mut t1, (1, 2)).await.unwrap().status,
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
            tick_once(&mut t2, (1, 2)).await.unwrap().status,
            expect_k2,
            "k = 2 failed for ({sa:?}, {sb:?})"
        );
    }

    // Error propagation from a failing child branch.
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
        tick_once(&mut err_join, (0, 0)).await.unwrap_err(),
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

#[tokio::test]
async fn run_channel_preempts_retry_until_success_under_10ms() {
    let retry_bt = bt!(u32 {
        ["retry_loop"] retry_until_success(
            ["long_wait"] delay_async(
                Duration::from_secs(10),
                action(|n| {
                    *n += 1;
                    BtStatus::Failure
                }),
            ),
        )
    });

    let pipeline = xform!(u32 {
        ["pass"] map(|x| x) =>
        ["bt"] pipe_async(retry_bt) =>
    });

    let (in_tx, in_rx) = mpsc::channel(4);
    let (out_tx, _out_rx) = mpsc::channel(4);
    let cancel = CancellationToken::new();

    let driver = tokio::spawn(pipeline.run_channel(in_rx, out_tx, cancel.clone()));

    in_tx.send(1).await.unwrap();
    // Let the actor pick up the item and enter the 10-second `delay_async` inside `retry_until_success`.
    tokio::time::sleep(Duration::from_millis(5)).await;

    let cancel_start = std::time::Instant::now();
    cancel.cancel();
    let reason = driver.await.unwrap();
    let elapsed = cancel_start.elapsed();

    assert_eq!(reason, StopReason::Cancelled);
    assert!(
        elapsed < Duration::from_millis(10),
        "expected cancellation in < 10ms, took {elapsed:?}"
    );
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

    let out = tick_once(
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

mod no_prelude_tokio_hygiene {
    #![no_implicit_prelude]

    #[allow(dead_code)]
    pub fn build() -> impl ::xform::AsyncTransducer<
        (u32, u32),
        Out = ::xform::bt::Tick<(u32, u32)>,
        Err = ::core::convert::Infallible,
    > + ::xform::Describe {
        ::xform::bt!((u32, u32) {
            ["t"] timeout(
                ::core::time::Duration::from_millis(50),
                ["r"] parallel_race([
                    ["d"] delay_async(
                        ::core::time::Duration::from_millis(10),
                        action(|_| ::xform::bt::BtStatus::Success),
                    ),
                    ["j"] parallel_join(
                        1,
                        |(a, b)| (a, b),
                        |a, b| (a, b),
                        ::xform::bt!(u32 { action(|_| ::xform::bt::BtStatus::Success) }),
                        ::xform::bt!(u32 { action(|_| ::xform::bt::BtStatus::Failure) }),
                    ),
                ]),
            )
        })
    }
}
