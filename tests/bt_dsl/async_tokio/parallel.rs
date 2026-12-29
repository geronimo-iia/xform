//! Runtime-N `parallel_race` drop-guard tests, lock-free `parallel_join` virtual-clock concurrency
//! and 9-pair threshold truth table tests, async subtree splicing, `into_stream`, and `tracing`.

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::sync::Arc;

use futures_util::StreamExt as _;
use serde::Deserialize;
use xform::bt::dsl::BtRegistry;
use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, Describe, StageKind, define_btree};

use super::{parse_spec, tick_async_once};

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RaceCtx {
    steps: Vec<String>,
    winner: String,
}

#[derive(Deserialize)]
struct BranchCfg {
    tag: String,
    sleep_ms: u64,
}

#[tokio::test(start_paused = true)]
async fn parallel_race_zero_one_and_two_branches() {
    // 0 branches -> Failure at 0ms
    let reg_u32 = {
        let mut r = BtRegistry::<u32>::new_clonable();
        r.register_action("add5", |(): ()| {
            |n: &mut u32| {
                *n += 5;
                BtStatus::Success
            }
        });
        r
    };
    let mut race0 = reg_u32
        .compile_async(&parse_spec(
            r#"{"version":"0.3","root":{"parallel_race":[]}}"#,
        ))
        .unwrap();
    assert_eq!(tick_async_once(&mut race0, 7).await.unwrap(), Tick::fail(7));

    // 1 branch -> executes single branch directly
    let mut race1 = reg_u32
        .compile_async(&parse_spec(
            r#"{"version":"0.3","root":{"parallel_race":[{"action":"add5"}]}}"#,
        ))
        .unwrap();
    assert_eq!(tick_async_once(&mut race1, 7).await.unwrap(), Tick::ok(12));

    // 2 branches -> error winner cancels and drops losing future immediately
    let loser2 = Arc::new(AtomicBool::new(false));
    let loser2_flag = Arc::clone(&loser2);
    let mut reg2 = BtRegistry::<u32, &'static str>::new_clonable();
    reg2.register_try_action_async("fast_err", |(): ()| {
        |_: u32| async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            Err::<Tick<u32>, _>("race_err")
        }
    })
    .register_action_async("slow_ok", move |(): ()| {
        let flag = Arc::clone(&loser2_flag);
        move |x: u32| {
            let f = Arc::clone(&flag);
            async move {
                let _guard = DropFlag(f);
                tokio::time::sleep(Duration::from_secs(1)).await;
                Tick::ok(x + 1)
            }
        }
    });
    let mut race2 = reg2
        .compile_async(&parse_spec(
            r#"{"version":"0.3","root":{"parallel_race":[{"action_async":"slow_ok"},{"try_action_async":"fast_err"}]}}"#,
        ))
        .unwrap();
    assert_eq!(
        tick_async_once(&mut race2, 1).await.unwrap_err(),
        "race_err"
    );
    assert!(
        loser2.load(Ordering::SeqCst),
        "2-branch loser must drop immediately when winner finishes"
    );
}

#[tokio::test(start_paused = true)]
async fn parallel_race_four_branches_drops_all_three_losers_immediately() {
    let flags: [Arc<AtomicBool>; 4] = core::array::from_fn(|_| Arc::new(AtomicBool::new(false)));
    let mut reg4 = BtRegistry::<RaceCtx>::new_clonable();
    for (idx, flag) in flags.iter().enumerate() {
        let flag_cl = Arc::clone(flag);
        reg4.register_action_async(alloc::format!("b{idx}"), move |cfg: BranchCfg| {
            let branch_flag = Arc::clone(&flag_cl);
            move |mut ctx: RaceCtx| {
                let f = Arc::clone(&branch_flag);
                let tag = cfg.tag.clone();
                let dur = Duration::from_millis(cfg.sleep_ms);
                async move {
                    let _guard = DropFlag(f);
                    ctx.steps.push(alloc::format!("{tag}_start"));
                    tokio::time::sleep(dur).await;
                    ctx.winner = tag;
                    Tick::ok(ctx)
                }
            }
        });
    }

    let mut race4 = reg4
        .compile_async(&parse_spec(
            r#"{
              "version": "0.3",
              "root": {
                "label": "race4",
                "parallel_race": [
                  { "action_async": "b0", "with": { "tag": "b0", "sleep_ms": 400 } },
                  { "action_async": "b1", "with": { "tag": "b1", "sleep_ms": 150 } },
                  { "action_async": "b2", "with": { "tag": "b2", "sleep_ms": 25 } },
                  { "action_async": "b3", "with": { "tag": "b3", "sleep_ms": 300 } }
                ]
              }
            }"#,
        ))
        .unwrap();

    let t0 = tokio::time::Instant::now();
    let out = tick_async_once(
        &mut race4,
        RaceCtx {
            steps: vec!["init".into()],
            winner: String::new(),
        },
    )
    .await
    .unwrap();

    assert_eq!(t0.elapsed(), Duration::from_millis(25));
    assert_eq!(out.status, BtStatus::Success);
    assert_eq!(out.ctx.winner, "b2");
    assert_eq!(out.ctx.steps, vec!["init", "b2_start"]);
    for (idx, flag) in flags.iter().enumerate() {
        assert!(
            flag.load(Ordering::SeqCst),
            "branch {idx} Drop guard must have fired by 25ms"
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Sensors(u32);

#[derive(Debug, Clone, PartialEq, Eq)]
struct Motors(u32);

#[derive(Debug, Clone, PartialEq, Eq)]
struct Robot {
    sensors: Sensors,
    motors: Motors,
}

#[tokio::test(start_paused = true)]
async fn parallel_join_virtual_clock_concurrency_and_all_nine_threshold_pairs() {
    use BtStatus::{Failure as F, Running as R, Success as S};

    let mut s_reg = BtRegistry::<Sensors, &'static str>::new();
    s_reg.register_action("add10", |(): ()| {
        |s: &mut Sensors| {
            s.0 += 10;
            BtStatus::Success
        }
    });

    let mut m_reg = BtRegistry::<Motors, &'static str>::new();
    m_reg.register_action("mul3", |(): ()| {
        |m: &mut Motors| {
            m.0 *= 3;
            BtStatus::Success
        }
    });

    let mut reg = BtRegistry::<Robot, &'static str>::new();
    reg.register_join(
        "io_bus",
        |r: Robot| (r.sensors, r.motors),
        |sensors, motors| Robot { sensors, motors },
        s_reg,
        m_reg,
    );

    let mut tree = reg
        .compile_async(&parse_spec(
            r#"{
              "version": "0.3",
              "definitions": {
                "warm_sensors": {
                  "delay_async": { "duration": "40ms", "child": { "action": "add10" } }
                }
              },
              "root": {
                "label": "bus_join",
                "parallel_join": {
                  "join": "io_bus",
                  "k": 2,
                  "left": { "sub": "warm_sensors" },
                  "right": {
                    "delay_async": { "duration": "60ms", "child": { "action": "mul3" } }
                  }
                }
              }
            }"#,
        ))
        .unwrap();

    let desc = tree.describe();
    assert_eq!(desc.stages[0].operator, "parallel_join");
    assert_eq!(desc.stages[0].detail.as_deref(), Some("k = 2"));
    assert_eq!(desc.stages[0].children.len(), 2);

    let t0 = tokio::time::Instant::now();
    let out = tick_async_once(
        &mut tree,
        Robot {
            sensors: Sensors(5),
            motors: Motors(7),
        },
    )
    .await
    .unwrap();

    // Concurrent via `tokio::join!`: max(40ms, 60ms) == 60ms.
    assert_eq!(t0.elapsed(), Duration::from_millis(60));
    assert_eq!(
        out,
        Tick::ok(Robot {
            sensors: Sensors(15),
            motors: Motors(21),
        })
    );

    // Exhaustive 9 `(BtStatus, BtStatus)` pairs for both `k = 1` and `k = 2`
    let table = [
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

    for (sa, sb, expect_k1, expect_k2) in table {
        for (k, expected) in [(1usize, expect_k1), (2usize, expect_k2)] {
            let mut lr = BtRegistry::<u32>::new();
            lr.register_action("a", move |(): ()| move |_: &mut u32| sa);
            let mut rr = BtRegistry::<u32>::new();
            rr.register_action("b", move |(): ()| move |_: &mut u32| sb);

            let mut pair_reg = BtRegistry::<(u32, u32)>::new();
            pair_reg.register_join("pair", |(a, b)| (a, b), |a, b| (a, b), lr, rr);

            let mut jt = pair_reg
                .compile_async(&parse_spec(&alloc::format!(
                    r#"{{"version":"0.3","root":{{"parallel_join":{{"join":"pair","k":{k},"left":{{"action":"a"}},"right":{{"action":"b"}}}}}}}}"#
                )))
                .unwrap();

            assert_eq!(
                tick_async_once(&mut jt, (1, 2)).await.unwrap().status,
                expected,
                "k = {k} mismatch for ({sa:?}, {sb:?})"
            );
        }
    }
}

define_btree! {
    fn async_telemetry_ping(bonus: u32): u32 {
        ["ping"] delay_async(
            Duration::from_millis(15),
            action(move |n| {
                *n += bonus;
                BtStatus::Success
            }),
        )
    }
}

define_btree! {
    fn sync_boost(): u32 {
        ["boost"] action(|n| {
            *n *= 2;
            BtStatus::Success
        })
    }
}

#[tokio::test(start_paused = true)]
async fn async_and_sync_subtrees_describe_mermaid_and_safe_async_stream() {
    let mut reg = BtRegistry::<u32>::new_clonable();
    reg.register_subtree_async("telemetry_ping", |bonus: u32| async_telemetry_ping(bonus))
        .register_subtree("boost", |(): ()| sync_boost());

    let tree = reg
        .compile_async(&parse_spec(
            r#"{
              "version": "0.3",
              "name": "hybrid_async_mission",
              "root": {
                "label": "mission_seq",
                "sequence": [
                  { "label": "s_boost", "sub": "boost" },
                  { "label": "a_ping", "sub": "telemetry_ping", "with": 5 }
                ]
              }
            }"#,
        ))
        .unwrap();

    let desc = tree.describe();
    assert!(desc.is_async);
    assert_eq!(desc.stages[0].children[0].kind, StageKind::Composite);
    assert_eq!(
        desc.stages[0].children[0].detail.as_deref(),
        Some("sync_boost")
    );
    assert_eq!(
        desc.stages[0].children[1].detail.as_deref(),
        Some("async_telemetry_ping")
    );
    assert!(desc.to_mermaid().contains("async_telemetry_ping"));
    assert!(desc.to_tree_string().contains("[async]"));

    let mut stream = tree.into_stream(futures_util::stream::iter([3u32, 10u32]));
    let first = stream.next().await.unwrap().unwrap();
    let second = stream.next().await.unwrap().unwrap();
    assert!(stream.next().await.is_none());
    assert_eq!(first, Tick::ok(11));
    assert_eq!(second, Tick::ok(25));
}
