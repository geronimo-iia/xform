//! Realistic robotics / AI agent control loop combining:
//! 1. Stream conditioning via fused transducers (`Map` → `Filter` → `Dedupe`)
//! 2. `ReactiveSequence` safety/battery guard preemption over a multi-tick task
//! 3. `AsyncRetry` + `AsyncTimeout` around an external async tool/planner call
//!
//! Features required: `async-nodes`, `async`
//! Run: `cargo run --example 08_reactive_bt_agent --features "async-nodes,async"`

use std::time::Duration;

use xform::prelude::*;

#[derive(Debug, Clone, PartialEq, Eq)]
struct RawTelemetry {
    battery_pct: i32,
    obstacle_cm: i32,
    needs_replan: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CleanTelemetry {
    battery_pct: u8,
    obstacle_cm: u32,
    needs_replan: bool,
}

#[derive(Debug, Clone, Default)]
struct AgentState {
    nav_ticks: u32,
    replans: u32,
    events: Vec<&'static str>,
}

/// Simulated remote planner RPC: times out on the first attempt, succeeds on the second.
struct PlannerRpc {
    calls: u32,
}

impl AsyncNode<CleanTelemetry> for PlannerRpc {
    type State = AgentState;

    async fn init(&self) -> AgentState {
        AgentState::default()
    }

    async fn step(&mut self, mut state: AgentState, _input: CleanTelemetry) -> Outcome<AgentState> {
        self.calls += 1;
        if self.calls == 1 {
            // Simulate a stalled network call that exceeds AsyncTimeout
            tokio::time::sleep(Duration::from_millis(120)).await;
        } else {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        state.replans += 1;
        state.events.push("replan_succeeded");
        Outcome::Success(state)
    }

    async fn interrupt(&mut self) {
        // Called by AsyncTimeout when the stalled attempt is cancelled
    }
}

#[tokio::main]
async fn main() {
    // ── 1. Condition raw telemetry stream in one fused transducer pass ──
    let raw_stream = vec![
        RawTelemetry {
            battery_pct: -1,
            obstacle_cm: 120,
            needs_replan: false,
        }, // invalid, dropped
        RawTelemetry {
            battery_pct: 80,
            obstacle_cm: 120,
            needs_replan: false,
        }, // tick 1: nav running
        RawTelemetry {
            battery_pct: 80,
            obstacle_cm: 120,
            needs_replan: false,
        }, // duplicate, deduped
        RawTelemetry {
            battery_pct: 75,
            obstacle_cm: 100,
            needs_replan: true,
        }, // tick 2: nav + replan
        RawTelemetry {
            battery_pct: 12,
            obstacle_cm: 90,
            needs_replan: false,
        }, // tick 3: low battery → preempt!
        RawTelemetry {
            battery_pct: 85,
            obstacle_cm: 150,
            needs_replan: false,
        }, // tick 4: recovered
    ];

    let frames = transduce(
        Filter(|r: &RawTelemetry| r.battery_pct >= 0 && r.obstacle_cm >= 0)
            .then(Map(|r: RawTelemetry| CleanTelemetry {
                battery_pct: u8::try_from(r.battery_pct.min(100)).unwrap_or(0),
                obstacle_cm: u32::try_from(r.obstacle_cm).unwrap_or(0),
                needs_replan: r.needs_replan,
            }))
            .then(Dedupe::new())
            .apply(Collect::new()),
        raw_stream,
    );
    println!("Conditioned {} frames from raw telemetry\n", frames.len());

    // ── 2. Reactive safety + navigation behavior tree ──
    // Guards are re-checked on every tick; low battery immediately preempts the multi-tick task.
    let mut nav_tree: ReactiveSequence<CleanTelemetry, AgentState> = reactive_sequence![
        condition(|t: &CleanTelemetry| t.battery_pct >= 20),
        condition(|t: &CleanTelemetry| t.obstacle_cm >= 30),
        action(|mut s: AgentState, _| {
            s.nav_ticks += 1;
            if s.nav_ticks >= 3 {
                s.events.push("waypoint_reached");
                Outcome::Success(s)
            } else {
                s.events.push("navigating");
                Outcome::Running(s)
            }
        }),
    ];

    // ── 3. Async tool node: Retry(2) wrapping AsyncTimeout(25ms) around PlannerRpc ──
    let mut planner = AsyncRetry::times(
        AsyncTimeout::new(PlannerRpc { calls: 0 }, Duration::from_millis(25)),
        2,
    );

    // ── 4. Control loop ──
    let mut state = nav_tree.init();
    for (idx, frame) in frames.into_iter().enumerate() {
        println!(
            "Tick {}: battery={}% obstacle={}cm replan={}",
            idx + 1,
            frame.battery_pct,
            frame.obstacle_cm,
            frame.needs_replan
        );

        match nav_tree.step(state, frame.clone()) {
            Outcome::Running(s) => {
                println!("  nav: Running (ticks={})", s.nav_ticks);
                state = s;
            }
            Outcome::Success(s) => {
                println!("  nav: Success");
                nav_tree.reset();
                state = s;
            }
            Outcome::Failure(mut s) => {
                println!("  nav: Preempted / Safety Failure → returning to dock");
                s.events.push("safety_preempt");
                state = s;
                continue;
            }
            Outcome::Interrupted(s) => {
                println!("  nav: Interrupted");
                state = s;
                continue;
            }
        }

        // If the frame requests a remote replan, drive AsyncRetry(AsyncTimeout(PlannerRpc))
        if frame.needs_replan {
            loop {
                match planner.step(state, frame.clone()).await {
                    Outcome::Running(s) => {
                        println!("  planner: attempt timed out, retrying...");
                        state = s;
                    }
                    Outcome::Success(s) => {
                        println!("  planner: Success (replans={})", s.replans);
                        planner.reset().await;
                        state = s;
                        break;
                    }
                    Outcome::Failure(s) | Outcome::Interrupted(s) => {
                        println!("  planner: failed after retries");
                        planner.reset().await;
                        state = s;
                        break;
                    }
                }
            }
        }
    }

    println!("\nFinal agent event log: {:?}", state.events);
    assert!(state.events.contains(&"replan_succeeded"));
    assert!(state.events.contains(&"safety_preempt"));
}
