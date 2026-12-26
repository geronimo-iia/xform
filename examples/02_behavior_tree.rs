//! Behavior trees: prelude, state-polymorphic leaves, macros, branching, retry, and reactive
//! preemption.
//!
//! Run: `cargo run --example 02_behavior_tree`

use xform::prelude::*;

#[derive(Debug, Clone, Default)]
struct RobotState {
    attempts: usize,
    log: Vec<&'static str>,
}

#[derive(Debug, Clone, Copy)]
struct Telemetry {
    battery_ok: bool,
    target_visible: bool,
}

fn main() {
    // ── 1. sequence! and selector! with state-polymorphic Condition / Action leaves ──
    let mut mission: Sequence<Telemetry, RobotState> = sequence![
        condition(|t: &Telemetry| t.battery_ok),
        selector![
            sequence![
                condition(|t: &Telemetry| t.target_visible),
                action(|mut s: RobotState, _| {
                    s.log.push("engage target");
                    Outcome::Success(s)
                }),
            ],
            action(|mut s: RobotState, _| {
                s.log.push("patrol area");
                Outcome::Success(s)
            }),
        ],
    ];

    let s = mission.init();
    let res = mission.step(
        s,
        Telemetry {
            battery_ok: true,
            target_visible: false,
        },
    );
    println!("sequence! + selector!:      {res:?}");

    // ── 2. IfThenElse: clean 3-way branch without conflating guard failure vs body failure ──
    let mut branch = IfThenElse::new(
        condition(|t: &Telemetry| t.target_visible),
        action(|mut s: RobotState, _| {
            s.log.push("track");
            Outcome::Success(s)
        }),
        action(|mut s: RobotState, _| {
            s.log.push("search");
            Outcome::Success(s)
        }),
    );
    let out = branch.step(
        RobotState::default(),
        Telemetry {
            battery_ok: true,
            target_visible: true,
        },
    );
    println!("IfThenElse:                 {out:?}");

    // ── 3. Retry: retries transient failures up to N attempts (Running between attempts) ──
    let mut flaky = Retry::times(
        action(|mut s: RobotState, _| {
            s.attempts += 1;
            if s.attempts < 3 {
                s.log.push("transient failure");
                Outcome::Failure(s)
            } else {
                s.log.push("succeeded on attempt 3");
                Outcome::Success(s)
            }
        }),
        3,
    );

    let mut state = flaky.init();
    let tick = Telemetry {
        battery_ok: true,
        target_visible: true,
    };
    for i in 1..=3 {
        match flaky.step(state, tick) {
            Outcome::Running(s) => {
                println!(
                    "Retry tick {i}:               Running (attempts={})",
                    s.attempts
                );
                state = s;
            }
            Outcome::Success(s) => {
                println!("Retry tick {i}:               Success ({:?})", s.log);
                break;
            }
            other => {
                println!("Retry tick {i}:               {other:?}");
                break;
            }
        }
    }

    // ── 4. ReactiveSequence: re-evaluates guards every tick and preempts running children ──
    let mut reactive_nav: ReactiveSequence<Telemetry, RobotState> = reactive_sequence![
        condition(|t: &Telemetry| t.battery_ok),
        Wait::new(3), // takes 3 ticks to complete
        action(|mut s: RobotState, _| {
            s.log.push("arrived");
            Outcome::Success(s)
        }),
    ];

    let s = reactive_nav.init();
    let r1 = reactive_nav.step(
        s,
        Telemetry {
            battery_ok: true,
            target_visible: true,
        },
    );
    println!("ReactiveSequence tick 1:    {r1:?}");

    // Battery drops mid-navigation → guard fails and preempts the running Wait child
    let r2 = reactive_nav.step(
        r1.take_state(),
        Telemetry {
            battery_ok: false,
            target_visible: true,
        },
    );
    println!("ReactiveSequence preempted: {r2:?}");
}
