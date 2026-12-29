//! Example 05: Synchronous Behavior Trees (`xform::bt`) demonstrating:
//! - Reusable named subtrees with `define_btree!`
//! - Stateless composites (`sequence`, `fallback`, `decision`, `guard`)
//! - Stateful memory (`sequence_mem`), `switch`, `retry_ticks`, and `run_once`
//! - Splicing a behavior tree directly into an `xform!` pipeline via `pipe(...)`
//! - Automatic `Describe` ASCII tree and Mermaid flowchart generation

use xform::bt::{BtStatus, Tick};
use xform::{Describe, SyncTransducer, bt, define_btree, xform};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Patrol,
    Charge,
    Standby,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Rover {
    battery: u8,
    mode: Mode,
    calibrated: bool,
    step: u8,
    log: Vec<&'static str>,
}

impl Rover {
    fn new(battery: u8, mode: Mode, step: u8) -> Self {
        Self {
            battery,
            mode,
            calibrated: false,
            step,
            log: Vec::new(),
        }
    }
}

define_btree! {
    /// Checks battery health before running field actions.
    pub fn battery_guard(min_pct: u8): Rover {
        ["battery_ok"] condition(move |r| r.battery >= min_pct)
    }
}

fn main() {
    let brain = bt!(Rover {
        ["rover_root"] sequence [
            ["power"] sub(battery_guard(20)),
            ["boot"]  run_once(action(|r| {
                r.calibrated = true;
                r.log.push("calibrated");
                BtStatus::Success
            })),
            ["dispatch"] switch(
                |r| r.mode,
                {
                    Mode::Patrol => ["patrol_seq"] sequence_mem [
                        ["scan"] action(|r| {
                            r.log.push("scan");
                            BtStatus::Success
                        }),
                        ["move"] action(|r| {
                            r.log.push("move");
                            if r.step == 0 {
                                BtStatus::Running
                            } else {
                                BtStatus::Success
                            }
                        }),
                    ],
                    Mode::Charge => ["dock"] action(|r| {
                        r.battery = 100;
                        r.log.push("charged");
                        BtStatus::Success
                    }),
                },
                ["idle"] action(|r| {
                    r.log.push("standby");
                    BtStatus::Success
                }),
            ),
        ]
    });

    // Embed the BT inside an `xform!` stream pipeline.
    let controller = xform!(Rover {
        ["mission"] pipe(brain) =>
    });

    println!("=== Behavior Tree ASCII ===");
    println!("{}", controller.describe().to_tree_string());

    let ticks: Vec<Tick<Rover>> = controller
        .collect_sync([
            // Tick 1: calibrates once, runs scan -> move (Running; sequence_mem saves index 1).
            Rover::new(80, Mode::Patrol, 0),
            // Tick 2: run_once skips calibration; sequence_mem resumes directly at move (Success).
            Rover::new(75, Mode::Patrol, 1),
            // Tick 3: switches to Charge mode.
            Rover::new(30, Mode::Charge, 0),
            // Tick 4: low battery fails the guard immediately.
            Rover::new(10, Mode::Standby, 0),
        ])
        .unwrap();

    for (i, tick) in ticks.iter().enumerate() {
        println!(
            "tick {}: status={:?}, battery={}, log={:?}",
            i + 1,
            tick.status,
            tick.ctx.battery,
            tick.ctx.log
        );
    }

    assert_eq!(ticks[0].status, BtStatus::Running);
    assert_eq!(ticks[0].ctx.log, vec!["calibrated", "scan", "move"]);
    assert_eq!(ticks[1].status, BtStatus::Success);
    assert_eq!(ticks[1].ctx.log, vec!["move"]);
    assert_eq!(ticks[2].status, BtStatus::Success);
    assert_eq!(ticks[2].ctx.battery, 100);
    assert_eq!(ticks[3].status, BtStatus::Failure);
}
