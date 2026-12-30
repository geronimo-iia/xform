//! Example 10: Retry, loop, and fallback patterns with `bt!` (`bt` feature).
//!
//! Demonstrates operators:
//! - `fallback` priority chain as the primary resilience pattern
//! - `guard` skipping an optional action when a precondition is false
//! - `decision` branching on a runtime predicate
//! - `retry` intra-tick retry on a flaky condition
//! - `repeat_n` running a child a fixed number of times
//! - `retry_ticks` returning `Running` across ticks before giving up
//! - `cooldown` rate-limiting an action (via `define_btree!`)
//!
//! Run with: `cargo run --example 10_bt_retry_fallback --features bt`

use core::ops::ControlFlow;
use std::time::Duration;

use xform::bt::{BtStatus, Tick};
use xform::{SyncTransducer, bt, define_btree};

#[derive(Debug, Clone)]
struct Service {
    failures: u32,
    running: bool,
    memory_ok: bool,
    log: Vec<&'static str>,
}

impl Service {
    fn new(failures: u32, running: bool, memory_ok: bool) -> Self {
        Self {
            failures,
            running,
            memory_ok,
            log: Vec::new(),
        }
    }
}

// `cooldown` rate-limits the restart action to once per `cooldown_ms`.
define_btree! {
    pub fn restart_subtree(cooldown_ms: u64): Service {
        cooldown(
            Duration::from_millis(cooldown_ms),
            action(|s: &mut Service| {
                s.log.push("restart");
                s.running = true;
                s.failures = 0;
                BtStatus::Success
            }),
        )
    }
}

#[allow(clippy::too_many_lines)]
fn main() {
    // --- fallback + decision ---
    //
    // Priority order:
    //   1. already healthy → succeed immediately
    //   2. memory ok → restart; memory ko → fail (no_memory)
    let mut watchdog = bt!(Service {
        ["watchdog"] fallback [
            ["healthy"]  condition(|s| s.running && s.failures == 0),
            ["recovery"] decision(
                |s| s.memory_ok,
                action(|s: &mut Service| { s.log.push("restart"); s.running = true; BtStatus::Success }),
                action(|s: &mut Service| { s.log.push("no_memory"); BtStatus::Failure }),
            ),
        ]
    });

    let mut tick = Tick::fail(Service::new(0, true, true));

    let _ = watchdog.push_sync(Service::new(0, true, true), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!("healthy   : {:?}  log={:?}", tick.status, tick.ctx.log);
    assert_eq!(tick.status, BtStatus::Success);
    assert_eq!(tick.ctx.log, [] as [&str; 0]);

    let _ = watchdog.push_sync(Service::new(2, false, true), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!("restart   : {:?}  log={:?}", tick.status, tick.ctx.log);
    assert_eq!(tick.status, BtStatus::Success);
    assert_eq!(tick.ctx.log, vec!["restart"]);

    let _ = watchdog.push_sync(Service::new(1, false, false), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!("no_memory : {:?}  log={:?}", tick.status, tick.ctx.log);
    assert_eq!(tick.status, BtStatus::Failure);
    assert_eq!(tick.ctx.log, vec!["no_memory"]);

    // --- guard: runs child when condition is true, returns Success (skips) when false ---
    // Useful for optional side-effects that should not block the parent sequence.
    let mut notifier = bt!(Service {
        ["notify"] guard(
            |s| s.failures > 0,
            action(|s: &mut Service| { s.log.push("alert_sent"); BtStatus::Success }),
        )
    });

    let _ = notifier.push_sync(Service::new(2, true, true), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!("guard hit : {:?}  log={:?}", tick.status, tick.ctx.log);
    assert_eq!(tick.status, BtStatus::Success);
    assert_eq!(tick.ctx.log, vec!["alert_sent"]);

    let _ = notifier.push_sync(Service::new(0, true, true), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!("guard skip: {:?}  log={:?}", tick.status, tick.ctx.log);
    assert_eq!(tick.status, BtStatus::Success); // skipped, still Success
    assert_eq!(tick.ctx.log, [] as [&str; 0]);

    // --- retry: 3 intra-tick attempts ---
    let mut probe = bt!(Service {
        ["probe"] retry(3, condition(|s| s.running))
    });

    let _ = probe.push_sync(Service::new(0, true, true), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!("probe ok  : {:?}", tick.status);
    assert_eq!(tick.status, BtStatus::Success);

    let _ = probe.push_sync(Service::new(0, false, true), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!("probe ko  : {:?}", tick.status);
    assert_eq!(tick.status, BtStatus::Failure);

    // --- repeat_n: exactly 3 warmup steps per tick ---
    let mut startup = bt!(Service {
        ["warmup"] repeat_n(3,
            action(|s: &mut Service| { s.log.push("warmup_step"); BtStatus::Success }),
        )
    });

    let _ = startup.push_sync(Service::new(0, true, true), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!(
        "warmup    : {:?}  steps={}",
        tick.status,
        tick.ctx.log.len()
    );
    assert_eq!(tick.status, BtStatus::Success);
    assert_eq!(tick.ctx.log.len(), 3);

    // --- retry_ticks: Running for 2 ticks, Failure on the 3rd ---
    let mut flaky = bt!(Service {
        ["flaky"] retry_ticks(3, condition(|s| s.failures == 0))
    });
    let s = || Service::new(1, false, true);
    let mut t1 = Tick::fail(s());
    let mut t2 = Tick::fail(s());
    let mut t3 = Tick::fail(s());

    let _ = flaky.push_sync(s(), |t| {
        t1 = t;
        Ok(ControlFlow::Continue(()))
    });
    let _ = flaky.push_sync(s(), |t| {
        t2 = t;
        Ok(ControlFlow::Continue(()))
    });
    let _ = flaky.push_sync(s(), |t| {
        t3 = t;
        Ok(ControlFlow::Continue(()))
    });
    println!(
        "retry_ticks: t1={:?} t2={:?} t3={:?}",
        t1.status, t2.status, t3.status
    );
    assert_eq!(t1.status, BtStatus::Running);
    assert_eq!(t2.status, BtStatus::Running);
    assert_eq!(t3.status, BtStatus::Failure);

    // --- cooldown: rate-limits restart to once per 500 ms ---
    let mut rate_limited = restart_subtree(500);

    let _ = rate_limited.push_sync(Service::new(0, false, true), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!("cooldown 1st: {:?}  log={:?}", tick.status, tick.ctx.log);
    assert_eq!(tick.status, BtStatus::Success);

    let _ = rate_limited.push_sync(Service::new(0, false, true), |t| {
        tick = t;
        Ok(ControlFlow::Continue(()))
    });
    println!("cooldown 2nd: {:?}  (blocked by cooldown)", tick.status);
    assert_eq!(tick.status, BtStatus::Failure);
}
