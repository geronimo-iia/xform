//! Async behavior trees: native RPITIT `AsyncNode`, `SyncToAsync`, `AsyncTimeout`, and
//! `ConcurrentAsyncRace`.
//!
//! Features required: `async-nodes`, `async`
//! Run: `cargo run --example 06_async_nodes --features "async-nodes,async"`

use std::time::Duration;

use xform::prelude::*;

/// Simulated async tool call with configurable latency — native RPITIT `AsyncNode`
/// (no `#[async_trait]` required on user implementations).
struct DelayedRpc {
    label: &'static str,
    delay: Duration,
}

impl AsyncNode<u32> for DelayedRpc {
    type State = Vec<&'static str>;

    async fn init(&self) -> Vec<&'static str> {
        Vec::new()
    }

    async fn step(
        &mut self,
        mut log: Vec<&'static str>,
        _input: u32,
    ) -> Outcome<Vec<&'static str>> {
        tokio::time::sleep(self.delay).await;
        log.push(self.label);
        Outcome::Success(log)
    }
}

#[tokio::main]
async fn main() {
    // ── 1. SyncToAsync: lift a pure synchronous Condition into an AsyncSequence ──
    println!("=== SyncToAsync + AsyncSequence ===");
    let mut seq = AsyncSequence::<u32, Vec<&'static str>>::new(vec![
        Box::new(SyncToAsync::new(condition(|x: &u32| *x > 5))),
        Box::new(DelayedRpc {
            label: "primary_rpc",
            delay: Duration::from_millis(5),
        }),
    ]);

    let ok = seq.step(seq.init().await, 10).await;
    println!("guard passed (10): {ok:?}");
    assert!(ok.is_success());

    let blocked = seq.step(seq.init().await, 2).await;
    println!("guard blocked (2): {blocked:?}");
    assert!(blocked.is_failure());

    // ── 2. AsyncTimeout: bounds a slow async node while preserving pre-tick State ──
    println!("\n=== AsyncTimeout ===");
    let mut timed = AsyncTimeout::new(
        DelayedRpc {
            label: "slow_rpc",
            delay: Duration::from_millis(200),
        },
        Duration::from_millis(20),
    );
    let initial = vec!["before_call"];
    let timed_out = timed.step(initial, 1).await;
    println!("timed out outcome: {timed_out:?}");
    assert_eq!(timed_out, Outcome::Failure(vec!["before_call"]));

    // ── 3. ConcurrentAsyncRace: fastest sibling wins, losing siblings are interrupted & reset ──
    println!("\n=== ConcurrentAsyncRace ===");
    let mut race = ConcurrentAsyncRace::<u32, Vec<&'static str>>::new(vec![
        Box::new(DelayedRpc {
            label: "replica_slow",
            delay: Duration::from_millis(100),
        }),
        Box::new(DelayedRpc {
            label: "replica_fast",
            delay: Duration::from_millis(5),
        }),
    ]);

    let states = race.init().await;
    let outcome = race.step(states, 42).await;
    println!("race winner states: {outcome:?}");
    assert!(outcome.is_success());
    assert_eq!(outcome.take_state(), vec![vec![], vec!["replica_fast"]]);
}
