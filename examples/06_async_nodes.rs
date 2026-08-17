//! Async leaf nodes: sequential and concurrent async BT composition.
//!
//! Feature required: `async-nodes`
//! Run: `cargo run --example 06_async_nodes --features async-nodes`
//!
//! Demonstrates three capabilities:
//! 1. `AsyncNode` — leaf node with async `step`
//! 2. `AsyncSequence` — guard + action chained left-to-right, async
//! 3. `ConcurrentAsyncParallel` — multiple sensors polled simultaneously via `join_all`

use async_trait::async_trait;
use xform::{
    AsyncSequence, ConcurrentAsyncParallel, Outcome, ParallelPolicy, async_node::AsyncNode,
};

// ---- Leaf nodes ----

/// Async accumulator: sums inputs; succeeds when sum reaches the threshold.
struct Accumulator {
    threshold: u32,
}

#[async_trait]
impl AsyncNode<u32> for Accumulator {
    type State = u32;

    async fn init(&self) -> u32 {
        0
    }

    async fn step(&mut self, state: u32, input: u32) -> Outcome<u32> {
        let next = state + input;
        if next >= self.threshold {
            Outcome::Success(next)
        } else {
            Outcome::Running(next)
        }
    }
}

/// Guard: passes only inputs above the threshold.
struct Guard(u32);

#[async_trait]
impl AsyncNode<u32> for Guard {
    type State = u32;

    async fn init(&self) -> u32 {
        0
    }

    async fn step(&mut self, state: u32, input: u32) -> Outcome<u32> {
        if input > self.0 {
            Outcome::Success(state)
        } else {
            Outcome::Failure(state)
        }
    }
}

// ---- Main ----

#[tokio::main]
async fn main() {
    // ── 1. Basic AsyncNode ──────────────────────────────────────────────────
    println!("=== AsyncNode ===");

    let mut acc = Accumulator { threshold: 10 };
    let s0 = acc.init().await;
    let s1 = acc.step(s0, 4).await; // Running(4)
    let s2 = acc.step(s1.take_state(), 4).await; // Running(8)
    let s3 = acc.step(s2.take_state(), 4).await; // Success(12)

    assert!(s3.is_success(), "should succeed once sum ≥ 10");
    println!("accumulated to: {}", s3.take_state());

    // ── 2. AsyncSequence: guard → log alarm ────────────────────────────────
    println!("\n=== AsyncSequence ===");

    // State type must be the same for all children: use () for guard,
    // so here we use a simpler sequence: guard(5) → accumulator(0).
    // When guard fails the sequence aborts without running the accumulator.
    let mut seq = AsyncSequence::<u32, u32>::new(vec![
        Box::new(Guard(5)),
        Box::new(Accumulator { threshold: 0 }),
    ]);

    let s = seq.init().await;
    let ok = seq.step(s, 10).await; // guard passes (10 > 5), accumulator runs
    assert!(!ok.is_failure(), "should not fail when guard passes");
    println!(
        "guard passed (input=10): running={} success={}",
        ok.is_running(),
        ok.is_success()
    );

    let s = seq.init().await;
    let blocked = seq.step(s, 3).await; // guard fails (3 ≤ 5)
    assert!(blocked.is_failure());
    println!("guard blocked (input=3): failure={}", blocked.is_failure());

    // ── 3. ConcurrentAsyncParallel: two sensors polled simultaneously ───────
    println!("\n=== ConcurrentAsyncParallel ===");

    // Both sensors are advanced in the same tick via join_all.
    // RequireAll: both must succeed before the parallel node succeeds.
    let mut par = ConcurrentAsyncParallel::<u32, u32>::new(
        vec![
            Box::new(Accumulator { threshold: 10 }),
            Box::new(Accumulator { threshold: 10 }),
        ],
        ParallelPolicy::RequireAll,
    );

    let states = par.init().await;
    println!("initial states: {:?}", states); // [0, 0]

    // tick 1: input=6 → both at Running(6)
    let states = par.step(states, 6).await;
    assert!(states.is_running());
    println!("after tick 1 (input=6): running={}", states.is_running());

    // tick 2: input=5 → both at Success(11)
    let states = par.step(states.take_state(), 5).await;
    assert!(states.is_success());
    println!("after tick 2 (input=5): success={}", states.is_success());

    // RequireOne: succeed as soon as any child succeeds
    let mut par_one = ConcurrentAsyncParallel::<u32, u32>::new(
        vec![
            Box::new(Accumulator { threshold: 5 }),
            Box::new(Accumulator { threshold: 100 }),
        ],
        ParallelPolicy::RequireOne,
    );

    let states = par_one.init().await;
    let outcome = par_one.step(states, 6).await; // fast succeeds (6 ≥ 5), slow still running
    assert!(outcome.is_success());
    println!(
        "RequireOne: success when one child done={}",
        outcome.is_success()
    );
}
