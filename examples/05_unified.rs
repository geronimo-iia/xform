//! Unified example: transducer pipeline + behavior tree + reactive driver.
//!
//! Scenario: sensor emits raw i32 readings.
//! 1. Normalise (×10) and reject spikes (> 500) via transducers.
//! 2. Route each clean reading through a BT: threshold guard → alarm action.
//! 3. Drive reactively over a Result stream; mid-stream error shows graceful recovery.

use xform::reactive::{Reaction, ReactiveStep, reactive_transduce};
use xform::{Filter, Map, Node, Outcome, Reducer, Sequence, Step, Transducer, transduce};

struct Collect;
impl Reducer<i32> for Collect {
    type Result = Vec<i32>;
    fn init(&self) -> Vec<i32> {
        vec![]
    }
    fn step(&mut self, mut acc: Vec<i32>, x: i32) -> Step<Vec<i32>> {
        acc.push(x);
        Step::Continue(acc)
    }
    fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
        acc
    }
}

struct AboveAlarm(i32);
impl Node<i32> for AboveAlarm {
    type State = Vec<String>;
    fn init(&self) -> Vec<String> {
        vec![]
    }
    fn step(&mut self, state: Vec<String>, input: i32) -> Outcome<Vec<String>> {
        if input > self.0 {
            Outcome::Success(state)
        } else {
            Outcome::Failure(state)
        }
    }
}

struct RaiseAlarm;
impl Node<i32> for RaiseAlarm {
    type State = Vec<String>;
    fn init(&self) -> Vec<String> {
        vec![]
    }
    fn step(&mut self, mut log: Vec<String>, input: i32) -> Outcome<Vec<String>> {
        log.push(format!("ALARM at {input}"));
        Outcome::Success(log)
    }
}

struct Pipeline;

impl ReactiveStep<i32, String> for Pipeline {
    type State = Vec<String>;
    fn init(&self) -> Vec<String> {
        vec![]
    }

    fn step(&mut self, mut log: Vec<String>, raw: i32) -> Reaction<Vec<String>, String> {
        // Transducer layer: map(×10) first, then filter out spikes.
        // Apply chain is inside-out: Map wraps Filter wraps Collect.
        let clean = transduce(
            Map(|raw: i32| raw * 10).apply(Filter(|v: &i32| *v <= 500).apply(Collect)),
            [raw],
        );

        // BT layer: alarm decision per clean reading.
        let mut tree: Sequence<i32, Vec<String>> =
            Sequence::new(vec![Box::new(AboveAlarm(300)), Box::new(RaiseAlarm)]);
        for v in clean {
            match tree.step(log.clone(), v) {
                Outcome::Success(new_log) => log = new_log,
                _ => log.push(format!("normal reading: {v}")),
            }
        }
        Reaction::Continue(log)
    }

    fn complete(&mut self, log: Vec<String>) -> Vec<String> {
        log
    }

    fn on_error(&mut self, mut log: Vec<String>, err: String) -> Vec<String> {
        log.push(format!("sensor error: {err}"));
        log
    }
}

fn main() {
    // raw=60  → ×10=600  → spike (>500), filtered out
    // raw=20  → ×10=200  → normal reading
    // raw=40  → ×10=400  → alarm (>300)
    // Err     → sensor fault, reactive pipeline stops
    // raw=10  → never reached
    let stream: Vec<Result<i32, String>> = vec![
        Ok(60),
        Ok(20),
        Ok(40),
        Err("CRC mismatch".to_string()),
        Ok(10),
    ];

    println!("Event log:");
    for entry in reactive_transduce(Pipeline, stream) {
        println!("  {entry}");
    }
}
