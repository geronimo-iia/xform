use xform::reactive::{Reaction, ReactiveStep, reactive_transduce};

struct Collector;

impl ReactiveStep<i32, String> for Collector {
    type State = Vec<i32>;
    fn init(&self) -> Vec<i32> {
        vec![]
    }
    fn step(&mut self, mut acc: Vec<i32>, input: i32) -> Reaction<Vec<i32>, String> {
        acc.push(input);
        Reaction::Continue(acc)
    }
    fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
        println!("  stream completed cleanly");
        acc
    }
    fn on_error(&mut self, acc: Vec<i32>, err: String) -> Vec<i32> {
        println!("  stream error: {err}");
        acc
    }
}

struct TakeUntilNeg;
impl ReactiveStep<i32, String> for TakeUntilNeg {
    type State = Vec<i32>;
    fn init(&self) -> Vec<i32> {
        vec![]
    }
    fn step(&mut self, mut acc: Vec<i32>, input: i32) -> Reaction<Vec<i32>, String> {
        if input < 0 {
            Reaction::Done(acc)
        } else {
            acc.push(input);
            Reaction::Continue(acc)
        }
    }
    fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
        acc
    }
    fn on_error(&mut self, acc: Vec<i32>, _err: String) -> Vec<i32> {
        acc
    }
}

fn main() {
    println!("Clean stream:");
    let result = reactive_transduce(Collector, vec![Ok(1), Ok(2), Ok(3)]);
    println!("  result: {:?}", result);

    println!("Stream with error:");
    let result = reactive_transduce(
        Collector,
        vec![Ok(1), Ok(2), Err("sensor fault".to_string()), Ok(3)],
    );
    println!("  result (before error): {:?}", result);

    println!("Early termination on negative:");
    let result = reactive_transduce(TakeUntilNeg, vec![Ok(10), Ok(20), Ok(-1), Ok(30)]);
    println!("  result: {:?}", result);
}
