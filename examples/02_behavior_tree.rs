use xform::{Node, Outcome, Parallel, ParallelPolicy, Selector, Sequence};

struct Add(i32);
impl Node<i32> for Add {
    type State = i32;
    fn init(&self) -> i32 {
        0
    }
    fn step(&mut self, state: i32, _input: i32) -> Outcome<i32> {
        Outcome::Success(state + self.0)
    }
}

struct Fail;
impl Node<i32> for Fail {
    type State = i32;
    fn init(&self) -> i32 {
        0
    }
    fn step(&mut self, state: i32, _input: i32) -> Outcome<i32> {
        Outcome::Failure(state)
    }
}

struct Threshold(i32);
impl Node<i32> for Threshold {
    type State = i32;
    fn init(&self) -> i32 {
        0
    }
    fn step(&mut self, state: i32, input: i32) -> Outcome<i32> {
        if input > self.0 {
            Outcome::Success(state)
        } else {
            Outcome::Failure(state)
        }
    }
}

fn main() {
    let mut seq: Sequence<i32, i32> = Sequence::new(vec![
        Box::new(Add(1)),
        Box::new(Add(10)),
        Box::new(Add(100)),
    ]);
    println!("Sequence all-succeed:  {:?}", seq.step(0, 0));

    let mut seq_fail: Sequence<i32, i32> =
        Sequence::new(vec![Box::new(Add(1)), Box::new(Fail), Box::new(Add(100))]);
    println!("Sequence with fail:    {:?}", seq_fail.step(0, 0));

    let mut sel: Selector<i32, i32> =
        Selector::new(vec![Box::new(Fail), Box::new(Add(42)), Box::new(Fail)]);
    println!("Selector fallback:     {:?}", sel.step(0, 0));

    let mut guarded: Sequence<i32, i32> =
        Sequence::new(vec![Box::new(Threshold(5)), Box::new(Add(99))]);
    println!(
        "Guard pass (input=10): {:?}",
        guarded.step(guarded.init(), 10)
    );
    guarded.reset();
    println!(
        "Guard fail (input=3):  {:?}",
        guarded.step(guarded.init(), 3)
    );

    let mut par_all: Parallel<i32, i32> = Parallel::new(
        vec![Box::new(Add(1)), Box::new(Add(10)), Box::new(Add(100))],
        ParallelPolicy::RequireAll,
    );
    let state = par_all.init();
    println!("Parallel RequireAll:   {:?}", par_all.step(state, 0));

    let mut par_one: Parallel<i32, i32> = Parallel::new(
        vec![Box::new(Fail), Box::new(Add(7)), Box::new(Fail)],
        ParallelPolicy::RequireOne,
    );
    let state = par_one.init();
    println!("Parallel RequireOne:   {:?}", par_one.step(state, 0));
}
