use xform::{
    Filter, FlatMap, Inverter, Map, Node, NodeMapState, Outcome, Parallel, ParallelPolicy, Reducer,
    Repeat, Scan, Selector, Sequence, Step, Take, TakeWhile, Transducer, UnitError, UnitResult,
    YieldToken, transduce,
};

// ---- Vec sink ----

struct VecSink<T>(std::marker::PhantomData<T>);

impl<T> VecSink<T> {
    fn new() -> Self {
        VecSink(std::marker::PhantomData)
    }
}

impl<T> Reducer<T> for VecSink<T> {
    type Result = Vec<T>;
    fn init(&self) -> Vec<T> {
        vec![]
    }
    fn step(&mut self, mut acc: Vec<T>, input: T) -> Step<Vec<T>> {
        acc.push(input);
        Step::Continue(acc)
    }
    fn complete(&mut self, acc: Vec<T>) -> Vec<T> {
        acc
    }
}

// ---- Transducer tests ----

#[test]
fn map_doubles() {
    let result = transduce(Map(|x: i32| x * 2).apply(VecSink::new()), [1, 2, 3]);
    assert_eq!(result, vec![2, 4, 6]);
}

#[test]
fn filter_evens() {
    let result = transduce(
        Filter(|x: &i32| x % 2 == 0).apply(VecSink::new()),
        [1, 2, 3, 4, 5],
    );
    assert_eq!(result, vec![2, 4]);
}

#[test]
fn scan_running_sum() {
    let result = transduce(
        Scan {
            init: 0i32,
            f: |acc, x| acc + x,
        }
        .apply(VecSink::new()),
        [1, 2, 3, 4],
    );
    assert_eq!(result, vec![1, 3, 6, 10]);
}

#[test]
fn take_first_n() {
    let result = transduce(Take(3).apply(VecSink::new()), [1, 2, 3, 4, 5]);
    assert_eq!(result, vec![1, 2, 3]);
}

#[test]
fn take_while_positive() {
    let result = transduce(
        TakeWhile(|x: &i32| *x > 0).apply(VecSink::new()),
        [1, 2, -1, 3, 4],
    );
    assert_eq!(result, vec![1, 2]);
}

#[test]
fn flat_map_expand() {
    let result = transduce(
        FlatMap(|x: i32| vec![x, x * 10]).apply(VecSink::new()),
        [1, 2, 3],
    );
    assert_eq!(result, vec![1, 10, 2, 20, 3, 30]);
}

#[test]
fn nested_composition_filter_then_map() {
    // filter(even) runs first, then map(double): nest inner-first in apply chain
    let result = transduce(
        Filter(|x: &i32| x % 2 == 0).apply(Map(|x: i32| x * 2).apply(VecSink::new())),
        [1, 2, 3, 4, 5],
    );
    assert_eq!(result, vec![4, 8]);
}

// ---- UnitResult tests ----

#[test]
fn unit_result_and_then_chains_emit() {
    let r: UnitResult<i32, i32> = UnitResult::Emit(10, 5);
    let r2 = r.and_then(|s, o| UnitResult::Emit(s + 1, o * 2));
    assert_eq!(r2, UnitResult::Emit(11, 10));
}

#[test]
fn unit_result_and_then_propagates_silent() {
    let r: UnitResult<i32, i32> = UnitResult::Silent(10);
    let r2 = r.and_then(UnitResult::Emit);
    assert_eq!(r2, UnitResult::Silent(10));
}

#[test]
fn unit_result_and_then_propagates_fail() {
    let r: UnitResult<i32, i32> = UnitResult::Fail(10, UnitError::new("err"));
    let r2 = r.and_then(UnitResult::Emit);
    assert!(matches!(r2, UnitResult::Fail(10, _)));
}

#[test]
fn unit_result_or_else_recovers() {
    let r: UnitResult<i32, i32> = UnitResult::Fail(10, UnitError::new("err"));
    let r2 = r.or_else(|s, _| UnitResult::Emit(s, 99));
    assert_eq!(r2, UnitResult::Emit(10, 99));
}

#[test]
fn unit_result_or_else_skips_emit() {
    let r: UnitResult<i32, i32> = UnitResult::Emit(10, 5);
    let r2 = r.or_else(|s, _| UnitResult::Emit(s, 99));
    assert_eq!(r2, UnitResult::Emit(10, 5));
}

// ---- FlatEmit tests ----

#[test]
fn flat_emit_chains_via_flat_map_emit() {
    let r: UnitResult<i32, i32> = UnitResult::FlatEmit(0, vec![1, 2, 3]);
    let chained = r.flat_map_emit(|s, items| {
        let sum: i32 = items.iter().sum();
        UnitResult::Emit(s + sum, sum)
    });
    assert_eq!(chained, UnitResult::Emit(6, 6));
}

#[test]
fn flat_emit_single_emit_treated_as_flat_emit() {
    let r: UnitResult<i32, i32> = UnitResult::Emit(0, 5);
    let chained = r.flat_map_emit(|s, items| UnitResult::Emit(s, items.into_iter().sum()));
    assert_eq!(chained, UnitResult::Emit(0, 5));
}

#[test]
fn flat_emit_map_applies_to_each_item() {
    let r: UnitResult<i32, i32> = UnitResult::FlatEmit(0, vec![1, 2, 3]);
    let mapped = r.map(|x| x * 10);
    assert_eq!(mapped, UnitResult::FlatEmit(0, vec![10, 20, 30]));
}

#[test]
fn flat_emit_and_then_returns_silent() {
    let r: UnitResult<i32, i32> = UnitResult::FlatEmit(5, vec![1, 2]);
    let chained = r.and_then(|s, o| UnitResult::Emit(s, o * 10));
    assert_eq!(chained, UnitResult::Silent(5));
}

// ---- YieldToken / SimpleScheduler tests ----

#[test]
fn yield_token_not_ready_until_resumed() {
    let (token, handle) = YieldToken::new();
    assert!(!token.is_ready());
    handle.resume();
    assert!(token.is_ready());
}

#[test]
fn yield_token_resume_two_phase_step() {
    use xform::SimpleScheduler;

    let (token, handle) = YieldToken::new();
    let r: UnitResult<i32, String> = UnitResult::Yield(0, token);

    // Before resume: scheduler tick does nothing
    let mut sched: SimpleScheduler<i32, String> = SimpleScheduler::new();
    if let UnitResult::Yield(s, t) = r {
        sched.enqueue(s, t, |state| {
            UnitResult::Emit(state + 1, "done".to_string())
        });
    }
    let results = sched.tick();
    assert!(results.is_empty()); // not ready yet

    handle.resume();
    let results = sched.tick();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0], UnitResult::Emit(1, "done".to_string()));
    assert!(sched.is_empty());
}

#[test]
fn yield_propagates_through_and_then() {
    let (token, _handle) = YieldToken::new();
    let r: UnitResult<i32, i32> = UnitResult::Yield(5, token);
    let r2 = r.and_then(|s, o| UnitResult::Emit(s, o * 2));
    assert!(matches!(r2, UnitResult::Yield(5, _)));
}

// ---- Node tests ----

struct AlwaysFail;
impl Node<i32> for AlwaysFail {
    type State = i32;
    fn init(&self) -> i32 {
        0
    }
    fn step(&mut self, state: i32, _input: i32) -> Outcome<i32> {
        Outcome::Failure(state)
    }
}

struct AddToState(i32);
impl Node<i32> for AddToState {
    type State = i32;
    fn init(&self) -> i32 {
        0
    }
    fn step(&mut self, state: i32, _input: i32) -> Outcome<i32> {
        Outcome::Success(state + self.0)
    }
}

#[test]
fn sequence_all_succeed() {
    let mut seq: Sequence<i32, i32> = Sequence::new(vec![
        Box::new(AddToState(1)),
        Box::new(AddToState(10)),
        Box::new(AddToState(100)),
    ]);
    let outcome = seq.step(0, 0);
    assert_eq!(outcome, Outcome::Success(111));
}

#[test]
fn sequence_aborts_on_failure() {
    let mut seq: Sequence<i32, i32> = Sequence::new(vec![
        Box::new(AddToState(1)),
        Box::new(AlwaysFail),
        Box::new(AddToState(100)), // must not run
    ]);
    let outcome = seq.step(0, 0);
    assert_eq!(outcome, Outcome::Failure(1)); // state after first child
}

#[test]
fn selector_succeeds_on_first_success() {
    let mut sel: Selector<i32, i32> = Selector::new(vec![
        Box::new(AlwaysFail),
        Box::new(AddToState(42)),
        Box::new(AlwaysFail),
    ]);
    let outcome = sel.step(0, 0);
    assert_eq!(outcome, Outcome::Success(42));
}

#[test]
fn selector_fails_when_all_fail() {
    let mut sel: Selector<i32, i32> =
        Selector::new(vec![Box::new(AlwaysFail), Box::new(AlwaysFail)]);
    let outcome = sel.step(0, 0);
    assert!(outcome.is_failure());
}

#[test]
fn selector_tries_fallback() {
    let mut sel: Selector<i32, i32> =
        Selector::new(vec![Box::new(AlwaysFail), Box::new(AddToState(5))]);
    assert_eq!(sel.step(0, 0), Outcome::Success(5));
}

// ---- Parallel tests ----

#[test]
fn parallel_require_all_succeeds_when_all_succeed() {
    let mut par: Parallel<i32, i32> = Parallel::new(
        vec![Box::new(AddToState(1)), Box::new(AddToState(10))],
        ParallelPolicy::RequireAll,
    );
    let state = par.init();
    let outcome = par.step(state, 0);
    assert!(outcome.is_success());
    assert_eq!(outcome.take_state(), vec![1, 10]);
}

#[test]
fn parallel_require_all_fails_when_any_fail() {
    let mut par: Parallel<i32, i32> = Parallel::new(
        vec![Box::new(AddToState(1)), Box::new(AlwaysFail)],
        ParallelPolicy::RequireAll,
    );
    let state = par.init();
    assert!(par.step(state, 0).is_failure());
}

#[test]
fn parallel_require_one_succeeds_on_first_success() {
    let mut par: Parallel<i32, i32> = Parallel::new(
        vec![Box::new(AlwaysFail), Box::new(AddToState(5))],
        ParallelPolicy::RequireOne,
    );
    let state = par.init();
    assert!(par.step(state, 0).is_success());
}

#[test]
fn parallel_require_one_fails_when_all_fail() {
    let mut par: Parallel<i32, i32> = Parallel::new(
        vec![Box::new(AlwaysFail), Box::new(AlwaysFail)],
        ParallelPolicy::RequireOne,
    );
    let state = par.init();
    assert!(par.step(state, 0).is_failure());
}

#[test]
fn parallel_require_n_succeeds_when_n_succeed() {
    let mut par: Parallel<i32, i32> = Parallel::new(
        vec![
            Box::new(AddToState(1)),
            Box::new(AlwaysFail),
            Box::new(AddToState(3)),
        ],
        ParallelPolicy::RequireN(2),
    );
    let state = par.init();
    assert!(par.step(state, 0).is_success());
}

// ---- Reactive tests ----

use xform::reactive::{Reaction, ReactiveStep, reactive_transduce};

struct CollectReactive;

impl ReactiveStep<i32, String> for CollectReactive {
    type State = Vec<i32>;
    fn init(&self) -> Vec<i32> {
        vec![]
    }
    fn step(&mut self, mut acc: Vec<i32>, input: i32) -> Reaction<Vec<i32>, String> {
        acc.push(input);
        Reaction::Continue(acc)
    }
    fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
        acc
    }
    fn on_error(&mut self, acc: Vec<i32>, _err: String) -> Vec<i32> {
        acc
    }
}

#[test]
fn reactive_transduce_collects_ok_items() {
    let result = reactive_transduce(CollectReactive, vec![Ok(1), Ok(2), Ok(3)]);
    assert_eq!(result, vec![1, 2, 3]);
}

#[test]
fn reactive_transduce_stops_on_error() {
    let result = reactive_transduce(CollectReactive, vec![Ok(1), Err("boom".to_string()), Ok(3)]);
    assert_eq!(result, vec![1]);
}

#[test]
fn reaction_is_terminal_on_error_and_done() {
    let r: Reaction<i32, &str> = Reaction::Error(0, "e");
    assert!(r.is_terminal());
    let r2: Reaction<i32, &str> = Reaction::Done(0);
    assert!(r2.is_terminal());
    let r3: Reaction<i32, &str> = Reaction::Continue(0);
    assert!(!r3.is_terminal());
}

// ---- Driver tests ----

use xform::driver::{Driver, IterDriver};

#[test]
fn iter_driver_run() {
    let driver = IterDriver(vec![1i32, 2, 3, 4, 5]);
    let result = driver.run(Filter(|x: &i32| x % 2 == 0).apply(VecSink::new()));
    assert_eq!(result, vec![2, 4]);
}

#[cfg(feature = "channel")]
#[test]
fn channel_driver_run() {
    use xform::driver::ChannelDriver;
    let (tx, rx) = std::sync::mpsc::channel();
    tx.send(1i32).unwrap();
    tx.send(2).unwrap();
    tx.send(3).unwrap();
    drop(tx);
    let driver = ChannelDriver::new(rx);
    let result = driver.run(VecSink::new());
    assert_eq!(result, vec![1, 2, 3]);
}

#[cfg(feature = "async")]
#[tokio::test]
async fn tokio_channel_driver_run() {
    use xform::driver::TokioChannelDriver;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tx.send(1i32).unwrap();
    tx.send(2).unwrap();
    tx.send(3).unwrap();
    drop(tx);
    let driver = TokioChannelDriver::new(rx);
    let result = driver.run(VecSink::new()).await;
    assert_eq!(result, vec![1, 2, 3]);
}

// ---- Decorator tests ----

struct AlwaysSucceedNode;
impl Node<i32> for AlwaysSucceedNode {
    type State = ();
    fn init(&self) {}
    fn step(&mut self, s: (), _: i32) -> Outcome<()> {
        Outcome::Success(s)
    }
}

struct AlwaysFailNode;
impl Node<i32> for AlwaysFailNode {
    type State = ();
    fn init(&self) {}
    fn step(&mut self, s: (), _: i32) -> Outcome<()> {
        Outcome::Failure(s)
    }
}

struct ImmediateSuccessCounter;
impl Node<i32> for ImmediateSuccessCounter {
    type State = u32;
    fn init(&self) -> u32 {
        0
    }
    fn step(&mut self, s: u32, _: i32) -> Outcome<u32> {
        Outcome::Success(s + 1)
    }
}

#[test]
fn inverter_flips_success_to_failure() {
    let mut inv = Inverter::new(AlwaysSucceedNode);
    assert!(inv.step((), 0).is_failure());
}

#[test]
fn inverter_flips_failure_to_success() {
    let mut inv = Inverter::new(AlwaysFailNode);
    assert!(inv.step((), 0).is_success());
}

#[test]
fn repeat_running_until_max_then_success() {
    let mut rep = Repeat::new(ImmediateSuccessCounter, Some(3));
    let s0 = rep.init();
    let s1 = rep.step(s0, 0);
    assert!(s1.is_running(), "tick 1 should be Running");
    let s2 = rep.step(s1.take_state(), 0);
    assert!(s2.is_running(), "tick 2 should be Running");
    let s3 = rep.step(s2.take_state(), 0);
    assert!(s3.is_success(), "tick 3 should be Success");
}

#[test]
fn repeat_infinite_never_succeeds() {
    let mut rep = Repeat::new(ImmediateSuccessCounter, None);
    for _ in 0..10 {
        let s = rep.step(rep.init(), 0);
        assert!(s.is_running());
    }
}

#[test]
fn node_map_state_adapts_parallel_into_sequence() {
    let parallel = Parallel::new(
        vec![
            Box::new(AlwaysSucceedNode) as Box<dyn xform::DynNode<i32, ()>>,
            Box::new(AlwaysSucceedNode),
        ],
        ParallelPolicy::RequireAll,
    );
    // Parallel<i32, ()>::State = Vec<()>
    // Adapt to State = () for use in Sequence<i32, ()>
    let mut adapted = NodeMapState::new(
        parallel,
        |_s: ()| vec![(), ()], // () -> Vec<()>
        |_v: Vec<()>| (),      // Vec<()> -> ()
    );
    let out = adapted.step((), 5);
    assert!(out.is_success());
}

// ---- Interruption tests ----

struct InterruptOnSecondTick {
    ticked: bool,
}

impl Node<i32> for InterruptOnSecondTick {
    type State = ();
    fn init(&self) {}
    fn step(&mut self, s: (), _: i32) -> Outcome<()> {
        if self.ticked {
            Outcome::Interrupted(s)
        } else {
            self.ticked = true;
            Outcome::Running(s)
        }
    }
}

#[test]
fn sequence_propagates_interrupted() {
    let mut seq: Sequence<i32, ()> =
        Sequence::new(vec![Box::new(InterruptOnSecondTick { ticked: false })]);
    let s1 = seq.step((), 0);
    assert!(s1.is_running());
    let s2 = seq.step((), 0);
    assert!(s2.is_interrupted());
}

#[test]
fn selector_propagates_interrupted() {
    let mut sel: Selector<i32, ()> =
        Selector::new(vec![Box::new(InterruptOnSecondTick { ticked: false })]);
    let s1 = sel.step((), 0);
    assert!(s1.is_running());
    let s2 = sel.step((), 0);
    assert!(s2.is_interrupted());
}

#[test]
fn parallel_propagates_interrupted() {
    let mut par: Parallel<i32, ()> = Parallel::new(
        vec![
            Box::new(InterruptOnSecondTick { ticked: false }),
            Box::new(AlwaysSucceedNode),
        ],
        ParallelPolicy::RequireAll,
    );
    let s0 = par.init();
    let s1 = par.step(s0, 0); // first child Running, second Success -> Running
    assert!(s1.is_running());
    let s2 = par.step(s1.take_state(), 0); // first child Interrupted
    assert!(s2.is_interrupted());
}

#[test]
fn inverter_passes_interrupted_through() {
    let mut inv = Inverter::new(InterruptOnSecondTick { ticked: false });
    inv.step((), 0); // tick 1: Running
    let s2 = inv.step((), 0); // tick 2: Interrupted (not flipped)
    assert!(s2.is_interrupted());
}

// ---- BoundedChannelDriver tests ----

#[cfg(feature = "channel")]
#[test]
fn bounded_driver_collects_all_items() {
    use xform::driver::{BoundedChannelDriver, Driver};

    let (tx, driver) = BoundedChannelDriver::channel(2);
    let t = std::thread::spawn(move || {
        for i in 0..4i32 {
            tx.send(i).unwrap();
        }
    });
    let result = driver.run(VecSink::new());
    t.join().unwrap();
    assert_eq!(result, vec![0, 1, 2, 3]);
}

// ---- CancellationToken tests ----

#[test]
fn cancellation_token_stops_iter_driver() {
    use xform::driver::{CancellationToken, DriverExt, IterDriver};

    let (token, handle) = CancellationToken::new();
    // Cancel after 3 items via a wrapper that cancels mid-run
    struct CancelAfter3 {
        count: usize,
        handle: xform::driver::CancellationHandle,
    }
    impl Reducer<i32> for CancelAfter3 {
        type Result = Vec<i32>;
        fn init(&self) -> Vec<i32> {
            vec![]
        }
        fn step(&mut self, mut acc: Vec<i32>, x: i32) -> Step<Vec<i32>> {
            acc.push(x);
            self.count += 1;
            if self.count == 3 {
                self.handle.cancel();
            }
            Step::Continue(acc)
        }
        fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
            acc
        }
    }

    let driver = IterDriver(vec![1, 2, 3, 4, 5, 6]);
    let result = driver.run_cancellable(CancelAfter3 { count: 0, handle }, &token);
    // stops after cancel check on next step (item 4 triggers Done)
    assert!(result.len() <= 4);
    assert!(result.contains(&1));
}

#[test]
fn cancellation_handle_cancel_before_run_stops_immediately() {
    use xform::driver::{CancellationToken, DriverExt, IterDriver};

    let (token, handle) = CancellationToken::new();
    handle.cancel(); // cancel before run
    let driver = IterDriver(vec![1, 2, 3]);
    let result = driver.run_cancellable(VecSink::new(), &token);
    assert!(result.is_empty());
}

// ---- MulticastDriver tests ----

#[derive(Clone)]
struct SumReducer;
impl Reducer<i32> for SumReducer {
    type Result = i32;
    fn init(&self) -> i32 {
        0
    }
    fn step(&mut self, acc: i32, x: i32) -> Step<i32> {
        Step::Continue(acc + x)
    }
    fn complete(&mut self, acc: i32) -> i32 {
        acc
    }
}

#[test]
fn multicast_driver_fans_out_to_n_reducers() {
    use xform::driver::MulticastDriver;
    let driver = MulticastDriver::new(vec![1, 2, 3, 4]);
    let results = driver.run_all(SumReducer, 3);
    assert_eq!(results, vec![10, 10, 10]);
}

#[test]
fn multicast_driver_single_reducer() {
    use xform::driver::MulticastDriver;
    let driver = MulticastDriver::new(vec![1, 2, 3]);
    let results = driver.run_all(SumReducer, 1);
    assert_eq!(results, vec![6]);
}

// ---- AsyncNode tests ----

#[cfg(feature = "async-nodes")]
mod async_node_tests {
    use xform::Outcome;
    use xform::async_node::AsyncNode;

    struct Counter;

    impl AsyncNode<u32> for Counter {
        type State = u32;
        async fn init(&self) -> u32 {
            0
        }
        async fn step(&mut self, state: u32, input: u32) -> Outcome<u32> {
            let next = state + input;
            if next >= 10 {
                Outcome::Success(next)
            } else {
                Outcome::Running(next)
            }
        }
    }

    #[tokio::test]
    async fn async_node_accumulates_until_threshold() {
        let mut node = Counter;
        let s0 = node.init().await;
        let r1 = node.step(s0, 3).await;
        assert!(matches!(r1, Outcome::Running(3)));
        let r2 = node.step(3, 4).await;
        assert!(matches!(r2, Outcome::Running(7)));
        let r3 = node.step(7, 5).await;
        assert!(matches!(r3, Outcome::Success(12)));
    }

    // ---- DynAsyncNode tests ----

    #[tokio::test]
    async fn dyn_async_node_via_box() {
        use xform::async_node::DynAsyncNode;

        struct Doubler;
        impl AsyncNode<i32> for Doubler {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, input: i32) -> Outcome<i32> {
                Outcome::Success(state + input * 2)
            }
        }

        let mut node: Box<dyn DynAsyncNode<i32, i32>> = Box::new(Doubler);
        let s = node.dyn_async_init().await;
        let outcome = node.dyn_async_step(s, 3).await;
        assert!(matches!(outcome, Outcome::Success(6)));
    }

    // ---- AsyncSequence tests ----

    #[tokio::test]
    async fn async_sequence_succeeds_when_all_children_succeed() {
        use xform::async_composite::AsyncSequence;

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut seq =
            AsyncSequence::<(), i32>::new(vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)]);
        let s = seq.init().await;
        let outcome = seq.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(2)));
    }

    #[tokio::test]
    async fn async_sequence_fails_on_first_failure() {
        use xform::async_composite::AsyncSequence;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut seq =
            AsyncSequence::<(), i32>::new(vec![Box::new(AlwaysFail), Box::new(AlwaysSucceed)]);
        let s = seq.init().await;
        let outcome = seq.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Failure(_)));
    }

    // ---- AsyncSelector tests ----

    #[tokio::test]
    async fn async_selector_succeeds_on_first_success() {
        use xform::async_composite::AsyncSelector;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 10)
            }
        }

        let mut sel =
            AsyncSelector::<(), i32>::new(vec![Box::new(AlwaysFail), Box::new(AlwaysSucceed)]);
        let s = sel.init().await;
        let outcome = sel.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(10)));
    }

    #[tokio::test]
    async fn async_selector_fails_when_all_children_fail() {
        use xform::async_composite::AsyncSelector;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        let mut sel =
            AsyncSelector::<(), i32>::new(vec![Box::new(AlwaysFail), Box::new(AlwaysFail)]);
        let s = sel.init().await;
        let outcome = sel.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Failure(_)));
    }

    // ---- AsyncParallel tests ----

    #[tokio::test]
    async fn async_parallel_require_all_succeeds_when_all_succeed() {
        use xform::ParallelPolicy;
        use xform::async_composite::AsyncParallel;

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = AsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireAll,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(_)));
        if let Outcome::Success(states) = outcome {
            assert_eq!(states, vec![1, 1]);
        }
    }

    #[tokio::test]
    async fn async_parallel_require_all_fails_on_any_failure() {
        use xform::ParallelPolicy;
        use xform::async_composite::AsyncParallel;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = AsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysFail)],
            ParallelPolicy::RequireAll,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Failure(_)));
    }

    #[tokio::test]
    async fn async_parallel_require_one_succeeds_on_first_success() {
        use xform::ParallelPolicy;
        use xform::async_composite::AsyncParallel;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = AsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysFail), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireOne,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(_)));
    }

    // ---- ConcurrentAsyncParallel tests ----

    #[tokio::test]
    async fn concurrent_parallel_require_all_succeeds_when_all_succeed() {
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = ConcurrentAsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireAll,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(_)));
        if let Outcome::Success(states) = outcome {
            assert_eq!(states, vec![1, 1]);
        }
    }

    #[tokio::test]
    async fn concurrent_parallel_require_all_fails_on_any_failure() {
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = ConcurrentAsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysFail)],
            ParallelPolicy::RequireAll,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Failure(_)));
    }

    #[tokio::test]
    async fn concurrent_parallel_require_one_succeeds_on_first_success() {
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = ConcurrentAsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysFail), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireOne,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(_)));
    }

    #[tokio::test]
    async fn concurrent_parallel_require_n_succeeds_when_enough_succeed() {
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = ConcurrentAsyncParallel::<(), i32>::new(
            vec![
                Box::new(AlwaysSucceed),
                Box::new(AlwaysSucceed),
                Box::new(AlwaysFail),
            ],
            ParallelPolicy::RequireN(2),
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(_)));
    }

    #[tokio::test]
    async fn concurrent_parallel_all_children_dispatched_per_step() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        let counter = Arc::new(AtomicUsize::new(0));

        struct CountStep {
            counter: Arc<AtomicUsize>,
        }
        impl AsyncNode<()> for CountStep {
            type State = ();
            async fn init(&self) {}
            async fn step(&mut self, _: (), _: ()) -> Outcome<()> {
                self.counter.fetch_add(1, Ordering::SeqCst);
                Outcome::Success(())
            }
        }

        let c1 = counter.clone();
        let c2 = counter.clone();
        let mut par = ConcurrentAsyncParallel::<(), ()>::new(
            vec![
                Box::new(CountStep { counter: c1 }),
                Box::new(CountStep { counter: c2 }),
            ],
            ParallelPolicy::RequireAll,
        );
        let s = par.init().await;
        par.step(s, ()).await;
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn async_parallel_require_n_handles_k_gt_n_and_zero() {
        use xform::ParallelPolicy;
        use xform::async_composite::{AsyncParallel, ConcurrentAsyncParallel};

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = ();
            async fn init(&self) {}
            async fn step(&mut self, (): (), (): ()) -> Outcome<()> {
                Outcome::Success(())
            }
        }

        let mut par_fail = AsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireN(5),
        );
        let s = par_fail.init().await;
        assert!(par_fail.step(s, ()).await.is_failure());

        let mut par_zero = AsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireN(0),
        );
        let s = par_zero.init().await;
        assert!(par_zero.step(s, ()).await.is_success());

        let mut cpar_fail = ConcurrentAsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireN(5),
        );
        let s = cpar_fail.init().await;
        assert!(cpar_fail.step(s, ()).await.is_failure());

        let mut cpar_zero = ConcurrentAsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireN(0),
        );
        let s = cpar_zero.init().await;
        assert!(cpar_zero.step(s, ()).await.is_success());
    }

    #[tokio::test]
    #[should_panic(expected = "AsyncParallel::step")]
    async fn async_parallel_panics_on_state_length_mismatch() {
        use xform::ParallelPolicy;
        use xform::async_composite::AsyncParallel;

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = ();
            async fn init(&self) {}
            async fn step(&mut self, (): (), (): ()) -> Outcome<()> {
                Outcome::Success(())
            }
        }

        let mut par = AsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireAll,
        );
        let _ = par.step(vec![()], ()).await;
    }

    #[tokio::test]
    #[should_panic(expected = "ConcurrentAsyncParallel::step")]
    async fn concurrent_async_parallel_panics_on_state_length_mismatch() {
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = ();
            async fn init(&self) {}
            async fn step(&mut self, (): (), (): ()) -> Outcome<()> {
                Outcome::Success(())
            }
        }

        let mut par = ConcurrentAsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireAll,
        );
        let _ = par.step(vec![()], ()).await;
    }

    #[tokio::test]
    async fn async_sequence_and_selector_reset_children_on_interrupted() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use xform::async_composite::{AsyncSelector, AsyncSequence};

        struct TrackedChild {
            outcome_mode: u8, // 0 = succeed, 1 = fail, 2 = interrupt
            resets: Arc<AtomicUsize>,
            interrupts: Arc<AtomicUsize>,
            steps: Arc<AtomicUsize>,
        }

        impl AsyncNode<()> for TrackedChild {
            type State = ();
            async fn init(&self) {}
            async fn step(&mut self, (): (), (): ()) -> Outcome<()> {
                self.steps.fetch_add(1, Ordering::SeqCst);
                match self.outcome_mode {
                    0 => Outcome::Success(()),
                    1 => Outcome::Failure(()),
                    _ => Outcome::Interrupted(()),
                }
            }
            async fn reset(&mut self) {
                self.resets.fetch_add(1, Ordering::SeqCst);
            }
            async fn interrupt(&mut self) {
                self.interrupts.fetch_add(1, Ordering::SeqCst);
            }
        }

        // AsyncSequence: child 0 succeeds, child 1 interrupts -> both reset, current resets to 0.
        let r0 = Arc::new(AtomicUsize::new(0));
        let i0 = Arc::new(AtomicUsize::new(0));
        let s0 = Arc::new(AtomicUsize::new(0));
        let r1 = Arc::new(AtomicUsize::new(0));
        let i1 = Arc::new(AtomicUsize::new(0));
        let s1 = Arc::new(AtomicUsize::new(0));

        let mut seq = AsyncSequence::<(), ()>::new(vec![
            Box::new(TrackedChild {
                outcome_mode: 0,
                resets: Arc::clone(&r0),
                interrupts: Arc::clone(&i0),
                steps: Arc::clone(&s0),
            }),
            Box::new(TrackedChild {
                outcome_mode: 2,
                resets: Arc::clone(&r1),
                interrupts: Arc::clone(&i1),
                steps: Arc::clone(&s1),
            }),
        ]);

        assert!(seq.step((), ()).await.is_interrupted());
        assert_eq!(r0.load(Ordering::SeqCst), 1);
        assert_eq!(r1.load(Ordering::SeqCst), 1);
        assert_eq!(i0.load(Ordering::SeqCst), 0);
        assert_eq!(i1.load(Ordering::SeqCst), 0);
        // Next step starts from child 0 again (current == 0).
        assert!(seq.step((), ()).await.is_interrupted());
        assert_eq!(s0.load(Ordering::SeqCst), 2);

        // AsyncSelector: child 0 fails, child 1 interrupts -> both reset, current resets to 0.
        let sr0 = Arc::new(AtomicUsize::new(0));
        let si0 = Arc::new(AtomicUsize::new(0));
        let ss0 = Arc::new(AtomicUsize::new(0));
        let sr1 = Arc::new(AtomicUsize::new(0));
        let si1 = Arc::new(AtomicUsize::new(0));
        let ss1 = Arc::new(AtomicUsize::new(0));

        let mut sel = AsyncSelector::<(), ()>::new(vec![
            Box::new(TrackedChild {
                outcome_mode: 1,
                resets: Arc::clone(&sr0),
                interrupts: Arc::clone(&si0),
                steps: Arc::clone(&ss0),
            }),
            Box::new(TrackedChild {
                outcome_mode: 2,
                resets: Arc::clone(&sr1),
                interrupts: Arc::clone(&si1),
                steps: Arc::clone(&ss1),
            }),
        ]);

        assert!(sel.step((), ()).await.is_interrupted());
        assert_eq!(sr0.load(Ordering::SeqCst), 1);
        assert_eq!(sr1.load(Ordering::SeqCst), 1);
        assert_eq!(si0.load(Ordering::SeqCst), 0);
        assert_eq!(si1.load(Ordering::SeqCst), 0);
        assert!(sel.step((), ()).await.is_interrupted());
        assert_eq!(ss0.load(Ordering::SeqCst), 2);
    }
}

// ---- BatchDriver tests ----

#[test]
fn batch_driver_completes_per_batch() {
    use xform::driver::BatchDriver;
    let driver = BatchDriver::new(vec![1, 2, 3, 4, 5, 6], 2);
    let batches = driver.run_batched(VecSink::new());
    assert_eq!(batches, vec![vec![1, 2], vec![3, 4], vec![5, 6]]);
}

#[test]
fn batch_driver_partial_final_batch() {
    use xform::driver::BatchDriver;
    let driver = BatchDriver::new(vec![1, 2, 3, 4, 5], 2);
    let batches = driver.run_batched(VecSink::new());
    assert_eq!(batches, vec![vec![1, 2], vec![3, 4], vec![5]]);
}

#[test]
fn batch_driver_step_done_stops_early() {
    use xform::driver::BatchDriver;
    let driver = BatchDriver::new(vec![1, 2, 3, 4, 5, 6], 2);
    // Take(3) counter persists across batch boundaries: items 1+2 complete batch 1,
    // item 3 triggers Step::Done mid batch 2 → two batches total
    let batches = driver.run_batched(Take(3).apply(VecSink::new()));
    assert_eq!(batches, vec![vec![1, 2], vec![3]]);
}

// ---- ZipReducer tests ----

#[test]
fn zip_reducer_fans_to_two_independent_chains() {
    use xform::{
        ZipReducer,
        reducer::{Reducer, Step, transduce},
    };

    struct SumR;
    impl Reducer<i32> for SumR {
        type Result = i32;
        fn init(&self) -> i32 {
            0
        }
        fn step(&mut self, acc: i32, x: i32) -> Step<i32> {
            Step::Continue(acc + x)
        }
        fn complete(&mut self, acc: i32) -> i32 {
            acc
        }
    }

    struct CountR;
    impl Reducer<i32> for CountR {
        type Result = usize;
        fn init(&self) -> usize {
            0
        }
        fn step(&mut self, acc: usize, _: i32) -> Step<usize> {
            Step::Continue(acc + 1)
        }
        fn complete(&mut self, acc: usize) -> usize {
            acc
        }
    }

    let (sum, count) = transduce(
        ZipReducer {
            r1: SumR,
            r2: CountR,
        },
        vec![1, 2, 3, 4],
    );
    assert_eq!(sum, 10);
    assert_eq!(count, 4);
}

#[test]
fn zip_reducer_stops_on_first_done() {
    use xform::{
        ZipReducer,
        reducer::{Reducer, Step, transduce},
    };

    struct TakeTwo {
        seen: usize,
    }
    impl Reducer<i32> for TakeTwo {
        type Result = Vec<i32>;
        fn init(&self) -> Vec<i32> {
            vec![]
        }
        fn step(&mut self, mut acc: Vec<i32>, x: i32) -> Step<Vec<i32>> {
            acc.push(x);
            self.seen += 1;
            if self.seen >= 2 {
                Step::Done(acc)
            } else {
                Step::Continue(acc)
            }
        }
        fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
            acc
        }
    }

    struct CollectR;
    impl Reducer<i32> for CollectR {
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

    let (limited, all) = transduce(
        ZipReducer {
            r1: TakeTwo { seen: 0 },
            r2: CollectR,
        },
        vec![1, 2, 3, 4, 5],
    );
    assert_eq!(limited, vec![1, 2]);
    assert_eq!(all, vec![1, 2]);
}

#[cfg(test)]
mod scheduler_tests {
    use xform::{SimpleScheduler, UnitResult, YieldToken};

    #[test]
    fn yield_token_not_ready_before_resume() {
        let (token, _handle) = YieldToken::new();
        assert!(!token.is_ready());
    }

    #[test]
    fn yield_token_ready_after_resume() {
        let (token, handle) = YieldToken::new();
        handle.resume();
        assert!(token.is_ready());
    }

    #[test]
    fn cloned_token_sees_resume() {
        let (token, handle) = YieldToken::new();
        let token2 = token.clone();
        handle.resume();
        assert!(token.is_ready());
        assert!(token2.is_ready());
    }

    #[test]
    fn scheduler_does_not_run_not_ready_item() {
        let mut sched: SimpleScheduler<i32, i32> = SimpleScheduler::new();
        let (token, _handle) = YieldToken::new();
        sched.enqueue(42, token, UnitResult::Silent);
        let results = sched.tick();
        assert!(results.is_empty());
        assert!(!sched.is_empty());
    }

    #[test]
    fn scheduler_runs_ready_item_to_completion() {
        let mut sched: SimpleScheduler<i32, i32> = SimpleScheduler::new();
        let (token, handle) = YieldToken::new();
        handle.resume();
        sched.enqueue(10, token, |s| UnitResult::Silent(s + 1));
        let results = sched.tick();
        assert_eq!(results.len(), 1);
        assert!(sched.is_empty());
        assert!(matches!(results[0], UnitResult::Silent(11)));
    }

    #[test]
    fn scheduler_re_enqueues_yielding_item() {
        let mut sched: SimpleScheduler<i32, i32> = SimpleScheduler::new();
        let (token, handle) = YieldToken::new();
        handle.resume();
        sched.enqueue(0, token, |_s| {
            let (new_token, _new_handle) = YieldToken::new();
            UnitResult::Yield(1, new_token)
        });
        let results = sched.tick();
        assert!(results.is_empty(), "item yielded again — not in results");
        assert!(!sched.is_empty(), "yielded item re-enqueued");
    }
}

// ---- Phase 0 tests (F2, F3, F4, F5, F6) ----

#[test]
fn parallel_require_n_handles_k_gt_n_and_zero() {
    let mut par_fail: Parallel<i32, i32> = Parallel::new(
        vec![Box::new(AddToState(1)), Box::new(AddToState(2))],
        ParallelPolicy::RequireN(5),
    );
    let s = par_fail.init();
    assert!(par_fail.step(s, 0).is_failure());

    let mut par_zero: Parallel<i32, i32> =
        Parallel::new(vec![Box::new(AlwaysFail)], ParallelPolicy::RequireN(0));
    let s = par_zero.init();
    assert!(par_zero.step(s, 0).is_success());
}

#[test]
#[should_panic(expected = "Parallel::step")]
fn parallel_panics_on_state_length_mismatch() {
    let mut par: Parallel<i32, i32> = Parallel::new(
        vec![Box::new(AddToState(1)), Box::new(AddToState(2))],
        ParallelPolicy::RequireAll,
    );
    let _ = par.step(vec![0], 0);
}

#[test]
fn transducer_then_chains_three_plus_left_to_right() {
    use xform::{TransducerExt, compose};

    // Order matters: filter evens -> double -> add 1 -> take 2 -> format as string.
    // Input:  [1, 2, 3, 4, 5, 6]
    // Filter: [2, 4, 6]
    // Map*2:  [4, 8, 12]
    // Map+1:  [5, 9, 13]
    // Take 2: [5, 9]
    // Map str: ["5", "9"]
    let pipeline = Filter(|x: &i32| x % 2 == 0)
        .then(Map(|x: i32| x * 2))
        .then(Map(|x: i32| x + 1))
        .then(Take(2))
        .then(Map(|x: i32| x.to_string()));

    let result = transduce(pipeline.apply(VecSink::new()), [1, 2, 3, 4, 5, 6]);
    assert_eq!(result, vec!["5".to_string(), "9".to_string()]);

    // Verify standalone compose() has the same left-to-right order.
    let composed = compose(Map(|x: i32| x + 1), Map(|x: i32| x * 10));
    let result = transduce(composed.apply(VecSink::new()), [1, 2, 3]);
    assert_eq!(result, vec![20, 30, 40]);
}

#[test]
fn transducers_accept_stateful_fn_mut_closures() {
    let mut map_calls = 0usize;
    let mapped = transduce(
        Map(|x: i32| {
            map_calls += 1;
            x + i32::try_from(map_calls).unwrap()
        })
        .apply(VecSink::new()),
        [10, 20, 30],
    );
    assert_eq!(mapped, vec![11, 22, 33]);
    assert_eq!(map_calls, 3);

    let mut filter_calls = 0usize;
    let filtered = transduce(
        Filter(|_: &i32| {
            filter_calls += 1;
            filter_calls % 2 == 1
        })
        .apply(VecSink::new()),
        [10, 20, 30, 40],
    );
    assert_eq!(filtered, vec![10, 30]);

    let mut scan_calls = 0i32;
    let scanned = transduce(
        Scan {
            init: 0i32,
            f: |acc, x: i32| {
                scan_calls += 1;
                acc + x + scan_calls
            },
        }
        .apply(VecSink::new()),
        [1, 1, 1],
    );
    assert_eq!(scanned, vec![2, 5, 9]);

    let mut tw_calls = 0usize;
    let taken = transduce(
        TakeWhile(|_: &i32| {
            tw_calls += 1;
            tw_calls <= 2
        })
        .apply(VecSink::new()),
        [10, 20, 30, 40],
    );
    assert_eq!(taken, vec![10, 20]);

    let mut fm_calls = 0i32;
    let expanded = transduce(
        FlatMap(|x: i32| {
            fm_calls += 1;
            [x, fm_calls]
        })
        .apply(VecSink::new()),
        [10, 20],
    );
    assert_eq!(expanded, vec![10, 1, 20, 2]);
}

#[test]
fn unit_result_custom_error_map_err_and_or_else_err() {
    use std::convert::Infallible;

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct ErrA(u32);
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct ErrB(&'static str);

    let failed: UnitResult<i32, i32, ErrA> = UnitResult::Fail(7, ErrA(404));

    // Error-preserving or_else infers ErrA without type annotation on the result.
    let recovered_same = failed.clone().or_else(|s, _| UnitResult::Emit(s + 1, 99));
    assert_eq!(recovered_same, UnitResult::Emit(8, 99));

    // map_err transforms Fail(s, ErrA) -> Fail(s, ErrB) and preserves non-Fail variants.
    let mapped_err: UnitResult<i32, i32, ErrB> = failed.clone().map_err(|_| ErrB("not found"));
    assert_eq!(mapped_err, UnitResult::Fail(7, ErrB("not found")));

    let emitted: UnitResult<i32, i32, ErrA> = UnitResult::Emit(3, 42);
    assert_eq!(
        emitted.clone().map_err(|_| ErrB("unused")),
        UnitResult::Emit(3, 42)
    );

    // or_else_err converts error type E -> E2 (including Infallible).
    let recovered_infallible: UnitResult<i32, i32, Infallible> = failed
        .clone()
        .or_else_err(|s, e| UnitResult::Emit(s + 1, i32::try_from(e.0).unwrap()));
    assert_eq!(recovered_infallible, UnitResult::Emit(8, 404));

    let converted_fail: UnitResult<i32, i32, ErrB> = failed.or_else_err(|s, e| {
        if e.0 == 500 {
            UnitResult::Emit(s, 0)
        } else {
            UnitResult::Fail(s, ErrB("client error"))
        }
    });
    assert_eq!(converted_fail, UnitResult::Fail(7, ErrB("client error")));

    let untouched: UnitResult<i32, i32, ErrB> =
        emitted.or_else_err(|s, _| UnitResult::Fail(s, ErrB("x")));
    assert_eq!(untouched, UnitResult::Emit(3, 42));
}

#[test]
fn state_polymorphic_leaf_nodes_work_in_typed_composites() {
    use xform::{
        Action, AlwaysFail as LeafFail, AlwaysSucceed as LeafSucceed, Condition, Wait, action,
        condition,
    };

    #[derive(Debug, Default, Clone, PartialEq, Eq)]
    struct RobotState {
        log: Vec<&'static str>,
        energy: i32,
    }

    // Sequence<i32, RobotState> directly embeds Condition, Wait, Action, AlwaysSucceed without NodeMapState.
    let mut seq: Sequence<i32, RobotState> = Sequence::new(vec![
        Box::new(condition(|x: &i32| *x > 0)),
        Box::new(Wait::new(2)),
        Box::new(action(|mut s: RobotState, x: i32| {
            s.energy += x;
            s.log.push("acted");
            Outcome::Success(s)
        })),
        Box::new(LeafSucceed::new()),
    ]);

    // Tick 1: condition passes, Wait returns Running (1/2)
    let r1 = seq.step(RobotState::default(), 10);
    assert!(r1.is_running());
    // Tick 2: Wait returns Running (2/2)
    let r2 = seq.step(r1.take_state(), 10);
    assert!(r2.is_running());
    // Tick 3: Wait succeeds, Action runs, AlwaysSucceed runs -> Success
    let r3 = seq.step(r2.take_state(), 10);
    assert_eq!(
        r3,
        Outcome::Success(RobotState {
            log: vec!["acted"],
            energy: 10,
        })
    );

    // Wait resets after completion and on explicit reset().
    let mut wait: Wait<i32> = Wait::new(2);
    assert_eq!(wait.step(0, ()), Outcome::Running(0));
    wait.reset();
    assert_eq!(wait.step(0, ()), Outcome::Running(0));
    assert_eq!(wait.step(0, ()), Outcome::Running(0));
    assert_eq!(wait.step(0, ()), Outcome::Success(0));
    // Re-armed after completion:
    assert_eq!(wait.step(0, ()), Outcome::Running(0));

    // Wait::new(0) succeeds immediately.
    let mut wait0: Wait = Wait::new(0);
    assert_eq!(wait0.step((), ()), Outcome::Success(()));

    // AlwaysFail & Condition with default S = () and stateful Action.
    let mut sel: Selector<i32, i32> = Selector::new(vec![
        Box::new(LeafFail::new()),
        Box::new(Condition::new(|x: &i32| *x == 99)),
        Box::new(Action::new(|s: i32, x: i32| Outcome::Success(s + x))),
    ]);
    assert_eq!(sel.step(1, 5), Outcome::Success(6));
}

// ---- Phase 1 tests: Core BTs, Bridges & Built-in Sinks ----

mod phase1_tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use xform::reactive::{Reaction, ReactiveStep, reactive_transduce};
    use xform::{
        AlwaysFail, AlwaysSucceed, BtDrivePolicy, BtReactive, BtReducer, Collect, Condition, Count,
        Filter, First, Fold, ForEach, ForceFailure, ForceSuccess, Guard, IfThenElse, Last, Map,
        Node, Outcome, ReactiveSelector, ReactiveSequence, Reducer, Repeat, RepeatUntil,
        RepeatWhile, Retry, Sequence, Step, Transducer, TransducerExt, UnitError, UnitResult,
        UnitStep, Wait, YieldToken, action, condition, transduce,
    };

    /// Test helper tracking ticks, interrupts, and resets on a multi-tick task.
    struct TrackedTask {
        ticks_needed: usize,
        elapsed: usize,
        fail_on_complete: bool,
        interrupts: Rc<Cell<usize>>,
        resets: Rc<Cell<usize>>,
        ticks: Rc<Cell<usize>>,
    }

    impl TrackedTask {
        fn new(
            ticks_needed: usize,
            interrupts: Rc<Cell<usize>>,
            resets: Rc<Cell<usize>>,
            ticks: Rc<Cell<usize>>,
        ) -> Self {
            Self {
                ticks_needed,
                elapsed: 0,
                fail_on_complete: false,
                interrupts,
                resets,
                ticks,
            }
        }
    }

    impl Node<i32> for TrackedTask {
        type State = i32;

        fn init(&self) -> i32 {
            0
        }

        fn step(&mut self, state: i32, input: i32) -> Outcome<i32> {
            self.ticks.set(self.ticks.get() + 1);
            self.elapsed += 1;
            if self.elapsed < self.ticks_needed {
                Outcome::Running(state + input)
            } else {
                self.elapsed = 0;
                if self.fail_on_complete {
                    Outcome::Failure(state + input)
                } else {
                    Outcome::Success(state + input)
                }
            }
        }

        fn reset(&mut self) {
            self.elapsed = 0;
            self.resets.set(self.resets.get() + 1);
        }

        fn interrupt(&mut self) {
            self.interrupts.set(self.interrupts.get() + 1);
        }
    }

    struct InterruptOnce {
        done: bool,
    }

    impl Node<i32> for InterruptOnce {
        type State = i32;

        fn init(&self) -> i32 {
            0
        }

        fn step(&mut self, state: i32, _input: i32) -> Outcome<i32> {
            if self.done {
                Outcome::Interrupted(state)
            } else {
                self.done = true;
                Outcome::Running(state)
            }
        }

        fn reset(&mut self) {
            self.done = false;
        }
    }

    // ---- Task 1: ForceSuccess / ForceFailure ----

    #[test]
    fn force_success_and_force_failure_preserve_running_and_interrupted() {
        let mut fs_fail = ForceSuccess::new(AlwaysFail::<i32>::new());
        assert_eq!(fs_fail.step(7, 0), Outcome::Success(7));

        let mut fs_ok = ForceSuccess::new(AlwaysSucceed::<i32>::new());
        assert_eq!(fs_ok.step(7, 0), Outcome::Success(7));

        let mut fs_int = ForceSuccess::new(InterruptOnce { done: false });
        assert_eq!(fs_int.step(1, 0), Outcome::Running(1));
        assert_eq!(fs_int.step(1, 0), Outcome::Interrupted(1));

        let mut ff_ok = ForceFailure::new(AlwaysSucceed::<i32>::new());
        assert_eq!(ff_ok.step(9, 0), Outcome::Failure(9));

        let mut ff_fail = ForceFailure::new(AlwaysFail::<i32>::new());
        assert_eq!(ff_fail.step(9, 0), Outcome::Failure(9));

        let mut ff_int = ForceFailure::new(InterruptOnce { done: false });
        assert_eq!(ff_int.step(2, 0), Outcome::Running(2));
        assert_eq!(ff_int.step(2, 0), Outcome::Interrupted(2));
    }

    // ---- Task 2: ReactiveSequence & ReactiveSelector ----

    #[test]
    fn reactive_sequence_preempts_running_child_on_guard_failure() {
        let interrupts = Rc::new(Cell::new(0));
        let resets = Rc::new(Cell::new(0));
        let ticks = Rc::new(Cell::new(0));

        // Guard succeeds when input > 0; child 1 needs 3 ticks to complete.
        let mut rseq: ReactiveSequence<i32, i32> = ReactiveSequence::new(vec![
            Box::new(condition(|x: &i32| *x > 0)),
            Box::new(TrackedTask::new(
                3,
                Rc::clone(&interrupts),
                Rc::clone(&resets),
                Rc::clone(&ticks),
            )),
        ]);

        // Tick 1: guard succeeds, task returns Running (1/3)
        assert_eq!(rseq.step(0, 10), Outcome::Running(10));
        assert_eq!(ticks.get(), 1);
        assert_eq!(interrupts.get(), 0);
        assert_eq!(resets.get(), 0);

        // Tick 2: guard still succeeds, task continues Running (2/3) — NOT preempted
        assert_eq!(rseq.step(10, 10), Outcome::Running(20));
        assert_eq!(ticks.get(), 2);
        assert_eq!(interrupts.get(), 0);
        assert_eq!(resets.get(), 0);

        // Tick 3: guard fails (input <= 0) -> preempts task (interrupt + reset)
        assert_eq!(rseq.step(20, -1), Outcome::Failure(20));
        assert_eq!(ticks.get(), 2);
        assert_eq!(interrupts.get(), 1);
        assert_eq!(resets.get(), 1);

        // Tick 4..6: guard passes again -> task starts fresh from tick 0/3
        assert_eq!(rseq.step(0, 1), Outcome::Running(1));
        assert_eq!(rseq.step(1, 1), Outcome::Running(2));
        assert_eq!(rseq.step(2, 1), Outcome::Success(3));
    }

    #[test]
    fn reactive_sequence_preempts_later_running_child_when_earlier_becomes_running() {
        let interrupts = Rc::new(Cell::new(0));
        let resets = Rc::new(Cell::new(0));
        let ticks = Rc::new(Cell::new(0));

        // Child 0: Succeeds when input == 1, Running when input == 2.
        let child0 = action(|s: i32, x: i32| {
            if x == 1 {
                Outcome::Success(s)
            } else {
                Outcome::Running(s)
            }
        });

        let mut rseq: ReactiveSequence<i32, i32> = ReactiveSequence::new(vec![
            Box::new(child0),
            Box::new(TrackedTask::new(
                3,
                Rc::clone(&interrupts),
                Rc::clone(&resets),
                Rc::clone(&ticks),
            )),
        ]);

        // Tick 1: child 0 succeeds, child 1 runs (1/3)
        assert_eq!(rseq.step(0, 1), Outcome::Running(1));
        // Tick 2: child 0 returns Running -> preempts child 1
        assert_eq!(rseq.step(1, 2), Outcome::Running(1));
        assert_eq!(interrupts.get(), 1);
        assert_eq!(resets.get(), 1);
    }

    #[test]
    fn reactive_selector_preempts_lower_priority_branch_on_higher_priority_activation() {
        let interrupts = Rc::new(Cell::new(0));
        let resets = Rc::new(Cell::new(0));
        let ticks = Rc::new(Cell::new(0));

        // High-priority branch fires when input == 99; low-priority branch takes 3 ticks.
        let mut rsel: ReactiveSelector<i32, i32> = ReactiveSelector::new(vec![
            Box::new(condition(|x: &i32| *x == 99)),
            Box::new(TrackedTask::new(
                3,
                Rc::clone(&interrupts),
                Rc::clone(&resets),
                Rc::clone(&ticks),
            )),
        ]);

        // Tick 1: high priority fails -> low priority runs (1/3)
        assert_eq!(rsel.step(0, 1), Outcome::Running(1));
        assert_eq!(interrupts.get(), 0);
        assert_eq!(resets.get(), 0);

        // Tick 2: high priority succeeds -> preempts low priority
        assert_eq!(rsel.step(1, 99), Outcome::Success(1));
        assert_eq!(interrupts.get(), 1);
        assert_eq!(resets.get(), 1);

        // Tick 3: high priority returns Running -> also preempts lower priority when active
        let interrupts2 = Rc::new(Cell::new(0));
        let resets2 = Rc::new(Cell::new(0));
        let ticks2 = Rc::new(Cell::new(0));
        let mut rsel2: ReactiveSelector<i32, i32> = ReactiveSelector::new(vec![
            Box::new(action(|s: i32, x: i32| {
                if x == 50 {
                    Outcome::Running(s + 50)
                } else {
                    Outcome::Failure(s)
                }
            })),
            Box::new(TrackedTask::new(
                3,
                Rc::clone(&interrupts2),
                Rc::clone(&resets2),
                Rc::clone(&ticks2),
            )),
        ]);

        assert_eq!(rsel2.step(0, 1), Outcome::Running(1));
        assert_eq!(rsel2.step(1, 50), Outcome::Running(51));
        assert_eq!(interrupts2.get(), 1);
        assert_eq!(resets2.get(), 1);
    }

    // ---- Task 3: Repeat, Retry, RepeatWhile, RepeatUntil ----

    #[test]
    fn repeat_times_and_forever() {
        let mut rep0 = Repeat::times(AlwaysSucceed::<i32>::new(), 0);
        assert_eq!(rep0.step(5, 0), Outcome::Success(5));

        let mut rep2 = Repeat::times(action(|s: i32, x: i32| Outcome::Success(s + x)), 2);
        assert_eq!(rep2.step(0, 3), Outcome::Running(3));
        assert_eq!(rep2.step(3, 4), Outcome::Success(7));

        let mut rep_inf = Repeat::forever(action(|s: i32, x: i32| {
            if x < 0 {
                Outcome::Failure(s)
            } else {
                Outcome::Success(s + x)
            }
        }));
        assert_eq!(rep_inf.step(0, 1), Outcome::Running(1));
        assert_eq!(rep_inf.step(1, 2), Outcome::Running(3));
        assert_eq!(rep_inf.step(3, -1), Outcome::Failure(3));
    }

    #[test]
    fn retry_times_resets_inner_and_returns_running_between_attempts() {
        let resets = Rc::new(Cell::new(0));
        let interrupts = Rc::new(Cell::new(0));
        let ticks = Rc::new(Cell::new(0));

        let mut task = TrackedTask::new(
            1,
            Rc::clone(&interrupts),
            Rc::clone(&resets),
            Rc::clone(&ticks),
        );
        task.fail_on_complete = true;

        let mut retry = Retry::times(task, 3);
        // Attempt 1 fails -> reset + Running
        assert_eq!(retry.step(0, 1), Outcome::Running(1));
        assert_eq!(resets.get(), 1);
        // Attempt 2 fails -> reset + Running
        assert_eq!(retry.step(1, 1), Outcome::Running(2));
        assert_eq!(resets.get(), 2);
        // Attempt 3 fails -> exhausted -> reset + Failure
        assert_eq!(retry.step(2, 1), Outcome::Failure(3));
        assert_eq!(resets.get(), 3);

        // Retry::times(inner, 0) fails immediately.
        let mut retry0 = Retry::times(AlwaysSucceed::<i32>::new(), 0);
        assert_eq!(retry0.step(42, 0), Outcome::Failure(42));
    }

    #[test]
    fn retry_until_success_keeps_retrying_until_inner_succeeds() {
        let mut retry = Retry::until_success(action(|s: i32, x: i32| {
            if s + x >= 10 {
                Outcome::Success(s + x)
            } else {
                Outcome::Failure(s + x)
            }
        }));

        assert_eq!(retry.step(0, 4), Outcome::Running(4));
        assert_eq!(retry.step(4, 4), Outcome::Running(8));
        assert_eq!(retry.step(8, 4), Outcome::Success(12));
    }

    #[test]
    fn repeat_while_and_repeat_until_tick_per_iteration() {
        // RepeatWhile: increment state while state < 3 (condition checks state via Action).
        let cond_lt_3 = action(|s: i32, _x: i32| {
            if s < 3 {
                Outcome::Success(s)
            } else {
                Outcome::Failure(s)
            }
        });
        let inc = action(|s: i32, x: i32| Outcome::Success(s + x));
        let mut rw = RepeatWhile::new(cond_lt_3, inc);

        assert_eq!(rw.step(0, 1), Outcome::Running(1));
        assert_eq!(rw.step(1, 1), Outcome::Running(2));
        assert_eq!(rw.step(2, 1), Outcome::Running(3));
        // Condition now fails -> loop completes with Success(3)
        assert_eq!(rw.step(3, 1), Outcome::Success(3));

        // RepeatWhile with multi-tick body resumes body without re-ticking condition.
        let cond_checks = Rc::new(Cell::new(0));
        let cc = Rc::clone(&cond_checks);
        let cond_multi = action(move |s: i32, _x: i32| {
            cc.set(cc.get() + 1);
            if s < 1 {
                Outcome::Success(s)
            } else {
                Outcome::Failure(s)
            }
        });
        let body_multi = Sequence::new(vec![
            Box::new(Wait::<i32>::new(1)),
            Box::new(action(|s: i32, _x: i32| Outcome::Success(s + 1))),
        ]);
        let mut rw_multi = RepeatWhile::new(cond_multi, body_multi);
        assert_eq!(rw_multi.step(0, 0), Outcome::Running(0)); // cond check #1, Wait Running
        assert_eq!(cond_checks.get(), 1);
        assert_eq!(rw_multi.step(0, 0), Outcome::Running(1)); // resumed body directly, completed iteration
        assert_eq!(cond_checks.get(), 1);
        assert_eq!(rw_multi.step(1, 0), Outcome::Success(1)); // cond check #2 -> fails -> done
        assert_eq!(cond_checks.get(), 2);

        // RepeatUntil: keep adding until state >= 6.
        let cond_ge_6 = action(|s: i32, _x: i32| {
            if s >= 6 {
                Outcome::Success(s)
            } else {
                Outcome::Failure(s)
            }
        });
        let add2 = action(|s: i32, _x: i32| Outcome::Success(s + 2));
        let mut ru = RepeatUntil::new(cond_ge_6, add2);

        assert_eq!(ru.step(0, 0), Outcome::Running(2));
        assert_eq!(ru.step(2, 0), Outcome::Running(4));
        assert_eq!(ru.step(4, 0), Outcome::Running(6));
        assert_eq!(ru.step(6, 0), Outcome::Success(6));

        // Propagates Interrupted from body.
        let mut rw_int =
            RepeatWhile::new(AlwaysSucceed::<i32>::new(), InterruptOnce { done: false });
        assert_eq!(rw_int.step(0, 0), Outcome::Running(0));
        assert_eq!(rw_int.step(0, 0), Outcome::Interrupted(0));
    }

    // ---- Task 4: IfThenElse & Guard ----

    #[test]
    fn if_then_else_tracks_active_branch_and_does_not_fall_through_on_then_failure() {
        let cond_checks = Rc::new(Cell::new(0));
        let cc = Rc::clone(&cond_checks);

        let cond = action(move |s: i32, x: i32| {
            cc.set(cc.get() + 1);
            if x > 0 {
                Outcome::Success(s)
            } else {
                Outcome::Failure(s)
            }
        });
        let then_branch = Sequence::new(vec![
            Box::new(Wait::<i32>::new(1)),
            Box::new(action(|s: i32, _x: i32| Outcome::Success(s + 10))),
        ]);
        let else_branch = action(|s: i32, _x: i32| Outcome::Success(s - 10));

        let mut ite = IfThenElse::new(cond, then_branch, else_branch);

        // Tick 1: x=1 -> cond succeeds, then_branch starts Running
        assert_eq!(ite.step(0, 1), Outcome::Running(0));
        assert_eq!(cond_checks.get(), 1);
        // Tick 2: even though x=-5, active Then branch resumes without re-checking cond!
        assert_eq!(ite.step(0, -5), Outcome::Success(10));
        assert_eq!(cond_checks.get(), 1);
        // Tick 3: back to Idle; x=-5 -> cond fails -> else_branch runs
        assert_eq!(ite.step(10, -5), Outcome::Success(0));
        assert_eq!(cond_checks.get(), 2);

        // If then_branch fails, IfThenElse returns Failure (does NOT run else_branch).
        let else_ran = Rc::new(Cell::new(false));
        let er = Rc::clone(&else_ran);
        let mut ite_fail = IfThenElse::new(
            AlwaysSucceed::<i32>::new(),
            AlwaysFail::<i32>::new(),
            action(move |s: i32, _x: i32| {
                er.set(true);
                Outcome::Success(s)
            }),
        );
        assert_eq!(ite_fail.step(0, 0), Outcome::Failure(0));
        assert!(!else_ran.get());
    }

    #[test]
    fn guard_preempts_running_body_when_condition_flips_to_failure() {
        let interrupts = Rc::new(Cell::new(0));
        let resets = Rc::new(Cell::new(0));
        let ticks = Rc::new(Cell::new(0));

        let mut guard = Guard::new(
            condition(|x: &i32| *x > 0),
            TrackedTask::new(
                3,
                Rc::clone(&interrupts),
                Rc::clone(&resets),
                Rc::clone(&ticks),
            ),
        );

        // Tick 1: guard passes, body runs (1/3)
        assert_eq!(guard.step(0, 5), Outcome::Running(5));
        assert_eq!(interrupts.get(), 0);
        assert_eq!(resets.get(), 0);

        // Tick 2: guard flips to Failure -> interrupts and resets running body
        assert_eq!(guard.step(5, -1), Outcome::Failure(5));
        assert_eq!(interrupts.get(), 1);
        assert_eq!(resets.get(), 1);

        // Tick 3..5: guard passes again -> body runs 3 fresh ticks to Success
        assert_eq!(guard.step(0, 2), Outcome::Running(2));
        assert_eq!(guard.step(2, 2), Outcome::Running(4));
        assert_eq!(guard.step(4, 2), Outcome::Success(6));
    }

    // ---- Task 5: Cross-Paradigm Unification Bridges ----

    #[test]
    fn map_then_filter_apply_bt_reducer_continuous_and_until_terminal() {
        // Continuous: scale reading by 10, keep values >= 50, accumulate into BT state
        // across resets.
        let tree: Sequence<i32, i32> = Sequence::new(vec![
            Box::new(Wait::<i32>::new(1)),
            Box::new(action(|s: i32, x: i32| Outcome::Success(s + x))),
        ]);

        // Inputs: [2, 5, 6, 3, 7, 8]
        // Map(*10): [20, 50, 60, 30, 70, 80]
        // Filter(>=50): [50, 60, 70, 80]
        // BT Sequence (Wait(1) then add):
        //   50 -> Wait Running(0)
        //   60 -> Wait Success, add 60 -> Success(60) -> reset!
        //   70 -> Wait Running(60)
        //   80 -> Wait Success, add 80 -> Success(140) -> reset!
        let pipeline = Map(|x: i32| x * 10)
            .then(Filter(|x: &i32| *x >= 50))
            .apply(BtReducer::continuous(tree));
        let final_state = transduce(pipeline, [2, 5, 6, 3, 7, 8]);
        assert_eq!(final_state, 140);

        // UntilTerminal stops on the first terminal outcome (60) and ignores 70, 80.
        let tree2: Sequence<i32, i32> = Sequence::new(vec![
            Box::new(Wait::<i32>::new(1)),
            Box::new(action(|s: i32, x: i32| Outcome::Success(s + x))),
        ]);
        let pipeline2 = Map(|x: i32| x * 10)
            .then(Filter(|x: &i32| *x >= 50))
            .apply(BtReducer::until_terminal(tree2));
        let stopped_state = transduce(pipeline2, [2, 5, 6, 3, 7, 8]);
        assert_eq!(stopped_state, 60);
    }

    #[test]
    fn bt_reactive_maps_failure_to_error_or_continues() {
        // Node that succeeds on positive inputs and fails on negative inputs.
        let make_node = || {
            action(|s: i32, x: i32| {
                if x < 0 {
                    Outcome::Failure(s)
                } else {
                    Outcome::Success(s + x)
                }
            })
        };

        // Returning Some(err) emits Reaction::Error and stops reactive_transduce immediately.
        let mut reactive_err =
            BtReactive::new(make_node(), |s: &i32| Some(format!("failed at {s}")));
        assert_eq!(reactive_err.step(0, 5), Reaction::Continue(5));
        assert_eq!(
            reactive_err.step(5, -1),
            Reaction::Error(5, "failed at 5".to_string())
        );

        let result_stopped = reactive_transduce(
            BtReactive::new(make_node(), |s: &i32| Some(*s)),
            vec![Ok(10), Ok(20), Ok(-1), Ok(100)],
        );
        assert_eq!(result_stopped, 30);

        // Returning None on Failure resets and continues under Continuous policy.
        let result_continued = reactive_transduce(
            BtReactive::with_policy(make_node(), BtDrivePolicy::Continuous, |_: &i32| {
                None::<&'static str>
            }),
            vec![Ok(10), Ok(-1), Ok(5)],
        );
        assert_eq!(result_continued, 15);

        // UntilTerminal stops on first Success.
        let result_until = reactive_transduce(
            BtReactive::until_terminal(make_node(), |_: &i32| None::<&'static str>),
            vec![Ok(10), Ok(20), Ok(30)],
        );
        assert_eq!(result_until, 10);
    }

    #[test]
    fn filter_and_condition_convert_zero_cost() {
        let cond: Condition<_, i32> = Filter(|x: &i32| *x % 2 == 0).into_condition();
        let mut seq: Sequence<i32, i32> = Sequence::new(vec![
            Box::new(cond),
            Box::new(action(|s: i32, x: i32| Outcome::Success(s + x))),
        ]);
        assert_eq!(seq.step(0, 3), Outcome::Failure(0));
        assert_eq!(seq.step(0, 4), Outcome::Success(4));

        // Round-trip Condition -> Filter
        let filter = Condition::<_, i32>::new(|x: &i32| *x > 10).into_filter();
        let collected = transduce(filter.apply(Collect::new()), [5, 12, 8, 20]);
        assert_eq!(collected, vec![12, 20]);
    }

    #[test]
    fn unit_step_lifts_into_transducer_node_and_reactive_step() {
        // 1. As Transducer: covers Emit, FlatEmit, Silent, Yield, Done(Some), Fail.
        let step_t = UnitStep::new(
            || 0i32,
            |s: i32, x: i32| -> UnitResult<i32, i32, UnitError> {
                match x {
                    0 => UnitResult::Silent(s),
                    1 => {
                        let (tok, _) = YieldToken::new();
                        UnitResult::Yield(s, tok)
                    }
                    2 => UnitResult::FlatEmit(s + 2, vec![20, 21]),
                    99 => UnitResult::Done(s, Some(999)),
                    n if n < 0 => UnitResult::Fail(s, UnitError::new("negative")),
                    n => UnitResult::Emit(s + n, n * 10),
                }
            },
        );
        let out = transduce(step_t.apply(Collect::new()), [0, 1, 3, 2, 99, 5]);
        assert_eq!(out, vec![30, 20, 21, 999]);

        // Fail terminates transducer early.
        let step_fail = UnitStep::with_default(|s: i32, x: i32| -> UnitResult<i32, i32> {
            if x < 0 {
                UnitResult::Fail(s, UnitError::new("neg"))
            } else {
                UnitResult::Emit(s + 1, x)
            }
        });
        let out_fail = transduce(step_fail.apply(Collect::new()), [1, 2, -1, 3]);
        assert_eq!(out_fail, vec![1, 2]);

        // 2. As Node: Emit/Done -> Success, Silent/Yield -> Running, Fail -> Failure.
        let mut node = UnitStep::new(
            || 0i32,
            |s: i32, x: i32| -> UnitResult<i32, i32, &'static str> {
                match x {
                    0 => UnitResult::Silent(s + 1),
                    1 => {
                        let (tok, _) = YieldToken::new();
                        UnitResult::Yield(s + 1, tok)
                    }
                    2 => UnitResult::Emit(s + 10, x),
                    3 => UnitResult::Done(s + 100, None),
                    _ => UnitResult::Fail(s, "bad"),
                }
            },
        );
        let s0 = Node::init(&node);
        assert_eq!(Node::step(&mut node, s0, 0), Outcome::Running(1));
        assert_eq!(Node::step(&mut node, 1, 1), Outcome::Running(2));
        assert_eq!(Node::step(&mut node, 2, 2), Outcome::Success(12));
        assert_eq!(Node::step(&mut node, 12, 3), Outcome::Success(112));
        assert_eq!(Node::step(&mut node, 112, -1), Outcome::Failure(112));

        // UnitStep also composes directly inside Sequence without manual disambiguation.
        let mut seq: Sequence<i32, i32> = Sequence::new(vec![Box::new(node)]);
        assert_eq!(seq.step(0, 2), Outcome::Success(10));

        // 3. As ReactiveStep: Emit/Silent -> Continue, Done -> Done, Fail -> Error.
        let mut reactive = UnitStep::new(
            Vec::<i32>::new,
            |mut s: Vec<i32>, x: i32| -> UnitResult<Vec<i32>, (), &'static str> {
                if x < 0 {
                    UnitResult::Fail(s, "neg")
                } else if x == 0 {
                    UnitResult::Done(s, None)
                } else {
                    s.push(x);
                    UnitResult::Emit(s, ())
                }
            },
        );
        assert_eq!(
            ReactiveStep::step(&mut reactive, vec![], 1),
            Reaction::Continue(vec![1])
        );
        assert_eq!(
            ReactiveStep::step(&mut reactive, vec![1], -5),
            Reaction::Error(vec![1], "neg")
        );
        assert_eq!(
            ReactiveStep::step(&mut reactive, vec![1], 0),
            Reaction::Done(vec![1])
        );

        let via_reactive = reactive_transduce(reactive, vec![Ok(10), Ok(20), Ok(-1), Ok(30)]);
        assert_eq!(via_reactive, vec![10, 20]);
    }

    // ---- Task 6: Built-in Sinks ----

    #[test]
    fn all_six_built_in_sinks_behave_as_specified() {
        // Collect
        let collected = transduce(
            Filter(|x: &i32| x % 2 == 0).apply(Collect::new()),
            [1, 2, 3, 4, 5],
        );
        assert_eq!(collected, vec![2, 4]);

        // Fold
        let sum = transduce(Fold::new(10i32, |acc, x: i32| acc + x), [1, 2, 3, 4]);
        assert_eq!(sum, 20);

        // Count
        let count = transduce(
            Filter(|x: &i32| *x > 2).apply(Count::new()),
            [1, 2, 3, 4, 5],
        );
        assert_eq!(count, 3);

        // First (verifies early termination via Step::Done)
        let mut inspected = 0usize;
        let first = transduce(
            Map(|x: i32| {
                inspected += 1;
                x * 10
            })
            .apply(First::new()),
            [7, 8, 9],
        );
        assert_eq!(first, Some(70));
        assert_eq!(
            inspected, 1,
            "First must short-circuit after the first item"
        );

        let first_empty: Option<i32> = transduce(First::new(), std::iter::empty());
        assert_eq!(first_empty, None);

        // Last
        let last = transduce(Last::new(), [10, 20, 30]);
        assert_eq!(last, Some(30));
        let last_empty: Option<i32> = transduce(Last::new(), std::iter::empty());
        assert_eq!(last_empty, None);

        // ForEach
        let mut seen = Vec::new();
        transduce(
            Map(|x: i32| x + 1).apply(ForEach::new(|x| seen.push(x))),
            [1, 2, 3],
        );
        assert_eq!(seen, vec![2, 3, 4]);

        // Verify direct Step::Done guard on First if stepped again manually.
        let mut f = First::new();
        let s1 = f.step(None, 42);
        assert_eq!(s1, Step::Done(Some(42)));
        let s2 = f.step(Some(42), 99);
        assert_eq!(s2, Step::Done(Some(42)));
    }
}
