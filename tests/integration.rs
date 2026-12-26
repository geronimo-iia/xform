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

// ============================================================================
// Phase 2 tests: Hierarchical Cancellation, Bounded/Batched/Stream Drivers,
// MulticastPolicy, Async BT Parity & Deterministic Cooldown
// ============================================================================

mod phase2_tests {
    use core::time::Duration;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use xform::driver::{
        CancellationToken, DriverExt, IterDriver, MulticastDriver, MulticastPolicy,
    };
    use xform::{
        BtReducer, Clock, Collect, Cooldown, Node, Outcome, Reducer, Step, action, transduce,
    };

    // ---- Task 1: Hierarchical CancellationToken (sync) ----

    #[test]
    fn cancellation_hierarchy_parent_cancels_descendants_not_vice_versa() {
        let (root_tok, root_handle) = CancellationToken::new();
        let (child_a, child_a_handle) = root_tok.child();
        let (child_b, _child_b_handle) = root_tok.child();
        let (grandchild_a, _gc_handle) = child_a.child();

        assert!(!root_tok.is_cancelled());
        assert!(!child_a.is_cancelled());
        assert!(!child_b.is_cancelled());
        assert!(!grandchild_a.is_cancelled());

        // Cancelling child_a cancels grandchild_a, but NOT root or sibling child_b.
        child_a_handle.cancel();
        assert!(child_a.is_cancelled());
        assert!(grandchild_a.is_cancelled());
        assert!(!root_tok.is_cancelled());
        assert!(!child_b.is_cancelled());

        // Cancelling root cancels root and remaining sibling child_b.
        root_handle.cancel();
        assert!(root_tok.is_cancelled());
        assert!(child_b.is_cancelled());

        // Child token created after parent cancellation observes cancelled immediately.
        let (late_child, _) = root_tok.child();
        assert!(late_child.is_cancelled());
    }

    #[test]
    fn cancellation_child_token_stops_sync_driver_when_parent_cancels() {
        let (parent_tok, parent_handle) = CancellationToken::new();
        let (child_tok, _child_handle) = parent_tok.child();

        struct CancelParentAt2 {
            parent_handle: xform::driver::CancellationHandle,
        }
        impl Reducer<i32> for CancelParentAt2 {
            type Result = Vec<i32>;
            fn init(&self) -> Vec<i32> {
                Vec::new()
            }
            fn step(&mut self, mut acc: Vec<i32>, item: i32) -> Step<Vec<i32>> {
                acc.push(item);
                if acc.len() == 2 {
                    self.parent_handle.cancel();
                }
                Step::Continue(acc)
            }
            fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
                acc
            }
        }

        let driver = IterDriver(vec![10, 20, 30, 40]);
        let out = driver.run_cancellable(CancelParentAt2 { parent_handle }, &child_tok);
        assert_eq!(out, vec![10, 20]);
    }

    // ---- Task 3: MulticastPolicy ----

    #[derive(Clone)]
    struct IndexedTakeReducer {
        next_id: Arc<AtomicUsize>,
        id: Option<usize>,
        limit: usize,
        seen: usize,
    }

    impl IndexedTakeReducer {
        fn new() -> Self {
            Self {
                next_id: Arc::new(AtomicUsize::new(0)),
                id: None,
                limit: usize::MAX,
                seen: 0,
            }
        }
    }

    impl Reducer<i32> for IndexedTakeReducer {
        type Result = Vec<i32>;

        fn init(&self) -> Vec<i32> {
            Vec::new()
        }

        fn step(&mut self, mut acc: Vec<i32>, item: i32) -> Step<Vec<i32>> {
            let id = *self.id.get_or_insert_with(|| {
                let assigned = self.next_id.fetch_add(1, Ordering::SeqCst);
                self.limit = if assigned == 0 { 2 } else { usize::MAX };
                assigned
            });
            let _ = id;
            acc.push(item);
            self.seen += 1;
            if self.seen >= self.limit {
                Step::Done(acc)
            } else {
                Step::Continue(acc)
            }
        }

        fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
            acc
        }
    }

    #[test]
    fn multicast_policy_all_vs_first_done() {
        let driver = MulticastDriver::new(vec![1, 2, 3, 4, 5]);

        let all_results =
            driver.run_with_policy(IndexedTakeReducer::new(), 3, MulticastPolicy::All);
        assert_eq!(
            all_results,
            vec![vec![1, 2], vec![1, 2, 3, 4, 5], vec![1, 2, 3, 4, 5]]
        );

        let first_done_results =
            driver.run_with_policy(IndexedTakeReducer::new(), 3, MulticastPolicy::FirstDone);
        // Reducer 0 finishes on item 2 and halts the entire multicast immediately, so reducers 1
        // and 2 only saw item 1 before the outer loop broke.
        assert_eq!(first_done_results, vec![vec![1, 2], vec![1], vec![1]]);
    }

    // ---- Task 4 (sync): Deterministic Mock-Clock Cooldown ----

    #[derive(Clone)]
    struct MockClock {
        now_ms: Arc<AtomicU64>,
    }

    impl MockClock {
        fn new(start_ms: u64) -> Self {
            Self {
                now_ms: Arc::new(AtomicU64::new(start_ms)),
            }
        }

        fn advance_ms(&self, delta: u64) {
            self.now_ms.fetch_add(delta, Ordering::SeqCst);
        }
    }

    impl Clock for MockClock {
        type Instant = u64;

        fn now(&self) -> u64 {
            self.now_ms.load(Ordering::SeqCst)
        }

        fn elapsed(&self, since: u64) -> Duration {
            let now = self.now_ms.load(Ordering::SeqCst);
            Duration::from_millis(now.saturating_sub(since))
        }
    }

    #[test]
    fn cooldown_with_deterministic_mock_clock_sync() {
        let clock = MockClock::new(1_000);
        let ticks = Arc::new(AtomicUsize::new(0));
        let ticks_inner = Arc::clone(&ticks);

        let inner = action(move |s: u32, fail: bool| {
            ticks_inner.fetch_add(1, Ordering::SeqCst);
            if fail {
                Outcome::Failure(s)
            } else {
                Outcome::Success(s + 1)
            }
        });

        let mut cd = Cooldown::with_clock(inner, Duration::from_millis(100), clock.clone());
        assert_eq!(cd.duration(), Duration::from_millis(100));
        assert!(!cd.is_cooling_down());

        // Failure does not start cooldown.
        assert_eq!(cd.step(0, true), Outcome::Failure(0));
        assert!(!cd.is_cooling_down());
        assert_eq!(ticks.load(Ordering::SeqCst), 1);

        // Success starts cooldown at t = 1000ms.
        assert_eq!(cd.step(0, false), Outcome::Success(1));
        assert!(cd.is_cooling_down());
        assert_eq!(ticks.load(Ordering::SeqCst), 2);

        // Ticking during cooldown fails without calling inner.
        clock.advance_ms(50);
        assert_eq!(cd.step(1, false), Outcome::Failure(1));
        assert_eq!(ticks.load(Ordering::SeqCst), 2);

        // Node::reset preserves active cooldown (important for continuous tick loops).
        cd.reset();
        clock.advance_ms(49); // elapsed = 99ms < 100ms
        assert_eq!(cd.step(1, false), Outcome::Failure(1));
        assert_eq!(ticks.load(Ordering::SeqCst), 2);

        // At exact boundary (100ms elapsed), cooldown expires and inner runs again.
        clock.advance_ms(1);
        assert!(!cd.is_cooling_down());
        assert_eq!(cd.step(1, false), Outcome::Success(2));
        assert_eq!(ticks.load(Ordering::SeqCst), 3);

        // Explicit reset_cooldown clears active cooldown immediately.
        assert!(cd.is_cooling_down());
        cd.reset_cooldown();
        assert!(!cd.is_cooling_down());
        assert_eq!(cd.step(2, false), Outcome::Success(3));
        assert_eq!(ticks.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn cooldown_preserves_window_inside_bt_reducer_continuous() {
        let clock = MockClock::new(0);
        let cd = Cooldown::with_clock(
            action(|s: u32, (): ()| Outcome::Success(s + 1)),
            Duration::from_millis(100),
            clock.clone(),
        );
        // BtReducer::continuous resets the node after every terminal outcome, so without
        // preserving cooldown across reset(), all 3 ticks at t=0 would succeed.
        let final_state = transduce(BtReducer::continuous(cd), [(), (), ()]);
        assert_eq!(final_state, 1);

        // StdClock constructor with zero duration runs immediately.
        let mut std_cd = Cooldown::new(
            action(|s: u32, (): ()| Outcome::Success(s + 1)),
            Duration::ZERO,
        );
        assert_eq!(std_cd.step(0, ()), Outcome::Success(1));
        assert_eq!(std_cd.step(1, ()), Outcome::Success(2));
        let _ = Collect::<u32>::new();
    }

    // ---- Async driver & async cancellation tests (feature = "async") ----

    #[cfg(feature = "async")]
    mod async_driver_tests {
        use core::pin::Pin;
        use core::task::{Context, Poll};
        use core::time::Duration;
        use std::collections::VecDeque;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use futures_core::Stream;
        use xform::driver::{
            BoundedTokioChannelDriver, CancellationToken, StreamDriver, TokioChannelDriver,
        };
        use xform::{Collect, Filter, Map, Reducer, Step, Take, Transducer, TransducerExt};

        #[tokio::test]
        async fn async_cancellation_parent_and_grandparent_wake_child_immediately() {
            let (root, root_handle) = CancellationToken::new();
            let (mid, _mid_handle) = root.child();
            let (leaf, _leaf_handle) = mid.child();
            let (sibling, sibling_handle) = root.child();

            // Dropping temporary child exercises Weak pruning without issues.
            {
                let (_ephemeral, _eh) = root.child();
            }

            let leaf_waiter = tokio::spawn({
                let leaf = leaf.clone();
                async move {
                    leaf.cancelled().await;
                }
            });

            // Cancelling sibling must NOT wake leaf.
            sibling_handle.cancel();
            assert!(sibling.is_cancelled());
            tokio::task::yield_now().await;
            assert!(!leaf.is_cancelled());
            assert!(!leaf_waiter.is_finished());

            // Cancelling root cascades immediately through mid -> leaf.
            root_handle.cancel();
            tokio::time::timeout(Duration::from_millis(200), leaf_waiter)
                .await
                .expect("leaf waiter should wake immediately on ancestor cancel")
                .expect("waiter task should not panic");

            // Already-cancelled descendant resolves immediately.
            tokio::time::timeout(Duration::from_millis(50), leaf.cancelled())
                .await
                .expect("already-cancelled token should resolve immediately");
        }

        #[tokio::test]
        async fn bounded_tokio_channel_driver_backpressure_and_run_batched() {
            let (tx, driver) = BoundedTokioChannelDriver::channel(2);

            // Fill the bounded channel to verify real backpressure.
            tx.try_send(1).unwrap();
            tx.try_send(2).unwrap();
            assert!(
                tx.try_send(3).is_err(),
                "bounded channel of capacity 2 must apply backpressure when full"
            );

            let producer = tokio::spawn(async move {
                for i in 3..=10 {
                    tx.send(i).await.unwrap();
                }
            });

            let out = driver
                .run_batched(Filter(|x: &i32| x % 2 == 0).apply(Collect::new()), 4)
                .await;
            producer.await.unwrap();
            assert_eq!(out, vec![2, 4, 6, 8, 10]);

            // Unbounded TokioChannelDriver::run_batched with early Step::Done termination.
            let (utx, udriver) = TokioChannelDriver::channel();
            for i in 1..=10 {
                utx.send(i).unwrap();
            }
            drop(utx);
            let taken = udriver.run_batched(Take(3).apply(Collect::new()), 4).await;
            assert_eq!(taken, vec![1, 2, 3]);
        }

        #[tokio::test]
        async fn async_channel_drivers_run_cancellable_wakes_while_idle() {
            struct CountingCollect {
                complete_calls: Arc<AtomicUsize>,
            }
            impl Reducer<i32> for CountingCollect {
                type Result = Vec<i32>;
                fn init(&self) -> Vec<i32> {
                    Vec::new()
                }
                fn step(&mut self, mut acc: Vec<i32>, item: i32) -> Step<Vec<i32>> {
                    acc.push(item);
                    Step::Continue(acc)
                }
                fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
                    self.complete_calls.fetch_add(1, Ordering::SeqCst);
                    acc
                }
            }

            // BoundedTokioChannelDriver cancelled via parent token while awaiting idle channel.
            let (parent, parent_handle) = CancellationToken::new();
            let (child, _child_handle) = parent.child();
            let (tx, driver) = BoundedTokioChannelDriver::channel(4);
            tx.send(10).await.unwrap();
            tx.send(20).await.unwrap();

            let complete_calls = Arc::new(AtomicUsize::new(0));
            let driver_task = tokio::spawn({
                let complete_calls = Arc::clone(&complete_calls);
                async move {
                    driver
                        .run_cancellable(CountingCollect { complete_calls }, &child)
                        .await
                }
            });

            // Keep `tx` alive so the driver blocks on recv(), then cancel via parent.
            tokio::time::sleep(Duration::from_millis(15)).await;
            parent_handle.cancel();

            let out = tokio::time::timeout(Duration::from_millis(200), driver_task)
                .await
                .expect("bounded driver should wake promptly on cancellation")
                .unwrap();
            drop(tx);
            assert_eq!(out, vec![10, 20]);
            assert_eq!(complete_calls.load(Ordering::SeqCst), 1);

            // TokioChannelDriver cancelled while awaiting idle channel.
            let (tok, handle) = CancellationToken::new();
            let (utx, udriver) = TokioChannelDriver::channel();
            utx.send(7).unwrap();
            let u_task =
                tokio::spawn(async move { udriver.run_cancellable(Collect::new(), &tok).await });
            tokio::time::sleep(Duration::from_millis(15)).await;
            handle.cancel();
            let u_out = tokio::time::timeout(Duration::from_millis(200), u_task)
                .await
                .expect("unbounded driver should wake promptly on cancellation")
                .unwrap();
            drop(utx);
            assert_eq!(u_out, vec![7]);
        }

        struct VecStream<T> {
            items: VecDeque<T>,
            pend_forever_after_empty: bool,
        }

        impl<T: Unpin> Stream for VecStream<T> {
            type Item = T;

            fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<T>> {
                if let Some(item) = self.items.pop_front() {
                    Poll::Ready(Some(item))
                } else if self.pend_forever_after_empty {
                    Poll::Pending
                } else {
                    Poll::Ready(None)
                }
            }
        }

        #[tokio::test]
        async fn stream_driver_run_and_run_cancellable() {
            let stream = VecStream {
                items: VecDeque::from([1, 2, 3, 4, 5, 6]),
                pend_forever_after_empty: false,
            };
            let pipeline = Map(|x: i32| x * 10)
                .then(Filter(|x: &i32| *x >= 30))
                .then(Take(2));
            let result = StreamDriver::new(stream)
                .run(pipeline.apply(Collect::new()))
                .await;
            assert_eq!(result, vec![30, 40]);

            // Stream that yields two items then pends forever must terminate promptly on cancel.
            let (root, root_handle) = CancellationToken::new();
            let (child, _ch) = root.child();
            let pending_stream = VecStream {
                items: VecDeque::from([100, 200]),
                pend_forever_after_empty: true,
            };
            let handle = tokio::spawn(async move {
                StreamDriver::new(pending_stream)
                    .run_cancellable(Collect::new(), &child)
                    .await
            });
            tokio::time::sleep(Duration::from_millis(15)).await;
            root_handle.cancel();
            let cancelled_out = tokio::time::timeout(Duration::from_millis(200), handle)
                .await
                .expect("StreamDriver should cancel cleanly on pending stream")
                .unwrap();
            assert_eq!(cancelled_out, vec![100, 200]);
        }
    }

    // ---- Async BT parity tests (feature = "async-nodes") ----

    #[cfg(feature = "async-nodes")]
    mod async_bt_parity_tests {
        use core::time::Duration;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[cfg(feature = "async")]
        use xform::AsyncTimeout;
        use xform::async_node::AsyncNode;
        use xform::{
            AsyncForceFailure, AsyncForceSuccess, AsyncIfThenElse, AsyncInverter,
            AsyncNodeMapState, AsyncRepeat, AsyncRetry, AsyncSequence, ConcurrentAsyncParallel,
            ConcurrentAsyncRace, Cooldown, Outcome, ParallelPolicy, SyncToAsync, Wait, action,
            condition,
        };

        use super::MockClock;

        #[tokio::test]
        async fn sync_to_async_lifts_sync_nodes_into_async_sequence() {
            let mut seq = AsyncSequence::<i32, i32>::new(vec![
                Box::new(SyncToAsync::new(condition(|x: &i32| *x > 0))),
                Box::new(SyncToAsync::new(Wait::new(1))),
                Box::new(SyncToAsync::new(action(|s: i32, x: i32| {
                    Outcome::Success(s + x)
                }))),
            ]);

            let s0 = seq.init().await;
            // Tick 1: condition succeeds, Wait returns Running.
            let r1 = seq.step(s0, 5).await;
            assert_eq!(r1, Outcome::Running(0));
            // Tick 2: Wait completes, action adds 5.
            let r2 = seq.step(r1.take_state(), 5).await;
            assert_eq!(r2, Outcome::Success(5));
        }

        struct AsyncStepFn<F>(F);

        impl<F> AsyncNode<i32> for AsyncStepFn<F>
        where
            F: FnMut(i32, i32) -> Outcome<i32> + Send + Sync,
        {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, input: i32) -> Outcome<i32> {
                (self.0)(state, input)
            }
        }

        #[tokio::test]
        async fn async_basic_decorators_inverter_force_repeat_retry() {
            // AsyncInverter
            let mut inv =
                AsyncInverter::new(SyncToAsync::new(condition::<_, i32>(|x: &i32| *x > 0)));
            assert_eq!(inv.step(1, 5).await, Outcome::Failure(1));
            assert_eq!(inv.step(1, -1).await, Outcome::Success(1));

            // AsyncForceSuccess & AsyncForceFailure
            let mut fs = AsyncForceSuccess::new(AsyncStepFn(|s, _| Outcome::Failure(s + 1)));
            assert_eq!(fs.step(0, 0).await, Outcome::Success(1));

            let mut ff = AsyncForceFailure::new(AsyncStepFn(|s, _| Outcome::Success(s + 1)));
            assert_eq!(ff.step(0, 0).await, Outcome::Failure(1));

            // AsyncRepeat::times
            let mut rep = AsyncRepeat::times(AsyncStepFn(|s, _| Outcome::Success(s + 10)), 3);
            let s0 = rep.init().await;
            let r1 = rep.step(s0, 0).await;
            assert_eq!(r1, Outcome::Running(10));
            let r2 = rep.step(r1.take_state(), 0).await;
            assert_eq!(r2, Outcome::Running(20));
            let r3 = rep.step(r2.take_state(), 0).await;
            assert_eq!(r3, Outcome::Success(30));

            // AsyncRetry::times succeeds on 3rd attempt
            let mut attempt = 0usize;
            let mut retry = AsyncRetry::times(
                AsyncStepFn(move |s, _| {
                    attempt += 1;
                    if attempt < 3 {
                        Outcome::Failure(s + 1)
                    } else {
                        Outcome::Success(s + 100)
                    }
                }),
                3,
            );
            let r1 = retry.step(0, 0).await;
            assert_eq!(r1, Outcome::Running(1));
            let r2 = retry.step(r1.take_state(), 0).await;
            assert_eq!(r2, Outcome::Running(2));
            let r3 = retry.step(r2.take_state(), 0).await;
            assert_eq!(r3, Outcome::Success(102));

            // AsyncRetry::times exhausts attempts -> Failure
            let mut exhaust = AsyncRetry::times(AsyncStepFn(|s, _| Outcome::Failure(s + 1)), 2);
            let e1 = exhaust.step(0, 0).await;
            assert_eq!(e1, Outcome::Running(1));
            let e2 = exhaust.step(e1.take_state(), 0).await;
            assert_eq!(e2, Outcome::Failure(2));
        }

        #[tokio::test]
        async fn async_node_map_state_and_if_then_else() {
            // Adapt ConcurrentAsyncParallel<i32, i32> (State = Vec<i32>) into scalar i32.
            let par = ConcurrentAsyncParallel::<i32, i32>::new(
                vec![
                    Box::new(SyncToAsync::new(action(|s: i32, x: i32| {
                        Outcome::Success(s + x)
                    }))),
                    Box::new(SyncToAsync::new(action(|s: i32, x: i32| {
                        Outcome::Success(s + x * 2)
                    }))),
                ],
                ParallelPolicy::RequireAll,
            );
            let mut mapped =
                AsyncNodeMapState::new(par, |s: i32| vec![s, s], |v: Vec<i32>| v.into_iter().sum());
            let s0 = mapped.init().await;
            assert_eq!(s0, 0);
            assert_eq!(mapped.step(1, 5).await, Outcome::Success(17)); // (1+5) + (1+10)

            // AsyncIfThenElse tracks active Running branch without re-evaluating condition.
            let cond_calls = Arc::new(AtomicUsize::new(0));
            let cond_calls_c = Arc::clone(&cond_calls);
            let cond = SyncToAsync::new(action(move |s: i32, x: i32| {
                cond_calls_c.fetch_add(1, Ordering::SeqCst);
                if x > 0 {
                    Outcome::Success(s)
                } else {
                    Outcome::Failure(s)
                }
            }));
            let then_branch = SyncToAsync::new(Wait::new(1));
            let else_branch = SyncToAsync::new(action(|s: i32, _: i32| Outcome::Success(s + 99)));

            let mut ite = AsyncIfThenElse::new(cond, then_branch, else_branch);
            assert_eq!(ite.step(0, 1).await, Outcome::Running(0));
            assert_eq!(cond_calls.load(Ordering::SeqCst), 1);
            // Even with negative input on tick 2, active then_branch resumes directly.
            assert_eq!(ite.step(0, -1).await, Outcome::Success(0));
            assert_eq!(cond_calls.load(Ordering::SeqCst), 1);
            // Next cycle re-evaluates condition -> routes to else_branch.
            assert_eq!(ite.step(0, -1).await, Outcome::Success(99));
            assert_eq!(cond_calls.load(Ordering::SeqCst), 2);
        }

        struct TrackedSlowNode {
            delay: Duration,
            delta: i32,
            outcome_kind: u8, // 0 = Success, 1 = Failure, 2 = Running
            interrupts: Arc<AtomicUsize>,
            resets: Arc<AtomicUsize>,
        }

        impl AsyncNode<()> for TrackedSlowNode {
            type State = i32;

            async fn init(&self) -> i32 {
                0
            }

            async fn step(&mut self, state: i32, (): ()) -> Outcome<i32> {
                if !self.delay.is_zero() {
                    tokio::time::sleep(self.delay).await;
                }
                match self.outcome_kind {
                    0 => Outcome::Success(state + self.delta),
                    1 => Outcome::Failure(state + self.delta),
                    _ => Outcome::Running(state + self.delta),
                }
            }

            async fn reset(&mut self) {
                self.resets.fetch_add(1, Ordering::SeqCst);
            }

            async fn interrupt(&mut self) {
                self.interrupts.fetch_add(1, Ordering::SeqCst);
            }
        }

        #[cfg(feature = "async")]
        #[tokio::test]
        async fn async_timeout_preserves_state_and_interrupts_resets_inner() {
            let interrupts = Arc::new(AtomicUsize::new(0));
            let resets = Arc::new(AtomicUsize::new(0));

            let slow = TrackedSlowNode {
                delay: Duration::from_millis(200),
                delta: 999,
                outcome_kind: 0,
                interrupts: Arc::clone(&interrupts),
                resets: Arc::clone(&resets),
            };
            let mut timed = AsyncTimeout::new(slow, Duration::from_millis(20));
            assert_eq!(timed.duration(), Duration::from_millis(20));

            let outcome = timed.step(42, ()).await;
            assert_eq!(outcome, Outcome::Failure(42));
            assert_eq!(interrupts.load(Ordering::SeqCst), 1);
            assert_eq!(resets.load(Ordering::SeqCst), 1);

            // Fast node completes normally with updated state.
            let fast = TrackedSlowNode {
                delay: Duration::ZERO,
                delta: 8,
                outcome_kind: 0,
                interrupts: Arc::new(AtomicUsize::new(0)),
                resets: Arc::new(AtomicUsize::new(0)),
            };
            let mut fast_timed = AsyncTimeout::new(fast, Duration::from_millis(100));
            assert_eq!(fast_timed.step(42, ()).await, Outcome::Success(50));
        }

        #[tokio::test]
        async fn concurrent_async_race_cancels_interrupts_and_resets_losing_siblings() {
            let slow_interrupts = Arc::new(AtomicUsize::new(0));
            let slow_resets = Arc::new(AtomicUsize::new(0));
            let fast_interrupts = Arc::new(AtomicUsize::new(0));
            let fast_resets = Arc::new(AtomicUsize::new(0));

            let slow_child = TrackedSlowNode {
                delay: Duration::from_millis(200),
                delta: 100,
                outcome_kind: 0,
                interrupts: Arc::clone(&slow_interrupts),
                resets: Arc::clone(&slow_resets),
            };
            let fast_child = TrackedSlowNode {
                delay: Duration::from_millis(10),
                delta: 7,
                outcome_kind: 0,
                interrupts: Arc::clone(&fast_interrupts),
                resets: Arc::clone(&fast_resets),
            };

            let mut race = ConcurrentAsyncRace::<(), i32>::new(vec![
                Box::new(slow_child),
                Box::new(fast_child),
            ]);

            let out = race.step(vec![10, 20], ()).await;
            // Fast child (index 1) wins with 20 + 7 = 27; losing sibling (index 0) preserves 10.
            assert_eq!(out, Outcome::Success(vec![10, 27]));
            assert_eq!(slow_interrupts.load(Ordering::SeqCst), 1);
            assert_eq!(slow_resets.load(Ordering::SeqCst), 1);
            assert_eq!(fast_interrupts.load(Ordering::SeqCst), 0);
            assert_eq!(fast_resets.load(Ordering::SeqCst), 0);

            // Empty race fails cleanly without panicking.
            let mut empty_race = ConcurrentAsyncRace::<(), i32>::new(vec![]);
            assert_eq!(empty_race.step(vec![], ()).await, Outcome::Failure(vec![]));
        }

        #[tokio::test]
        async fn cooldown_with_deterministic_mock_clock_async() {
            let clock = MockClock::new(500);
            let inner = SyncToAsync::new(action(|s: i32, (): ()| Outcome::Success(s + 1)));
            let cd = Cooldown::with_clock(inner, Duration::from_millis(50), clock.clone());

            // Works inside AsyncSequence via DynAsyncNode blanket impl.
            let mut seq = AsyncSequence::<(), i32>::new(vec![Box::new(cd)]);
            assert_eq!(seq.step(0, ()).await, Outcome::Success(1));

            clock.advance_ms(25);
            assert_eq!(seq.step(1, ()).await, Outcome::Failure(1));

            clock.advance_ms(25);
            assert_eq!(seq.step(1, ()).await, Outcome::Success(2));
        }
    }
}

// ============================================================================
// Phase 3: Unified Describe, Named<T>, Rendering, Serde, Schema & Derive Tests
// ============================================================================

#[cfg(feature = "describe")]
mod phase3_describe_tests {
    use core::marker::PhantomData;
    use core::time::Duration;

    use xform::{
        Action, AlwaysFail, AlwaysSucceed, BtReactive, BtReducer, Clock, Collect, Condition,
        Cooldown, Count, Describe, Descriptor, Filter, First, FlatMap, Fold, ForEach, ForceFailure,
        ForceSuccess, Guard, IfThenElse, Inverter, Last, Map, Named, Node, NodeExt, NodeKind,
        NodeMapState, Outcome, Parallel, ParallelPolicy, ReactiveSelector, ReactiveSequence,
        Repeat, RepeatUntil, RepeatWhile, Retry, Scan, Selector, Sequence, Take, TakeWhile,
        Transducer, TransducerExt, UnitResult, UnitStep, Wait, ZipReducer, action, condition,
        transduce,
    };

    #[derive(Clone, Copy)]
    struct ZeroClock;

    impl Clock for ZeroClock {
        type Instant = u64;
        fn now(&self) -> u64 {
            0
        }
        fn elapsed(&self, _since: u64) -> Duration {
            Duration::ZERO
        }
    }

    #[test]
    fn describe_transducers_compose_and_sinks() {
        let pipeline = Map(|x: i32| x * 2)
            .named("double")
            .then(Filter(|x: &i32| *x > 4).named("gt_4"))
            .then(Take(3));

        let desc = pipeline.describe();
        assert_eq!(desc.name, "Compose");
        assert_eq!(desc.kind, NodeKind::Composite);
        assert_eq!(desc.children.len(), 2);
        assert_eq!(desc.children[0].name, "Compose");
        assert_eq!(desc.children[0].children[0].name, "double");
        assert_eq!(desc.children[0].children[0].kind, NodeKind::Stateless);
        assert_eq!(desc.children[0].children[1].name, "gt_4");
        assert_eq!(desc.children[0].children[1].kind, NodeKind::Stateless);
        assert_eq!(desc.children[1].name, "Take");
        assert_eq!(desc.children[1].kind, NodeKind::Terminating);

        // Named<T> forwards Transducer execution transparently.
        let out = transduce(pipeline.apply(Collect::new()), [1, 2, 3, 4, 5, 6]);
        assert_eq!(out, vec![6, 8, 10]);

        // Remaining built-in transducers & ZipReducer.
        assert_eq!(
            Scan {
                init: 0i32,
                f: |s: i32, x: i32| s + x,
            }
            .describe()
            .kind,
            NodeKind::Stateful
        );
        assert_eq!(
            TakeWhile(|x: &i32| *x > 0).describe().kind,
            NodeKind::Terminating
        );
        assert_eq!(
            FlatMap(|x: i32| [x, x]).describe().kind,
            NodeKind::Stateless
        );

        let zip = ZipReducer {
            r1: Collect::<i32>::new(),
            r2: Count::new(),
        };
        let zdesc = zip.describe();
        assert_eq!(zdesc.name, "ZipReducer");
        assert_eq!(zdesc.kind, NodeKind::FanOut);
        assert_eq!(zdesc.children.len(), 2);
        assert_eq!(zdesc.children[0].name, "Collect");
        assert_eq!(zdesc.children[1].name, "Count");

        // All built-in sinks.
        assert_eq!(Collect::<i32>::new().describe().name, "Collect");
        assert_eq!(
            Fold::new(0i32, |a: i32, x: i32| a + x).describe().name,
            "Fold"
        );
        assert_eq!(Count::new().describe().name, "Count");
        assert_eq!(First::<i32>::new().describe().kind, NodeKind::Terminating);
        assert_eq!(Last::<i32>::new().describe().name, "Last");
        assert_eq!(
            ForEach::new(|_x: i32| {}).describe().kind,
            NodeKind::Stateless
        );

        // Named<R> forwards Reducer execution transparently.
        let named_sink = Named::new("sum_all", Fold::new(0i32, |a, x: i32| a + x));
        assert_eq!(named_sink.describe().name, "sum_all");
        assert_eq!(transduce(named_sink, [1, 2, 3, 4]), 10);
    }

    #[test]
    fn describe_leaves_decorators_composites_and_bridges() {
        // Leaves
        assert_eq!(
            Condition::<_, i32>::new(|x: &i32| *x > 0).describe().name,
            "Condition"
        );
        assert_eq!(
            Action::<_, i32>::new(|s: i32, x: i32| Outcome::Success(s + x))
                .describe()
                .name,
            "Action"
        );
        assert_eq!(AlwaysSucceed::<i32>::new().describe().name, "AlwaysSucceed");
        assert_eq!(AlwaysFail::<i32>::new().describe().name, "AlwaysFail");
        assert_eq!(Wait::<i32>::new(2).describe().name, "Wait");

        // Decorators
        assert_eq!(
            Inverter::new(AlwaysSucceed::<()>::new())
                .describe()
                .children
                .len(),
            1
        );
        assert_eq!(
            ForceSuccess::new(AlwaysFail::<()>::new()).describe().name,
            "ForceSuccess"
        );
        assert_eq!(
            ForceFailure::new(AlwaysSucceed::<()>::new())
                .describe()
                .name,
            "ForceFailure"
        );
        assert_eq!(
            Repeat::times(AlwaysSucceed::<()>::new(), 3).describe().name,
            "Repeat"
        );
        assert_eq!(
            Retry::times(AlwaysFail::<()>::new(), 2).describe().name,
            "Retry"
        );
        assert_eq!(
            RepeatWhile::new(AlwaysSucceed::<()>::new(), AlwaysSucceed::<()>::new())
                .describe()
                .children
                .len(),
            2
        );
        assert_eq!(
            RepeatUntil::new(AlwaysSucceed::<()>::new(), AlwaysSucceed::<()>::new())
                .describe()
                .children
                .len(),
            2
        );
        assert_eq!(
            IfThenElse::new(
                AlwaysSucceed::<()>::new(),
                AlwaysSucceed::<()>::new(),
                AlwaysFail::<()>::new(),
            )
            .describe()
            .children
            .len(),
            3
        );
        assert_eq!(
            Guard::new(AlwaysSucceed::<()>::new(), AlwaysSucceed::<()>::new())
                .describe()
                .children
                .len(),
            2
        );
        assert_eq!(
            NodeMapState::<_, i32, _, _>::new(
                AlwaysSucceed::<()>::new(),
                |s: i32| {
                    let _ = s;
                },
                |()| 0i32,
            )
            .describe()
            .name,
            "NodeMapState"
        );
        assert_eq!(
            Cooldown::with_clock(
                AlwaysSucceed::<()>::new(),
                Duration::from_secs(1),
                ZeroClock
            )
            .describe()
            .name,
            "Cooldown"
        );

        // Custom Node without Describe uses diagnostic fallback inside composites.
        struct CustomLeaf;
        impl Node<i32> for CustomLeaf {
            type State = i32;
            fn init(&self) -> i32 {
                0
            }
            fn step(&mut self, state: i32, input: i32) -> Outcome<i32> {
                Outcome::Success(state + input)
            }
        }

        // Composite tree with Named closures, decorators, and custom leaf.
        let mut tree = Sequence::<i32, i32>::new(vec![
            Box::new(condition(|x: &i32| *x > 0).named("is_positive")),
            Box::new(Retry::times(
                action(|s: i32, x: i32| Outcome::Success(s + x)).named("accumulate"),
                3,
            )),
            Box::new(CustomLeaf),
        ]);

        let desc = tree.describe();
        assert_eq!(desc.name, "Sequence");
        assert_eq!(desc.kind, NodeKind::Composite);
        assert_eq!(desc.children.len(), 3);
        assert_eq!(desc.children[0].name, "is_positive");
        assert_eq!(desc.children[0].kind, NodeKind::Stateless);
        assert_eq!(desc.children[1].name, "Retry");
        assert_eq!(desc.children[1].kind, NodeKind::Decorator);
        assert_eq!(desc.children[1].children[0].name, "accumulate");
        assert_eq!(desc.children[1].children[0].kind, NodeKind::Stateful);
        assert_eq!(desc.children[2].name, "CustomLeaf");

        // Execution works transparently through Named nodes inside Sequence.
        assert_eq!(tree.step(10, 5), Outcome::Success(20));

        // Other composites
        let sel = Selector::<i32, i32>::new(vec![Box::new(AlwaysFail::new())]);
        assert_eq!(sel.describe().name, "Selector");
        assert_eq!(sel.describe().children.len(), 1);

        let rseq = ReactiveSequence::<i32, i32>::new(vec![Box::new(AlwaysSucceed::new())]);
        assert_eq!(rseq.describe().name, "ReactiveSequence");

        let rsel = ReactiveSelector::<i32, i32>::new(vec![Box::new(AlwaysSucceed::new())]);
        assert_eq!(rsel.describe().name, "ReactiveSelector");

        let par = Parallel::<i32, i32>::new(
            vec![Box::new(AlwaysSucceed::new()), Box::new(Wait::new(1))],
            ParallelPolicy::RequireAll,
        );
        let pdesc = par.describe();
        assert_eq!(pdesc.name, "Parallel");
        assert_eq!(pdesc.children.len(), 2);

        // Bridges
        let bt_red = BtReducer::continuous(AlwaysSucceed::<i32>::new());
        assert_eq!(bt_red.describe().name, "BtReducer");
        assert_eq!(bt_red.describe().children[0].name, "AlwaysSucceed");

        let bt_react = BtReactive::new(AlwaysSucceed::<i32>::new(), |_s: &i32| None::<()>);
        assert_eq!(bt_react.describe().name, "BtReactive");

        let unit = UnitStep::<i32, _, _>::with_default(|s: i32, x: i32| {
            UnitResult::<i32, i32>::Emit(s + x, x)
        });
        assert_eq!(unit.describe().name, "UnitStep");
        assert_eq!(unit.describe().kind, NodeKind::Stateful);
    }

    #[test]
    fn descriptor_to_tree_string_and_to_mermaid_rendering() {
        let tree = Sequence::<i32, i32>::new(vec![
            Box::new(condition(|x: &i32| *x > 0).named("check \"temp\" [C]")),
            Box::new(Retry::times(
                action(|s: i32, x: i32| Outcome::Success(s + x)).named("send_alert"),
                2,
            )),
        ]);

        let desc = tree.describe();

        let rendered_tree = desc.to_tree_string();
        assert_eq!(
            rendered_tree,
            concat!(
                "Sequence [Composite]\n",
                "├── check \"temp\" [C] [Stateless]\n",
                "└── Retry [Decorator]\n",
                "    └── send_alert [Stateful]"
            )
        );

        let rendered_mermaid = desc.to_mermaid();
        assert_eq!(
            rendered_mermaid,
            concat!(
                "flowchart TD\n",
                "    n0[\"Sequence (Composite)\"]\n",
                "    n1[\"check &quot;temp&quot; &#91;C&#93; (Stateless)\"]\n",
                "    n0 --> n1\n",
                "    n2[\"Retry (Decorator)\"]\n",
                "    n0 --> n2\n",
                "    n3[\"send_alert (Stateful)\"]\n",
                "    n2 --> n3"
            )
        );
    }

    #[cfg(feature = "async-nodes")]
    #[tokio::test]
    async fn describe_async_nodes_composites_decorators_and_named() {
        use xform::async_node::AsyncNode;
        use xform::{
            AsyncForceFailure, AsyncForceSuccess, AsyncIfThenElse, AsyncInverter,
            AsyncNodeMapState, AsyncParallel, AsyncRepeat, AsyncRetry, AsyncSelector,
            AsyncSequence, ConcurrentAsyncParallel, ConcurrentAsyncRace, SyncToAsync,
        };

        let mut named_async = Named::new(
            "async_add",
            SyncToAsync::new(action(|s: i32, x: i32| Outcome::Success(s + x))),
        );
        assert_eq!(named_async.step(2, 3).await, Outcome::Success(5));
        assert_eq!(named_async.describe().name, "async_add");

        let seq = AsyncSequence::<i32, i32>::new(vec![
            Box::new(Named::new(
                "guard",
                SyncToAsync::new(condition(|x: &i32| *x > 0)),
            )),
            Box::new(AsyncRetry::times(
                SyncToAsync::new(action(|s: i32, x: i32| Outcome::Success(s + x)).named("act")),
                2,
            )),
        ]);
        let desc = seq.describe();
        assert_eq!(desc.name, "AsyncSequence");
        assert_eq!(desc.children.len(), 2);
        assert_eq!(desc.children[0].name, "guard");
        assert_eq!(desc.children[1].name, "AsyncRetry");
        assert_eq!(desc.children[1].children[0].name, "SyncToAsync");
        assert_eq!(desc.children[1].children[0].children[0].name, "act");

        // Verify all async decorators & composites implement Describe.
        let leaf = SyncToAsync::new(AlwaysSucceed::<i32>::new());
        assert_eq!(AsyncInverter::new(leaf).describe().name, "AsyncInverter");
        assert_eq!(
            AsyncForceSuccess::new(SyncToAsync::new(AlwaysFail::<i32>::new()))
                .describe()
                .name,
            "AsyncForceSuccess"
        );
        assert_eq!(
            AsyncForceFailure::new(SyncToAsync::new(AlwaysSucceed::<i32>::new()))
                .describe()
                .name,
            "AsyncForceFailure"
        );
        assert_eq!(
            AsyncRepeat::times(SyncToAsync::new(AlwaysSucceed::<i32>::new()), 2)
                .describe()
                .name,
            "AsyncRepeat"
        );
        assert_eq!(
            AsyncNodeMapState::<_, i32, _, _>::new(
                SyncToAsync::new(AlwaysSucceed::<()>::new()),
                |_: i32| (),
                |()| 0i32,
            )
            .describe()
            .name,
            "AsyncNodeMapState"
        );
        assert_eq!(
            AsyncIfThenElse::new(
                SyncToAsync::new(AlwaysSucceed::<()>::new()),
                SyncToAsync::new(AlwaysSucceed::<()>::new()),
                SyncToAsync::new(AlwaysFail::<()>::new()),
            )
            .describe()
            .children
            .len(),
            3
        );
        assert_eq!(
            AsyncSelector::<i32, i32>::new(vec![]).describe().name,
            "AsyncSelector"
        );
        assert_eq!(
            AsyncParallel::<i32, i32>::new(vec![], ParallelPolicy::RequireAll)
                .describe()
                .name,
            "AsyncParallel"
        );
        assert_eq!(
            ConcurrentAsyncParallel::<i32, i32>::new(vec![], ParallelPolicy::RequireAll)
                .describe()
                .name,
            "ConcurrentAsyncParallel"
        );
        assert_eq!(
            ConcurrentAsyncRace::<i32, i32>::new(vec![]).describe().name,
            "ConcurrentAsyncRace"
        );

        #[cfg(feature = "async")]
        {
            use xform::AsyncTimeout;
            let timed = AsyncTimeout::new(
                SyncToAsync::new(AlwaysSucceed::<()>::new()),
                Duration::from_millis(50),
            );
            assert_eq!(timed.describe().name, "AsyncTimeout");
            assert_eq!(timed.describe().children[0].name, "SyncToAsync");
        }
    }

    #[cfg(feature = "schema")]
    #[test]
    fn descriptor_serde_roundtrip_and_schemars_params_schema() {
        #[derive(schemars::JsonSchema)]
        #[allow(dead_code)]
        struct ThresholdConfig {
            min_value: f64,
            strict: bool,
        }

        let desc = Descriptor::new("threshold_filter", NodeKind::Stateless)
            .with_diagnostic_input("f64")
            .with_diagnostic_output("f64")
            .with_schema_for::<ThresholdConfig>()
            .with_children(vec![Descriptor::new("inner", NodeKind::Stateful)]);

        let schema = desc
            .params_schema
            .as_ref()
            .expect("params_schema should be populated");
        assert_eq!(schema["title"], "ThresholdConfig");
        assert!(schema["properties"]["min_value"].is_object());
        assert!(schema["properties"]["strict"].is_object());

        let json = serde_json::to_string(&desc).expect("Descriptor should serialize to JSON");
        let roundtrip: Descriptor =
            serde_json::from_str(&json).expect("Descriptor should deserialize from JSON");
        assert_eq!(roundtrip, desc);
    }

    #[cfg(feature = "derive")]
    #[test]
    fn derive_describe_supports_defaults_attributes_generics_and_config_schema() {
        #[derive(Describe)]
        struct DefaultLeaf;

        let d0 = DefaultLeaf.describe();
        assert_eq!(d0.name, "DefaultLeaf");
        assert_eq!(d0.kind, NodeKind::Stateless);
        assert!(d0.children.is_empty());

        #[derive(Describe)]
        #[describe(kind = "Stateful", name = "battery_monitor")]
        struct BatteryMonitor<T> {
            _marker: PhantomData<T>,
        }

        let d1 = BatteryMonitor::<f32> {
            _marker: PhantomData,
        }
        .describe();
        assert_eq!(d1.name, "battery_monitor");
        assert_eq!(d1.kind, NodeKind::Stateful);

        #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
        #[allow(dead_code)]
        struct LimiterConfig {
            max_per_sec: u32,
        }

        #[derive(Describe)]
        #[describe(kind = "Decorator", name = "rate_limiter", config = "LimiterConfig")]
        struct RateLimiter;

        let d2 = RateLimiter.describe();
        assert_eq!(d2.name, "rate_limiter");
        assert_eq!(d2.kind, NodeKind::Decorator);

        #[cfg(feature = "schema")]
        {
            let schema = d2
                .params_schema
                .as_ref()
                .expect("config attribute should populate params_schema when schema is enabled");
            assert_eq!(schema["title"], "LimiterConfig");
            assert!(schema["properties"]["max_per_sec"].is_object());
        }
    }
}

mod phase4_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use xform::prelude::*;

    // ---- Task 1: XformError & try_new constructors ----

    #[test]
    fn xform_error_display_and_std_error_and_try_new() {
        assert_eq!(
            BatchDriver::try_new(vec![1, 2, 3], 0).unwrap_err(),
            XformError::InvalidBatchSize
        );
        let batch = BatchDriver::try_new(vec![1, 2, 3, 4, 5], 2).expect("valid batch size");
        assert_eq!(
            batch.run_batched(Collect::new()),
            vec![vec![1, 2], vec![3, 4], vec![5]]
        );

        assert_eq!(Chunk::try_new(0).unwrap_err(), XformError::InvalidChunkSize);
        assert_eq!(Chunk::try_new(3).expect("valid chunk").size(), 3);

        assert_eq!(
            Window::try_new(0).unwrap_err(),
            XformError::InvalidWindowSize
        );
        assert_eq!(Window::try_new(2).expect("valid window").size(), 2);

        let empty_err =
            Parallel::<i32, ()>::try_new(vec![], ParallelPolicy::RequireAll).unwrap_err();
        assert_eq!(empty_err, XformError::EmptyComposite);

        let threshold_err = Parallel::<i32, ()>::try_new(
            vec![Box::new(AlwaysSucceed::new()), Box::new(AlwaysFail::new())],
            ParallelPolicy::RequireN(3),
        )
        .unwrap_err();
        assert_eq!(
            threshold_err,
            XformError::InvalidThreshold {
                required: 3,
                total: 2,
            }
        );

        let valid_parallel = Parallel::<i32, ()>::try_new(
            vec![Box::new(AlwaysSucceed::new()), Box::new(AlwaysFail::new())],
            ParallelPolicy::RequireN(1),
        )
        .expect("valid parallel");
        assert_eq!(valid_parallel.init().len(), 2);

        // Verify Display + core::error::Error trait object compatibility.
        let errs: [&dyn core::error::Error; 5] = [
            &XformError::InvalidBatchSize,
            &XformError::InvalidChunkSize,
            &XformError::InvalidWindowSize,
            &XformError::InvalidThreshold {
                required: 4,
                total: 2,
            },
            &XformError::EmptyComposite,
        ];
        for e in errs {
            assert!(!e.to_string().is_empty());
        }
    }

    // ---- Task 2: New transducers & PartitionReducer ----

    #[test]
    fn chunk_flushes_remainder_and_handles_exact_empty_and_take() {
        let with_rem = transduce(Chunk::new(3).apply(Collect::new()), 1..=7);
        assert_eq!(with_rem, vec![vec![1, 2, 3], vec![4, 5, 6], vec![7]]);

        let exact = transduce(Chunk::new(2).apply(Collect::new()), 1..=4);
        assert_eq!(exact, vec![vec![1, 2], vec![3, 4]]);

        let empty: Vec<Vec<i32>> = transduce(Chunk::new(3).apply(Collect::new()), []);
        assert!(empty.is_empty());

        let early = transduce(Chunk::new(2).then(Take(1)).apply(Collect::new()), 1..=7);
        assert_eq!(early, vec![vec![1, 2]]);
    }

    #[test]
    fn dedupe_and_dedupe_by_without_clone() {
        let deduped = transduce(
            Dedupe::new().apply(Collect::new()),
            [1, 1, 2, 2, 2, 1, 3, 3],
        );
        assert_eq!(deduped, vec![1, 2, 1, 3]);

        // Non-Clone item proves DedupeBy does not clone values.
        #[derive(Debug, PartialEq, Eq)]
        struct Reading {
            sensor: u8,
            val: i32,
        }
        let readings = vec![
            Reading { sensor: 1, val: 10 },
            Reading { sensor: 1, val: 11 },
            Reading { sensor: 2, val: 20 },
            Reading { sensor: 1, val: 12 },
        ];
        let out = transduce(
            DedupeBy::new(|r: &Reading| r.sensor).apply(Collect::new()),
            readings,
        );
        assert_eq!(
            out,
            vec![
                Reading { sensor: 1, val: 10 },
                Reading { sensor: 2, val: 20 },
                Reading { sensor: 1, val: 12 },
            ]
        );
    }

    #[test]
    fn window_sliding_and_short_streams() {
        let wins = transduce(Window::new(3).apply(Collect::new()), 1..=5);
        assert_eq!(wins, vec![vec![1, 2, 3], vec![2, 3, 4], vec![3, 4, 5]]);

        let short = transduce(Window::new(4).apply(Collect::new()), 1..=3);
        assert!(short.is_empty());

        let single = transduce(Window::new(1).apply(Collect::new()), [10, 20]);
        assert_eq!(single, vec![vec![10], vec![20]]);
    }

    #[test]
    fn skip_skip_while_inspect_filter_map_and_enumerate() {
        let skipped = transduce(Skip(2).apply(Collect::new()), [10, 20, 30, 40]);
        assert_eq!(skipped, vec![30, 40]);

        let skipped_all = transduce(Skip::new(10).apply(Collect::new()), [1, 2]);
        assert!(skipped_all.is_empty());

        let sw = transduce(
            SkipWhile::new(|x: &i32| *x < 3).apply(Collect::new()),
            [1, 2, 3, 1, 4],
        );
        assert_eq!(sw, vec![3, 1, 4]);

        let mut observed = Vec::new();
        let piped = transduce(
            Inspect::new(|x: &i32| observed.push(*x))
                .then(FilterMap::new(|x: i32| (x % 2 == 0).then_some(x * 10)))
                .then(Enumerate::new())
                .apply(Collect::new()),
            1..=5,
        );
        assert_eq!(observed, vec![1, 2, 3, 4, 5]);
        assert_eq!(piped, vec![(0, 20), (1, 40)]);
    }

    #[test]
    fn partition_reducer_zero_clone_and_dual_done_termination() {
        // Non-Clone item proves zero-clone routing.
        #[derive(Debug, PartialEq, Eq)]
        struct Item(i32);

        let items = (1..=10).map(Item);
        let mut seen = 0usize;
        let part = PartitionReducer::new(
            |item: &Item| {
                seen += 1;
                item.0 % 2 == 0
            },
            Take(2).apply(Collect::new()),
            Take(1).apply(Collect::new()),
        );
        let (evens, odds) = transduce(part, items);
        assert_eq!(evens, vec![Item(2), Item(4)]);
        assert_eq!(odds, vec![Item(1)]);
        // 1 -> odds (done!), 2 -> evens (1), 3 -> odds skipped, 4 -> evens (done! both done => stop)
        assert_eq!(seen, 4);
    }

    // ---- Task 3: Reactive bridge & TimedInput ----

    #[test]
    fn transducer_reactive_default_and_custom_error_handler_and_early_done() {
        let pipeline = Map(|x: i32| x * 2).apply(Collect::new());
        let out = reactive_transduce(
            TransducerReactive::new(pipeline),
            [Ok(1), Ok(2), Err("boom"), Ok(3)],
        );
        assert_eq!(out, vec![2, 4]);

        let pipeline2 = Map(|x: i32| x * 2).apply(Collect::new());
        let recovered = reactive_transduce(
            TransducerReactive::with_on_error(pipeline2, |mut acc: Vec<i32>, err: &str| {
                if err == "boom" {
                    acc.push(-1);
                }
                acc
            }),
            [Ok(1), Ok(2), Err("boom"), Ok(3)],
        );
        assert_eq!(recovered, vec![2, 4, -1]);

        let early = reactive_transduce(
            TransducerReactive::<_, &str>::new(Take(2).apply(Collect::new())),
            [Ok(10), Ok(20), Ok(30), Err("never reached")],
        );
        assert_eq!(early, vec![10, 20]);
    }

    #[test]
    fn timed_input_debounce_and_throttle_are_pure_and_deterministic() {
        use TimedInput::{Tick, Value};

        let debounced = transduce(
            Debounce::new(2).apply(Collect::new()),
            [
                Value(1),
                Tick,
                Value(2),
                Tick,
                Tick, // emits 2
                Tick, // no pending value
                Value(3),
                Value(4),
                Tick, // only 1 tick; flushed in complete()
            ],
        );
        assert_eq!(debounced, vec![2, 4]);

        let zero_debounce = transduce(
            Debounce::new(0).apply(Collect::new()),
            [Value(1), Value(2), Tick, Value(3)],
        );
        assert_eq!(zero_debounce, vec![1, 2, 3]);

        let throttled = transduce(
            Throttle::new(2).apply(Collect::new()),
            [
                Value(1), // emit 1, cooldown=2
                Value(2), // suppressed
                Tick,     // cooldown=1
                Value(3), // suppressed
                Tick,     // cooldown=0
                Value(4), // emit 4, cooldown=2
                Value(5), // suppressed
                Tick,     // cooldown=1
                Tick,     // cooldown=0
                Tick,     // stays 0
                Value(6), // emit 6
            ],
        );
        assert_eq!(throttled, vec![1, 4, 6]);

        let zero_throttle = transduce(
            Throttle::new(0).apply(Collect::new()),
            [Value(10), Value(20)],
        );
        assert_eq!(zero_throttle, vec![10, 20]);
    }

    #[cfg(feature = "async")]
    #[tokio::test]
    async fn async_reactive_transduce_handles_ok_done_and_error() {
        use core::pin::Pin;
        use core::task::{Context, Poll};
        use std::collections::VecDeque;

        struct VecStream<T>(VecDeque<T>);
        impl<T: Unpin> futures_core::Stream for VecStream<T> {
            type Item = T;
            fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<T>> {
                Poll::Ready(self.0.pop_front())
            }
        }

        let stream = VecStream(VecDeque::from([Ok(1), Ok(2), Ok(3)]));
        let ok_res = async_reactive_transduce(
            TransducerReactive::<_, &str>::new(Map(|x: i32| x + 10).apply(Collect::new())),
            stream,
        )
        .await;
        assert_eq!(ok_res, vec![11, 12, 13]);

        let err_stream = VecStream(VecDeque::from([Ok(1), Err("fail"), Ok(2)]));
        let err_res = async_reactive_transduce(
            TransducerReactive::with_on_error(Collect::new(), |mut acc: Vec<i32>, _: &str| {
                acc.push(-99);
                acc
            }),
            err_stream,
        )
        .await;
        assert_eq!(err_res, vec![1, -99]);

        let done_stream = VecStream(VecDeque::from([Ok(1), Ok(2), Err("ignored")]));
        let done_res = async_reactive_transduce(
            TransducerReactive::<_, &str>::new(Take(1).apply(Collect::new())),
            done_stream,
        )
        .await;
        assert_eq!(done_res, vec![1]);
    }

    // ---- Task 4: Switch composite ----

    struct TrackedWait {
        ticks: usize,
        elapsed: usize,
        interrupts: Arc<AtomicUsize>,
        resets: Arc<AtomicUsize>,
        tag: &'static str,
    }

    impl Node<&'static str> for TrackedWait {
        type State = Vec<&'static str>;

        fn init(&self) -> Self::State {
            Vec::new()
        }

        fn step(&mut self, mut state: Self::State, _input: &'static str) -> Outcome<Self::State> {
            state.push(self.tag);
            if self.elapsed < self.ticks {
                self.elapsed += 1;
                Outcome::Running(state)
            } else {
                self.elapsed = 0;
                Outcome::Success(state)
            }
        }

        fn reset(&mut self) {
            self.elapsed = 0;
            self.resets.fetch_add(1, Ordering::SeqCst);
        }

        fn interrupt(&mut self) {
            self.interrupts.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn switch_routes_and_preempts_previous_running_branch_on_key_change() {
        let a_int = Arc::new(AtomicUsize::new(0));
        let a_rst = Arc::new(AtomicUsize::new(0));
        let d_int = Arc::new(AtomicUsize::new(0));
        let d_rst = Arc::new(AtomicUsize::new(0));

        let mut sw = Switch::new(|_s: &Vec<&'static str>, stim: &&'static str| *stim)
            .case(
                "a",
                TrackedWait {
                    ticks: 2,
                    elapsed: 0,
                    interrupts: Arc::clone(&a_int),
                    resets: Arc::clone(&a_rst),
                    tag: "A",
                },
            )
            .case(
                "b",
                action(|mut s: Vec<&'static str>, _| {
                    s.push("B");
                    Outcome::Success(s)
                }),
            )
            .with_default(TrackedWait {
                ticks: 2,
                elapsed: 0,
                interrupts: Arc::clone(&d_int),
                resets: Arc::clone(&d_rst),
                tag: "DEFAULT",
            });

        let s = sw.init();
        // Tick 1: "a" starts running
        let Outcome::Running(s) = sw.step(s, "a") else {
            panic!("expected Running");
        };
        assert_eq!(a_int.load(Ordering::SeqCst), 0);

        // Tick 2: key switches to "b" -> "a" is interrupted & reset
        let Outcome::Success(s) = sw.step(s, "b") else {
            panic!("expected Success");
        };
        assert_eq!(a_int.load(Ordering::SeqCst), 1);
        assert_eq!(a_rst.load(Ordering::SeqCst), 1);

        // Tick 3: unknown key -> default starts running
        let Outcome::Running(s) = sw.step(s, "unknown") else {
            panic!("expected Running from default");
        };
        assert_eq!(d_int.load(Ordering::SeqCst), 0);

        // Tick 4: key switches back to "a" -> default is interrupted & reset
        let Outcome::Running(s) = sw.step(s, "a") else {
            panic!("expected Running from a");
        };
        assert_eq!(d_int.load(Ordering::SeqCst), 1);
        assert_eq!(d_rst.load(Ordering::SeqCst), 1);
        assert_eq!(s, vec!["A", "B", "DEFAULT", "A"]);

        // Switch without default fails on unmatched key and preempts running case.
        let mut sw_no_default = Switch::new(|_s: &(), stim: &u8| *stim).case(1u8, Wait::new(2));
        assert_eq!(sw_no_default.step((), 1), Outcome::Running(()));
        assert_eq!(sw_no_default.step((), 99), Outcome::Failure(()));
    }

    // ---- Task 5: Macros, Tracing, Prelude, Describe & Debug ----

    #[test]
    fn composite_macros_handle_heterogeneous_children_and_empty() {
        let mut seq: Sequence<i32, i32> = sequence![
            condition(|x: &i32| *x > 0),
            action(|s: i32, x: i32| Outcome::Success(s + x)),
            AlwaysSucceed::new(),
        ];
        assert_eq!(seq.step(1, 4), Outcome::Success(5));
        assert_eq!(seq.step(1, -1), Outcome::Failure(1));

        let mut empty_seq: Sequence<i32, ()> = sequence![];
        assert_eq!(empty_seq.step((), 0), Outcome::Success(()));

        let mut rseq: ReactiveSequence<i32, ()> =
            reactive_sequence![condition(|x: &i32| *x > 0), Wait::new(1)];
        assert_eq!(rseq.step((), 1), Outcome::Running(()));
        assert_eq!(rseq.step((), -1), Outcome::Failure(()));

        let mut sel: Selector<i32, i32> = selector![
            condition(|x: &i32| *x > 10),
            action(|s: i32, x: i32| Outcome::Success(s + x)),
        ];
        assert_eq!(sel.step(0, 5), Outcome::Success(5));

        let mut rsel: ReactiveSelector<i32, ()> =
            reactive_selector![condition(|x: &i32| *x > 10), Wait::new(1)];
        assert_eq!(rsel.step((), 1), Outcome::Running(()));
        assert_eq!(rsel.step((), 20), Outcome::Success(()));

        let mut par: Parallel<i32, ()> = parallel![
            ParallelPolicy::RequireAll;
            condition(|x: &i32| *x > 0),
            AlwaysSucceed::new(),
        ];
        let states = par.init();
        assert_eq!(par.step(states, 1), Outcome::Success(vec![(), ()]));
    }

    #[cfg(feature = "tracing")]
    #[test]
    fn traced_node_and_reducer_forward_execution() {
        let mut node = Traced::new("add_step", action(|s: i32, x: i32| Outcome::Success(s + x)));
        assert_eq!(node.name(), "add_step");
        let s = node.init();
        assert_eq!(node.step(s, 7), Outcome::Success(7));
        node.reset();
        node.interrupt();
        let _inner = node.into_inner();

        let pipeline = TracedReducer::new("double_sum", Map(|x: i32| x * 2).apply(Collect::new()));
        assert_eq!(pipeline.name(), "double_sum");
        let res = transduce(pipeline, [1, 2, 3]);
        assert_eq!(res, vec![2, 4, 6]);
    }

    #[cfg(all(feature = "tracing", feature = "async-nodes"))]
    #[tokio::test]
    async fn async_traced_forwards_execution() {
        let mut node = AsyncTraced::new(
            "async_add",
            SyncToAsync::new(action(|s: i32, x: i32| Outcome::Success(s + x))),
        );
        assert_eq!(node.name(), "async_add");
        let s = node.init().await;
        assert_eq!(node.step(s, 9).await, Outcome::Success(9));
        node.reset().await;
        node.interrupt().await;
        let _inner = node.into_inner();
    }

    #[cfg(feature = "describe")]
    #[test]
    fn describe_impls_for_phase4_types() {
        assert_eq!(Chunk::new(2).describe().name, "Chunk");
        assert_eq!(Dedupe::new().describe().name, "Dedupe");
        assert_eq!(
            DedupeBy::<_, i32>::new(|x: &i32| *x).describe().name,
            "DedupeBy"
        );
        assert_eq!(Window::new(2).describe().name, "Window");
        assert_eq!(Skip(1).describe().name, "Skip");
        assert_eq!(
            SkipWhile::new(|x: &i32| *x < 0).describe().name,
            "SkipWhile"
        );
        assert_eq!(Inspect::new(|_: &i32| {}).describe().name, "Inspect");
        assert_eq!(
            FilterMap::new(|x: i32| Some(x)).describe().name,
            "FilterMap"
        );
        assert_eq!(Enumerate::new().describe().name, "Enumerate");
        assert_eq!(Debounce::new(2).describe().name, "Debounce");
        assert_eq!(Throttle::new(2).describe().name, "Throttle");

        let part = PartitionReducer::new(|x: &i32| *x > 0, Collect::<i32>::new(), Count::new());
        let p_desc = part.describe();
        assert_eq!(p_desc.name, "PartitionReducer");
        assert_eq!(p_desc.kind, NodeKind::FanOut);
        assert_eq!(p_desc.children.len(), 2);

        let rx =
            TransducerReactive::<_, &str>::new(Chunk::new(2).apply(Collect::<Vec<i32>>::new()));
        let rx_desc = rx.describe();
        assert_eq!(rx_desc.name, "TransducerReactive");
        assert_eq!(rx_desc.children[0].name, "Chunk");

        let sw = Switch::new(|_: &(), x: &i32| *x)
            .case(1, AlwaysSucceed::new())
            .with_default(AlwaysFail::new());
        let sw_desc = sw.describe();
        assert_eq!(sw_desc.name, "Switch");
        assert_eq!(sw_desc.kind, NodeKind::Composite);
        assert_eq!(sw_desc.children.len(), 2);

        #[cfg(feature = "tracing")]
        {
            let traced = Traced::new("t", AlwaysSucceed::<()>::new());
            assert_eq!(traced.describe().name, "Traced");
            let tr_red = TracedReducer::new("r", Collect::<i32>::new());
            assert_eq!(tr_red.describe().name, "TracedReducer");
        }
    }

    #[test]
    fn debug_impls_on_public_types() {
        assert!(format!("{:?}", Chunk::new(2)).contains("Chunk"));
        assert!(format!("{:?}", Window::new(3)).contains("Window"));
        assert!(format!("{:?}", Dedupe::new()).contains("Dedupe"));
        assert!(format!("{:?}", DedupeBy::<_, i32>::new(|x: &i32| *x)).contains("DedupeBy"));
        assert!(format!("{:?}", Map(|x: i32| x + 1)).contains("Map"));
        assert!(format!("{:?}", Filter(|x: &i32| *x > 0)).contains("Filter"));
        assert!(
            format!(
                "{:?}",
                PartitionReducer::new(|x: &i32| *x > 0, Collect::<i32>::new(), Count::new())
            )
            .contains("PartitionReducer")
        );
        assert!(format!("{:?}", Debounce::new(2)).contains("Debounce"));
        assert!(format!("{:?}", Throttle::new(2)).contains("Throttle"));
        assert!(
            format!(
                "{:?}",
                TransducerReactive::<_, ()>::new(Collect::<i32>::new())
            )
            .contains("TransducerReactive")
        );
        let seq: Sequence<i32, ()> = sequence![AlwaysSucceed::new()];
        assert!(format!("{seq:?}").contains("Sequence"));
        let sw = Switch::new(|_: &(), x: &i32| *x).case(1, AlwaysSucceed::new());
        assert!(format!("{sw:?}").contains("Switch"));
    }
}
