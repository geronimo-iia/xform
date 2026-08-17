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
    fn init(&self) -> () {
        ()
    }
    fn step(&mut self, s: (), _: i32) -> Outcome<()> {
        Outcome::Success(s)
    }
}

struct AlwaysFailNode;
impl Node<i32> for AlwaysFailNode {
    type State = ();
    fn init(&self) -> () {
        ()
    }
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
    assert!(inv.step(inv.init(), 0).is_failure());
}

#[test]
fn inverter_flips_failure_to_success() {
    let mut inv = Inverter::new(AlwaysFailNode);
    assert!(inv.step(inv.init(), 0).is_success());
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
    let out = adapted.step(adapted.init(), 5);
    assert!(out.is_success());
}

// ---- Interruption tests ----

struct InterruptOnSecondTick {
    ticked: bool,
}

impl Node<i32> for InterruptOnSecondTick {
    type State = ();
    fn init(&self) -> () {
        ()
    }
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
    let s0 = seq.init();
    let s1 = seq.step(s0, 0);
    assert!(s1.is_running());
    let s2 = seq.step(s1.take_state(), 0);
    assert!(s2.is_interrupted());
}

#[test]
fn selector_propagates_interrupted() {
    let mut sel: Selector<i32, ()> =
        Selector::new(vec![Box::new(InterruptOnSecondTick { ticked: false })]);
    let s0 = sel.init();
    let s1 = sel.step(s0, 0);
    assert!(s1.is_running());
    let s2 = sel.step(s1.take_state(), 0);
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
    let s0 = inv.init();
    let _ = inv.step(s0, 0); // tick 1: Running
    let s2 = inv.step(inv.init(), 0); // tick 2: Interrupted (not flipped)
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

    #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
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
        #[async_trait::async_trait]
        impl AsyncNode<()> for CountStep {
            type State = ();
            async fn init(&self) -> () {
                ()
            }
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
        sched.enqueue(42, token, |s| UnitResult::Silent(s));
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
