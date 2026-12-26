mod common;

use common::CollectReactive;
#[cfg(feature = "async")]
use xform::reactive::async_reactive_transduce;
use xform::reactive::{Reaction, ReactiveStep, reactive_transduce};
use xform::{
    BtDrivePolicy, BtReactive, BtReducer, Collect, Condition, Debounce, Filter, Map, Node, Outcome,
    Sequence, Take, Throttle, TimedInput, Transducer, TransducerExt, TransducerReactive, UnitError,
    UnitResult, UnitStep, Wait, YieldToken, action, transduce,
};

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
    let mut reactive_err = BtReactive::new(make_node(), |s: &i32| Some(format!("failed at {s}")));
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
