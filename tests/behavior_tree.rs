mod common;

use core::time::Duration;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::{
    AddToState, AlwaysFail, AlwaysFailNode, AlwaysSucceedNode, ImmediateSuccessCounter,
    InterruptOnSecondTick, InterruptOnce, MockClock, TrackedTask,
};
use xform::prelude::*;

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

#[test]
fn force_success_and_force_failure_preserve_running_and_interrupted() {
    use xform::{AlwaysFail as LeafFail, AlwaysSucceed as LeafSucceed};

    let mut fs_fail = ForceSuccess::new(LeafFail::<i32>::new());
    assert_eq!(fs_fail.step(7, 0), Outcome::Success(7));

    let mut fs_ok = ForceSuccess::new(LeafSucceed::<i32>::new());
    assert_eq!(fs_ok.step(7, 0), Outcome::Success(7));

    let mut fs_int = ForceSuccess::new(InterruptOnce { done: false });
    assert_eq!(fs_int.step(1, 0), Outcome::Running(1));
    assert_eq!(fs_int.step(1, 0), Outcome::Interrupted(1));

    let mut ff_ok = ForceFailure::new(LeafSucceed::<i32>::new());
    assert_eq!(ff_ok.step(9, 0), Outcome::Failure(9));

    let mut ff_fail = ForceFailure::new(LeafFail::<i32>::new());
    assert_eq!(ff_fail.step(9, 0), Outcome::Failure(9));

    let mut ff_int = ForceFailure::new(InterruptOnce { done: false });
    assert_eq!(ff_int.step(2, 0), Outcome::Running(2));
    assert_eq!(ff_int.step(2, 0), Outcome::Interrupted(2));
}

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

#[test]
fn repeat_times_and_forever() {
    use xform::AlwaysSucceed as LeafSucceed;

    let mut rep0 = Repeat::times(LeafSucceed::<i32>::new(), 0);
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
    use xform::AlwaysSucceed as LeafSucceed;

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
    let mut retry0 = Retry::times(LeafSucceed::<i32>::new(), 0);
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
    use xform::AlwaysSucceed as LeafSucceed;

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
    let mut rw_int = RepeatWhile::new(LeafSucceed::<i32>::new(), InterruptOnce { done: false });
    assert_eq!(rw_int.step(0, 0), Outcome::Running(0));
    assert_eq!(rw_int.step(0, 0), Outcome::Interrupted(0));
}

#[test]
fn if_then_else_tracks_active_branch_and_does_not_fall_through_on_then_failure() {
    use xform::{AlwaysFail as LeafFail, AlwaysSucceed as LeafSucceed};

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
        LeafSucceed::<i32>::new(),
        LeafFail::<i32>::new(),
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

#[test]
fn composite_macros_handle_heterogeneous_children_and_empty() {
    use xform::AlwaysSucceed as LeafSucceed;

    let mut seq: Sequence<i32, i32> = sequence![
        condition(|x: &i32| *x > 0),
        action(|s: i32, x: i32| Outcome::Success(s + x)),
        LeafSucceed::new(),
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
        LeafSucceed::new(),
    ];
    let states = par.init();
    assert_eq!(par.step(states, 1), Outcome::Success(vec![(), ()]));
}
