use xform::{SimpleScheduler, UnitError, UnitResult, YieldToken};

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

#[test]
fn yield_token_not_ready_until_resumed() {
    let (token, handle) = YieldToken::new();
    assert!(!token.is_ready());
    handle.resume();
    assert!(token.is_ready());
}

#[test]
fn yield_token_resume_two_phase_step() {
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
