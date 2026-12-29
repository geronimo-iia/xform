//! `chunk_timeout` direct API tests (compile under default features).

use core::ops::ControlFlow;
use std::time::Duration;

use xform::{AsyncTransducer, StepFlow, xform};

#[tokio::test]
async fn chunk_timeout_arms_clears_and_polls_directly() {
    let mut pipe = xform!(u32 {
        chunk_timeout(3, Duration::from_millis(50)) =>
    });

    // Empty pipeline has no armed deadline.
    assert!(pipe.next_deadline().is_none());

    let mut emitted = Vec::new();
    let flow = pipe
        .push_async(1, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(flow, StepFlow::Continue);
    assert_eq!(emitted, Vec::<Vec<u32>>::new());

    // First item armed a deadline.
    let d1 = pipe.next_deadline().expect("deadline armed on 0 -> 1");

    // Second item keeps the original deadline (0 -> 1 only).
    let flow = pipe
        .push_async(2, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(flow, StepFlow::Continue);
    assert_eq!(pipe.next_deadline(), Some(d1));

    // Polling before deadline does not flush.
    let before = d1.checked_sub(Duration::from_millis(1)).unwrap_or(d1);
    if before < d1 {
        let _ = pipe
            .poll_timeout_async(before, |batch| {
                emitted.push(batch);
                async { Ok(ControlFlow::Continue(())) }
            })
            .await
            .unwrap();
        assert_eq!(emitted, Vec::<Vec<u32>>::new());
        assert_eq!(pipe.next_deadline(), Some(d1));
    }

    // Third item hits full batch size -> emits immediately and clears deadline.
    let _ = pipe
        .push_async(3, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(emitted, vec![vec![1, 2, 3]]);
    assert!(pipe.next_deadline().is_none());

    // Buffer a partial batch and flush via `poll_timeout_async` at `deadline`.
    let _ = pipe
        .push_async(10, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    let d2 = pipe.next_deadline().expect("deadline re-armed on 0 -> 1");
    let _ = pipe
        .poll_timeout_async(d2, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(emitted, vec![vec![1, 2, 3], vec![10]]);
    assert!(pipe.next_deadline().is_none());

    // Still usable after mid-stream timeout flush; final `flush_async` drains remainder.
    let _ = pipe
        .push_async(20, |batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert!(pipe.next_deadline().is_some());
    let _ = pipe
        .flush_async(|batch| {
            emitted.push(batch);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(emitted, vec![vec![1, 2, 3], vec![10], vec![20]]);
    assert!(pipe.next_deadline().is_none());
}

#[test]
#[should_panic(expected = "chunk_timeout(n, dur) requires n > 0")]
fn chunk_timeout_zero_panics() {
    let _ = xform!(u32 {
        chunk_timeout(0, Duration::from_millis(10)) =>
    });
}

#[tokio::test]
async fn chunk_timeout_min_deadline_forwarded_through_then_and_pipe() {
    let first = xform!(u32 {
        chunk_timeout(2, Duration::from_millis(200)) =>
    });
    let second = xform!(Vec<u32> {
        chunk_timeout(3, Duration::from_millis(50)) =>
    });
    let mut composed = first.then_async(second);
    assert!(composed.next_deadline().is_none());

    let mut out = Vec::new();
    // Push 2 items -> first emits full batch [1, 2] into second (arms 50ms deadline on second).
    for v in [1_u32, 2] {
        let _ = composed
            .push_async(v, |b| {
                out.push(b);
                async { Ok(ControlFlow::Continue(())) }
            })
            .await
            .unwrap();
    }
    let second_dl = composed.next_deadline().expect("second stage armed");

    // Push 1 more item -> arms 200ms deadline on first. Minimum should still be second's 50ms.
    let _ = composed
        .push_async(3, |b| {
            out.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(composed.next_deadline(), Some(second_dl));

    // Expire second's deadline -> flushes [[1, 2]], leaving first's later deadline active.
    let _ = composed
        .poll_timeout_async(second_dl, |b| {
            out.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(out, vec![vec![vec![1, 2]]]);
    let first_dl = composed.next_deadline().expect("first stage still armed");
    assert!(first_dl >= second_dl);

    // Also verify `pipe_async(sub)` inside `xform!`.
    let sub = xform!(u32 {
        chunk_timeout(4, Duration::from_millis(25)) =>
    });
    let mut piped = xform!(u32 {
        map(|x| x + 1) =>
        pipe_async(sub) =>
    });
    let mut piped_out = Vec::new();
    let _ = piped
        .push_async(9, |b| {
            piped_out.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    let pdl = piped.next_deadline().expect("piped chunk_timeout armed");
    let _ = piped
        .poll_timeout_async(pdl + Duration::from_millis(1), |b| {
            piped_out.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(piped_out, vec![vec![10]]);
    assert!(piped.next_deadline().is_none());
}

#[tokio::test]
async fn chunk_timeout_one_zero_duration_and_double_flush() {
    // `chunk_timeout(1, dur)` emits immediately and never leaves a deadline armed.
    let mut single = xform!(u32 {
        chunk_timeout(1, Duration::from_secs(60)) =>
    });
    let mut out = Vec::new();
    let _ = single
        .push_async(7, |b| {
            out.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(out, vec![vec![7]]);
    assert!(single.next_deadline().is_none());

    // `chunk_timeout(n, Duration::ZERO)` expires immediately on `poll_timeout_async`.
    let mut zero_dur = xform!(u32 {
        chunk_timeout(4, Duration::ZERO) =>
    });
    let mut zout = Vec::new();
    let _ = zero_dur
        .push_async(9, |b| {
            zout.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    let dl = zero_dur.next_deadline().expect("deadline armed");
    let _ = zero_dur
        .poll_timeout_async(dl, |b| {
            zout.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(zout, vec![vec![9]]);
    assert!(zero_dur.next_deadline().is_none());

    // Double `flush_async` is idempotent.
    let _ = zero_dur
        .push_async(11, |b| {
            zout.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    let _ = zero_dur
        .flush_async(|b| {
            zout.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    let _ = zero_dur
        .flush_async(|b| {
            zout.push(b);
            async { Ok(ControlFlow::Continue(())) }
        })
        .await
        .unwrap();
    assert_eq!(zout, vec![vec![9], vec![11]]);
}
