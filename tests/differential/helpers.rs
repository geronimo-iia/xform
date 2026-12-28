use alloc::vec::Vec;
use core::fmt::Debug;
use core::future::{Future, ready};
use core::ops::ControlFlow;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

use xform::{AsyncTransducer, StepFlow, SyncTransducer};

/// Minimal `#![no_std]` single-pass executor for ready futures.
pub fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut fut = pin!(fut);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("expected immediate Poll::Ready in no_std ready executor"),
    }
}

/// Runs a pipeline factory across all 4 drivers (`into_iter_sync`, `drive_sync`,
/// manual `push_sync + flush_sync`, and `push_async + flush_async`) and asserts
/// exact bit-for-bit output and error sequence equality.
pub fn assert_all_four_drivers_eq<In, Out, Err, P, Make>(
    label: &str,
    input: &[In],
    make_pipe: Make,
) -> Vec<Result<Out, Err>>
where
    In: Clone + Send + Debug,
    Out: PartialEq + Debug + Send,
    Err: PartialEq + Debug + Send,
    P: SyncTransducer<In, Out = Out, Err = Err> + AsyncTransducer<In, Out = Out, Err = Err>,
    Make: Fn() -> P,
{
    // 1. External pull: `into_iter_sync`
    let mut iter = make_pipe().into_iter_sync(input.iter().cloned());
    let mut seq_iter = Vec::new();
    for item in iter.by_ref() {
        seq_iter.push(item);
    }
    assert_eq!(
        iter.next(),
        None,
        "{label}: into_iter_sync must remain fused (None) after completion"
    );

    // 2. Internal pull: `drive_sync`
    let mut drive_pipe = make_pipe();
    let mut seq_drive = Vec::new();
    if let Err(err) = drive_pipe.drive_sync(input.iter().cloned(), |item| {
        seq_drive.push(Ok(item));
        Ok(ControlFlow::Continue(()))
    }) {
        seq_drive.push(Err(err));
    }

    // 3. Manual sync push: `push_sync` + `flush_sync`
    let mut sync_pipe = make_pipe();
    let mut seq_manual_sync = Vec::new();
    let mut halted_without_flush = false;
    for val in input.iter().cloned() {
        match sync_pipe.push_sync(val, |item| {
            seq_manual_sync.push(Ok(item));
            Ok(ControlFlow::Continue(()))
        }) {
            Ok(StepFlow::Continue) => {}
            Ok(StepFlow::SourceDone) => break,
            Ok(StepFlow::SinkClosed) => {
                halted_without_flush = true;
                break;
            }
            Err(err) => {
                seq_manual_sync.push(Err(err));
                halted_without_flush = true;
                break;
            }
        }
    }
    if !halted_without_flush
        && let Err(err) = sync_pipe.flush_sync(|item| {
            seq_manual_sync.push(Ok(item));
            Ok(ControlFlow::Continue(()))
        })
    {
        seq_manual_sync.push(Err(err));
    }

    // 4. Manual async push: `push_async` + `flush_async`
    let mut async_pipe = make_pipe();
    let mut seq_async = Vec::new();
    block_on_ready(async {
        let mut halted = false;
        for val in input.iter().cloned() {
            match async_pipe
                .push_async(val, |item| {
                    seq_async.push(Ok(item));
                    ready(Ok(ControlFlow::Continue(())))
                })
                .await
            {
                Ok(StepFlow::Continue) => {}
                Ok(StepFlow::SourceDone) => break,
                Ok(StepFlow::SinkClosed) => {
                    halted = true;
                    break;
                }
                Err(err) => {
                    seq_async.push(Err(err));
                    halted = true;
                    break;
                }
            }
        }
        if !halted
            && let Err(err) = async_pipe
                .flush_async(|item| {
                    seq_async.push(Ok(item));
                    ready(Ok(ControlFlow::Continue(())))
                })
                .await
        {
            seq_async.push(Err(err));
        }
    });

    assert_eq!(
        seq_iter, seq_drive,
        "{label}: into_iter_sync != drive_sync on input {input:?}"
    );
    assert_eq!(
        seq_iter, seq_manual_sync,
        "{label}: into_iter_sync != push_sync+flush_sync on input {input:?}"
    );
    assert_eq!(
        seq_iter, seq_async,
        "{label}: into_iter_sync != push_async+flush_async on input {input:?}"
    );

    seq_iter
}
