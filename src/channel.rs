//! Tokio bounded channel driver ([`run_channel`]) with biased [`CancellationToken`] preemption
//! and deadline-driven `chunk_timeout` flushing.

use core::future::pending;
use core::ops::ControlFlow;
use std::time::Instant;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::traits::{AsyncTransducer, StepFlow};

/// Structured termination reason returned by [`run_channel`] / [`AsyncTransducer::run_channel`].
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum StopReason {
    /// Upstream channel closed (`rx.recv() == None`) and all buffered state flushed cleanly.
    UpstreamClosed,
    /// An internal stage (such as `take` or `take_while`) completed early and downstream stages
    /// flushed cleanly.
    ShortCircuited,
    /// An error `Err(e)` occurred and was forwarded (best-effort) to `tx`; pipeline halted.
    Failed,
    /// Downstream receiver dropped (`tx.send` failed); pipeline halted without wasted work.
    DownstreamClosed,
    /// [`CancellationToken`] fired; in-flight futures were preempted immediately without blocking
    /// on `tx`.
    Cancelled,
}

enum LoopEvent<In> {
    Cancelled,
    Timeout(Instant),
    Item(Option<In>),
}

#[inline]
async fn send_item<Out, Err>(
    tx: &mpsc::Sender<Result<Out, Err>>,
    item: Out,
) -> Result<ControlFlow<()>, Err> {
    if tx.send(Ok(item)).await.is_ok() {
        Ok(ControlFlow::Continue(()))
    } else {
        Ok(ControlFlow::Break(()))
    }
}

async fn send_err_or_cancel<Out, Err>(
    tx: &mpsc::Sender<Result<Out, Err>>,
    err: Err,
    cancel: &CancellationToken,
) -> StopReason {
    tokio::select! {
        biased;
        () = cancel.cancelled() => StopReason::Cancelled,
        _ = tx.send(Err(err)) => StopReason::Failed,
    }
}

async fn flush_to_channel<T, In>(
    transducer: &mut T,
    tx: &mpsc::Sender<Result<T::Out, T::Err>>,
    cancel: &CancellationToken,
    success_reason: StopReason,
) -> StopReason
where
    T: AsyncTransducer<In>,
{
    let flush_res = tokio::select! {
        biased;
        () = cancel.cancelled() => return StopReason::Cancelled,
        res = transducer.flush_async(|out| send_item(tx, out)) => res,
    };

    match flush_res {
        Ok(StepFlow::SinkClosed) => StopReason::DownstreamClosed,
        Ok(StepFlow::Continue | StepFlow::SourceDone) => success_reason,
        Err(err) => send_err_or_cancel(tx, err, cancel).await,
    }
}

/// Drives an [`AsyncTransducer`] from a bounded upstream [`mpsc::Receiver`] into a bounded
/// downstream [`mpsc::Sender`] under cooperative [`CancellationToken`] preemption.
///
/// The event loop uses `biased; tokio::select!` prioritizing:
/// 1. `cancel.cancelled()` — immediate preemption even under saturated channels,
/// 2. `tokio::time::sleep_until` when [`AsyncTransducer::next_deadline`] is `Some(_)`,
/// 3. `rx.recv()`.
///
/// In-flight `push_async`, `poll_timeout_async`, and `flush_async` futures are raced directly
/// against `cancel.cancelled()`, ensuring slow async stages and stalled bounded `tx` sends abort
/// immediately on cancellation.
///
/// # Example
///
/// ```
/// # let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
/// # rt.block_on(async {
/// use tokio::sync::mpsc;
/// use tokio_util::sync::CancellationToken;
/// use xform::{AsyncTransducer, StopReason, xform};
///
/// let pipe = xform!(u32 {
///     map(|x| x * 10) =>
///     chunk(2) =>
/// });
///
/// let (in_tx, in_rx) = mpsc::channel(8);
/// let (out_tx, mut out_rx) = mpsc::channel(8);
/// for v in [1, 2, 3] {
///     in_tx.send(v).await.unwrap();
/// }
/// drop(in_tx);
///
/// let reason = pipe.run_channel(in_rx, out_tx, CancellationToken::new()).await;
/// assert_eq!(reason, StopReason::UpstreamClosed);
/// assert_eq!(out_rx.recv().await, Some(Ok(vec![10, 20])));
/// assert_eq!(out_rx.recv().await, Some(Ok(vec![30])));
/// assert_eq!(out_rx.recv().await, None);
/// # });
/// ```
pub async fn run_channel<T, In>(
    mut transducer: T,
    mut rx: mpsc::Receiver<In>,
    tx: mpsc::Sender<Result<T::Out, T::Err>>,
    cancel: CancellationToken,
) -> StopReason
where
    T: AsyncTransducer<In>,
    In: Send,
{
    loop {
        let deadline = transducer.next_deadline();
        let event = tokio::select! {
            biased;
            () = cancel.cancelled() => LoopEvent::Cancelled,
            () = async {
                if let Some(dl) = deadline {
                    tokio::time::sleep_until(tokio::time::Instant::from_std(dl)).await;
                } else {
                    pending::<()>().await;
                }
            }, if deadline.is_some() => {
                let now = tokio::time::Instant::now().into_std();
                let effective_now = deadline.map_or(now, |dl| now.max(dl));
                LoopEvent::Timeout(effective_now)
            }
            maybe_item = rx.recv() => LoopEvent::Item(maybe_item),
        };

        match event {
            LoopEvent::Cancelled => return StopReason::Cancelled,
            LoopEvent::Timeout(now) => {
                let step_res = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return StopReason::Cancelled,
                    res = transducer.poll_timeout_async(now, |out| send_item(&tx, out)) => res,
                };
                match step_res {
                    Ok(StepFlow::Continue) => {}
                    Ok(StepFlow::SourceDone) => {
                        return flush_to_channel(
                            &mut transducer,
                            &tx,
                            &cancel,
                            StopReason::ShortCircuited,
                        )
                        .await;
                    }
                    Ok(StepFlow::SinkClosed) => return StopReason::DownstreamClosed,
                    Err(err) => return send_err_or_cancel(&tx, err, &cancel).await,
                }
            }
            LoopEvent::Item(None) => {
                return flush_to_channel(&mut transducer, &tx, &cancel, StopReason::UpstreamClosed)
                    .await;
            }
            LoopEvent::Item(Some(item)) => {
                let step_res = tokio::select! {
                    biased;
                    () = cancel.cancelled() => return StopReason::Cancelled,
                    res = transducer.push_async(item, |out| send_item(&tx, out)) => res,
                };
                match step_res {
                    Ok(StepFlow::Continue) => {}
                    Ok(StepFlow::SourceDone) => {
                        return flush_to_channel(
                            &mut transducer,
                            &tx,
                            &cancel,
                            StopReason::ShortCircuited,
                        )
                        .await;
                    }
                    Ok(StepFlow::SinkClosed) => return StopReason::DownstreamClosed,
                    Err(err) => return send_err_or_cancel(&tx, err, &cancel).await,
                }
            }
        }
    }
}
