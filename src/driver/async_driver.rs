//! Async drivers: `TokioChannelDriver`, `BoundedTokioChannelDriver`, and `StreamDriver` (feature `async`).
use futures_core::Stream;

use crate::driver::CancellationToken;
use crate::reducer::{Reducer, Step};

/// Async driver backed by `tokio::sync::mpsc::UnboundedReceiver`.
///
/// Does NOT implement `Driver` (sync trait) — provides `async fn run`, `run_batched`,
/// and `run_cancellable` directly. Terminates when the sender is dropped or `Step::Done`
/// is returned.
#[derive(Debug)]
pub struct TokioChannelDriver<A> {
    rx: tokio::sync::mpsc::UnboundedReceiver<A>,
}

impl<A> TokioChannelDriver<A> {
    /// Wrap an existing `UnboundedReceiver<A>` as a `TokioChannelDriver`.
    #[must_use]
    pub fn new(rx: tokio::sync::mpsc::UnboundedReceiver<A>) -> Self {
        TokioChannelDriver { rx }
    }

    /// Create an unbounded `(UnboundedSender<A>, TokioChannelDriver<A>)` pair.
    #[must_use]
    pub fn channel() -> (tokio::sync::mpsc::UnboundedSender<A>, Self) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        (tx, TokioChannelDriver { rx })
    }

    /// Drive `reducer` over incoming messages, consuming `self`.
    /// Terminates when the sender drops or `Step::Done` is returned.
    pub async fn run<R: Reducer<A>>(mut self, mut reducer: R) -> R::Result {
        let mut acc = reducer.init();
        while let Some(item) = self.rx.recv().await {
            match reducer.step(acc, item) {
                Step::Continue(a) => acc = a,
                Step::Done(a) => return reducer.complete(a),
            }
        }
        reducer.complete(acc)
    }

    /// Drive `reducer` by receiving up to `batch_size` available messages per wakeup via
    /// `recv_many`, amortizing async wakeup overhead while keeping a single reduction pass.
    ///
    /// # Panics
    ///
    /// Panics if `batch_size == 0`.
    pub async fn run_batched<R: Reducer<A>>(
        mut self,
        mut reducer: R,
        batch_size: usize,
    ) -> R::Result {
        assert!(batch_size > 0, "batch_size must be > 0");
        let mut acc = reducer.init();
        let mut buf = Vec::with_capacity(batch_size);
        while self.rx.recv_many(&mut buf, batch_size).await > 0 {
            for item in buf.drain(..) {
                match reducer.step(acc, item) {
                    Step::Continue(a) => acc = a,
                    Step::Done(a) => return reducer.complete(a),
                }
            }
        }
        reducer.complete(acc)
    }

    /// Drive `reducer` over incoming messages, stopping immediately when `token` is cancelled,
    /// the sender drops, or `Step::Done` is returned.
    pub async fn run_cancellable<R: Reducer<A>>(
        mut self,
        mut reducer: R,
        token: &CancellationToken,
    ) -> R::Result {
        let mut acc = reducer.init();
        loop {
            if token.is_cancelled() {
                return reducer.complete(acc);
            }
            let next = tokio::select! {
                biased;
                () = token.cancelled() => None,
                item = self.rx.recv() => item,
            };
            let Some(item) = next else {
                return reducer.complete(acc);
            };
            match reducer.step(acc, item) {
                Step::Continue(a) => acc = a,
                Step::Done(a) => return reducer.complete(a),
            }
        }
    }
}

/// Backpressure-aware async driver backed by `tokio::sync::mpsc::Receiver`.
///
/// Senders await capacity when the channel buffer is full, applying natural async backpressure.
#[derive(Debug)]
pub struct BoundedTokioChannelDriver<A> {
    rx: tokio::sync::mpsc::Receiver<A>,
}

impl<A> BoundedTokioChannelDriver<A> {
    /// Wrap an existing bounded `Receiver<A>` as a `BoundedTokioChannelDriver`.
    #[must_use]
    pub fn new(rx: tokio::sync::mpsc::Receiver<A>) -> Self {
        BoundedTokioChannelDriver { rx }
    }

    /// Create a bounded `(Sender<A>, BoundedTokioChannelDriver<A>)` pair with capacity `bound`.
    #[must_use]
    pub fn channel(bound: usize) -> (tokio::sync::mpsc::Sender<A>, Self) {
        let (tx, rx) = tokio::sync::mpsc::channel(bound);
        (tx, BoundedTokioChannelDriver { rx })
    }

    /// Drive `reducer` over incoming messages, consuming `self`.
    /// Terminates when all senders drop or `Step::Done` is returned.
    pub async fn run<R: Reducer<A>>(mut self, mut reducer: R) -> R::Result {
        let mut acc = reducer.init();
        while let Some(item) = self.rx.recv().await {
            match reducer.step(acc, item) {
                Step::Continue(a) => acc = a,
                Step::Done(a) => return reducer.complete(a),
            }
        }
        reducer.complete(acc)
    }

    /// Drive `reducer` by receiving up to `batch_size` available messages per wakeup via
    /// `recv_many`, amortizing async wakeup overhead while preserving channel backpressure.
    ///
    /// # Panics
    ///
    /// Panics if `batch_size == 0`.
    pub async fn run_batched<R: Reducer<A>>(
        mut self,
        mut reducer: R,
        batch_size: usize,
    ) -> R::Result {
        assert!(batch_size > 0, "batch_size must be > 0");
        let mut acc = reducer.init();
        let mut buf = Vec::with_capacity(batch_size);
        while self.rx.recv_many(&mut buf, batch_size).await > 0 {
            for item in buf.drain(..) {
                match reducer.step(acc, item) {
                    Step::Continue(a) => acc = a,
                    Step::Done(a) => return reducer.complete(a),
                }
            }
        }
        reducer.complete(acc)
    }

    /// Drive `reducer` over incoming messages, stopping immediately when `token` is cancelled,
    /// all senders drop, or `Step::Done` is returned.
    pub async fn run_cancellable<R: Reducer<A>>(
        mut self,
        mut reducer: R,
        token: &CancellationToken,
    ) -> R::Result {
        let mut acc = reducer.init();
        loop {
            if token.is_cancelled() {
                return reducer.complete(acc);
            }
            let next = tokio::select! {
                biased;
                () = token.cancelled() => None,
                item = self.rx.recv() => item,
            };
            let Some(item) = next else {
                return reducer.complete(acc);
            };
            match reducer.step(acc, item) {
                Step::Continue(a) => acc = a,
                Step::Done(a) => return reducer.complete(a),
            }
        }
    }
}

/// Generic async driver backed by any [`futures_core::Stream`].
///
/// Pins the stream on the stack via `core::pin::pin!` (zero heap allocation).
#[derive(Debug)]
pub struct StreamDriver<S> {
    stream: S,
}

impl<S> StreamDriver<S> {
    /// Wrap any `Stream` as a `StreamDriver`.
    #[must_use]
    pub fn new(stream: S) -> Self {
        StreamDriver { stream }
    }

    /// Drive `reducer` over all items yielded by the stream until completion or `Step::Done`.
    pub async fn run<R>(self, mut reducer: R) -> R::Result
    where
        S: Stream,
        R: Reducer<S::Item>,
    {
        let mut stream = core::pin::pin!(self.stream);
        let mut acc = reducer.init();
        while let Some(item) = core::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
            match reducer.step(acc, item) {
                Step::Continue(a) => acc = a,
                Step::Done(a) => return reducer.complete(a),
            }
        }
        reducer.complete(acc)
    }

    /// Drive `reducer` over items yielded by the stream, stopping immediately when `token`
    /// is cancelled, the stream ends, or `Step::Done` is returned.
    pub async fn run_cancellable<R>(self, mut reducer: R, token: &CancellationToken) -> R::Result
    where
        S: Stream,
        R: Reducer<S::Item>,
    {
        let mut stream = core::pin::pin!(self.stream);
        let mut acc = reducer.init();
        loop {
            if token.is_cancelled() {
                return reducer.complete(acc);
            }
            let next = tokio::select! {
                biased;
                () = token.cancelled() => None,
                item = core::future::poll_fn(|cx| stream.as_mut().poll_next(cx)) => item,
            };
            let Some(item) = next else {
                return reducer.complete(acc);
            };
            match reducer.step(acc, item) {
                Step::Continue(a) => acc = a,
                Step::Done(a) => return reducer.complete(a),
            }
        }
    }
}
