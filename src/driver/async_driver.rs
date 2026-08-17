//! Async Tokio channel driver (feature `async`).
use crate::reducer::{Reducer, Step};

/// Async driver backed by `tokio::sync::mpsc::UnboundedReceiver`.
///
/// Does NOT implement `Driver` (sync trait) — provides `async fn run` directly.
/// Terminates when the sender is dropped or `Step::Done` is returned.
pub struct TokioChannelDriver<A> {
    rx: tokio::sync::mpsc::UnboundedReceiver<A>,
}

impl<A> TokioChannelDriver<A> {
    /// Wrap an existing `UnboundedReceiver<A>` as a `TokioChannelDriver`.
    pub fn new(rx: tokio::sync::mpsc::UnboundedReceiver<A>) -> Self {
        TokioChannelDriver { rx }
    }

    /// Drive `reducer` over incoming messages, consuming `self`. Terminates when sender drops or `Step::Done`.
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
}
