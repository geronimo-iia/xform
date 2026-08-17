use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::reducer::{Reducer, Step};

/// Checked by driver before each step. Created via `CancellationToken::new()`.
pub struct CancellationToken(Arc<AtomicBool>);

/// Caller-side handle. Call `cancel()` to stop a running driver.
pub struct CancellationHandle(Arc<AtomicBool>);

impl CancellationToken {
    pub fn new() -> (CancellationToken, CancellationHandle) {
        let flag = Arc::new(AtomicBool::new(false));
        (CancellationToken(flag.clone()), CancellationHandle(flag))
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

impl Default for CancellationToken {
    fn default() -> Self {
        CancellationToken(Arc::new(AtomicBool::new(false)))
    }
}

impl CancellationHandle {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Wraps a reducer to check a `CancellationToken` before each step.
/// On cancellation, emits `Step::Done` to stop the driver immediately.
pub(crate) struct CancelReducer<'a, R> {
    pub inner: R,
    pub token: &'a CancellationToken,
}

impl<'a, A, R: Reducer<A>> Reducer<A> for CancelReducer<'a, R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, item: A) -> Step<R::Result> {
        if self.token.is_cancelled() {
            return Step::Done(self.inner.complete(acc));
        }
        self.inner.step(acc, item)
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}
