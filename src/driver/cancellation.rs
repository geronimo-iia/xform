//! Cancellation support for drivers via `CancellationToken` / `CancellationHandle`.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::reducer::{Reducer, Step};

/// Checked by driver before each step. Created via `CancellationToken::new()`.
pub struct CancellationToken(Arc<AtomicBool>);

/// Caller-side handle. Call `cancel()` to stop a running driver.
pub struct CancellationHandle(Arc<AtomicBool>);

impl CancellationToken {
    /// Create a linked `(CancellationToken, CancellationHandle)` pair. Pass the token to the driver.
    pub fn new() -> (CancellationToken, CancellationHandle) {
        let flag = Arc::new(AtomicBool::new(false));
        (CancellationToken(flag.clone()), CancellationHandle(flag))
    }

    /// Returns `true` if `cancel()` has been called on the paired handle.
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

impl Default for CancellationToken {
    fn default() -> Self {
        CancellationToken(Arc::new(AtomicBool::new(false)))
    }
}

impl CancellationHandle {
    /// Signal cancellation. The driver stops before the next `step` call.
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Wraps a reducer to check a `CancellationToken` before each step.
/// On cancellation, emits `Step::Done` to stop the driver immediately.
pub(crate) struct CancelReducer<'a, R> {
    pub inner: R,
    pub token: &'a CancellationToken,
}

impl<A, R: Reducer<A>> Reducer<A> for CancelReducer<'_, R> {
    type Result = R::Result;

    fn init(&self) -> R::Result {
        self.inner.init()
    }

    fn step(&mut self, acc: R::Result, item: A) -> Step<R::Result> {
        if self.token.is_cancelled() {
            return Step::Done(acc);
        }
        self.inner.step(acc, item)
    }

    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::driver::{DriverExt, IterDriver};

    struct CountingReducer {
        seen: usize,
        cancel_after: usize,
        handle: CancellationHandle,
        complete_calls: Arc<AtomicUsize>,
    }

    impl Reducer<i32> for CountingReducer {
        type Result = Vec<i32>;

        fn init(&self) -> Vec<i32> {
            Vec::new()
        }

        fn step(&mut self, mut acc: Vec<i32>, item: i32) -> Step<Vec<i32>> {
            acc.push(item);
            self.seen += 1;
            if self.seen == self.cancel_after {
                self.handle.cancel();
            }
            Step::Continue(acc)
        }

        fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
            self.complete_calls.fetch_add(1, Ordering::SeqCst);
            acc
        }
    }

    #[test]
    fn mid_stream_cancellation_calls_complete_once() {
        let (token, handle) = CancellationToken::new();
        let complete_calls = Arc::new(AtomicUsize::new(0));
        let reducer = CountingReducer {
            seen: 0,
            cancel_after: 2,
            handle,
            complete_calls: Arc::clone(&complete_calls),
        };

        let driver = IterDriver(vec![1, 2, 3, 4, 5]);
        let result = driver.run_cancellable(reducer, &token);

        assert_eq!(result, vec![1, 2]);
        assert_eq!(complete_calls.load(Ordering::SeqCst), 1);
    }
}
