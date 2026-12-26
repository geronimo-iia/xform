//! Cancellation support for drivers via `CancellationToken` / `CancellationHandle`.
use alloc::sync::Arc;
#[cfg(feature = "async")]
use alloc::sync::Weak;
#[cfg(feature = "async")]
use alloc::vec::Vec;
use core::fmt;
use core::sync::atomic::{AtomicBool, Ordering};
#[cfg(feature = "async")]
use std::sync::Mutex;

use crate::reducer::{Reducer, Step};

struct CancellationNode {
    flag: AtomicBool,
    parent: Option<Arc<CancellationNode>>,
    #[cfg(feature = "async")]
    notify: tokio::sync::Notify,
    #[cfg(feature = "async")]
    children: Mutex<Vec<Weak<CancellationNode>>>,
}

impl CancellationNode {
    fn new(parent: Option<Arc<CancellationNode>>) -> Self {
        Self {
            flag: AtomicBool::new(false),
            parent,
            #[cfg(feature = "async")]
            notify: tokio::sync::Notify::new(),
            #[cfg(feature = "async")]
            children: Mutex::new(Vec::new()),
        }
    }

    #[cfg(feature = "async")]
    fn live_children(&self) -> Vec<Arc<CancellationNode>> {
        let mut guard = self
            .children
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut live = Vec::with_capacity(guard.len());
        guard.retain(|w| {
            if let Some(arc) = w.upgrade() {
                live.push(arc);
                true
            } else {
                false
            }
        });
        live
    }

    #[cfg(feature = "async")]
    fn notify_subtree(&self) {
        self.notify.notify_waiters();
        let mut stack = self.live_children();
        while let Some(node) = stack.pop() {
            node.notify.notify_waiters();
            stack.extend(node.live_children());
        }
    }
}

/// Checked by a driver before each step. Created via [`CancellationToken::new`] or
/// [`CancellationToken::child`].
#[derive(Clone)]
pub struct CancellationToken(Arc<CancellationNode>);

impl fmt::Debug for CancellationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancellationToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

/// Caller-side handle. Call [`CancellationHandle::cancel`] to stop a running driver
/// and any descendant child tokens.
#[derive(Clone)]
pub struct CancellationHandle(Arc<CancellationNode>);

impl fmt::Debug for CancellationHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancellationHandle")
            .field("cancelled", &self.0.flag.load(Ordering::Acquire))
            .finish()
    }
}

impl CancellationToken {
    /// Create a linked `(CancellationToken, CancellationHandle)` pair. Pass the token to the driver.
    #[must_use]
    pub fn new() -> (CancellationToken, CancellationHandle) {
        let node = Arc::new(CancellationNode::new(None));
        (
            CancellationToken(Arc::clone(&node)),
            CancellationHandle(node),
        )
    }

    /// Create a child `(CancellationToken, CancellationHandle)` pair linked to `self`.
    ///
    /// Cancelling `self` (or any ancestor) cancels this child token as well; cancelling
    /// the returned child handle does **not** cancel `self` or sibling tokens.
    #[must_use]
    pub fn child(&self) -> (CancellationToken, CancellationHandle) {
        let child = Arc::new(CancellationNode::new(Some(Arc::clone(&self.0))));
        #[cfg(feature = "async")]
        {
            let mut guard = self
                .0
                .children
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.retain(|w| w.strong_count() > 0);
            guard.push(Arc::downgrade(&child));
        }
        (
            CancellationToken(Arc::clone(&child)),
            CancellationHandle(child),
        )
    }

    /// Returns `true` if `cancel()` has been called on this token's handle or any ancestor.
    ///
    /// Lock-free: walks parent pointers with `Acquire` ordering.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        let mut cur: Option<&CancellationNode> = Some(&self.0);
        while let Some(node) = cur {
            if node.flag.load(Ordering::Acquire) {
                return true;
            }
            cur = node.parent.as_deref();
        }
        false
    }

    /// Resolves immediately if already cancelled, or awaits cancellation of this token
    /// or any ancestor with zero polling.
    #[cfg(feature = "async")]
    pub async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        loop {
            let mut notified = core::pin::pin!(self.0.notify.notified());
            // Register waiter before re-checking flags so no concurrent cancel() can be missed.
            notified.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            notified.await;
            if self.is_cancelled() {
                return;
            }
        }
    }
}

impl Default for CancellationToken {
    fn default() -> Self {
        CancellationToken(Arc::new(CancellationNode::new(None)))
    }
}

impl CancellationHandle {
    /// Signal cancellation. Any driver holding this token or a descendant stops before the
    /// next step (and async waiters wake immediately under feature `async`).
    pub fn cancel(&self) {
        self.0.flag.store(true, Ordering::Release);
        #[cfg(feature = "async")]
        self.0.notify_subtree();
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
    use alloc::sync::Arc;
    use alloc::vec;
    use alloc::vec::Vec;
    use core::sync::atomic::{AtomicUsize, Ordering};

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
