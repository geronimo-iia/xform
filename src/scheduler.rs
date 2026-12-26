//! Cooperative scheduler for `UnitResult::Yield` suspension.
use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::fmt;
use core::sync::atomic::{AtomicBool, Ordering};

/// Opaque handle attached to `UnitResult::Yield`. The scheduler holds it and
/// resumes the suspended step by signalling `SchedulerHandle::resume()`.
///
/// Cloning a `YieldToken` shares the same readiness flag (both clones see the resume).
#[derive(Debug, Clone)]
pub struct YieldToken(Arc<AtomicBool>);

/// Caller-side handle paired with a `YieldToken`. Call `resume()` to unblock.
#[derive(Debug)]
pub struct SchedulerHandle(Arc<AtomicBool>);

impl YieldToken {
    /// Create a linked `(YieldToken, SchedulerHandle)` pair. Pass the token to `SimpleScheduler::enqueue`.
    pub fn new() -> (YieldToken, SchedulerHandle) {
        let flag = Arc::new(AtomicBool::new(false));
        (YieldToken(flag.clone()), SchedulerHandle(flag))
    }

    /// Returns `true` if the paired `SchedulerHandle::resume()` has been called.
    pub fn is_ready(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

impl SchedulerHandle {
    /// Signal that the suspended step is ready to resume. Idempotent.
    pub fn resume(&self) {
        self.0.store(true, Ordering::Release);
    }
}

type Cont<S, O> = Box<dyn FnMut(S) -> crate::unit_result::UnitResult<S, O>>;

/// Minimal round-robin scheduler for suspended `UnitResult::Yield` steps.
///
/// Each tick resumes all items whose `YieldToken` is ready. Items that yield
/// again are returned to the caller for re-enqueueing.
pub struct SimpleScheduler<S, O> {
    queue: VecDeque<(S, YieldToken, Cont<S, O>)>,
}

impl<S, O> Default for SimpleScheduler<S, O> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S, O> fmt::Debug for SimpleScheduler<S, O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimpleScheduler")
            .field("queued", &self.queue.len())
            .finish()
    }
}

impl<S, O> SimpleScheduler<S, O> {
    /// Create an empty scheduler.
    pub fn new() -> Self {
        SimpleScheduler {
            queue: VecDeque::new(),
        }
    }

    /// Enqueue a suspended step. `cont` is the continuation called when `token` becomes ready.
    pub fn enqueue(
        &mut self,
        state: S,
        token: YieldToken,
        cont: impl FnMut(S) -> crate::unit_result::UnitResult<S, O> + 'static,
    ) {
        self.queue.push_back((state, token, Box::new(cont)));
    }

    /// Drive one round: resume all items whose token is ready.
    /// Returns results for items that completed (non-Yield) this round.
    /// Items that yield again or are not yet ready remain in the queue.
    pub fn tick(&mut self) -> Vec<crate::unit_result::UnitResult<S, O>> {
        let mut results = Vec::new();
        let mut pending = VecDeque::new();

        while let Some((state, token, mut cont)) = self.queue.pop_front() {
            if token.is_ready() {
                let r = cont(state);
                match r {
                    crate::unit_result::UnitResult::Yield(s, new_token) => {
                        pending.push_back((s, new_token, cont));
                    }
                    other => results.push(other),
                }
            } else {
                pending.push_back((state, token, cont));
            }
        }
        self.queue = pending;
        results
    }

    /// Returns `true` if no steps are queued.
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}
