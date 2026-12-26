use core::fmt;

use super::Transducer;
use crate::reducer::{Reducer, Step};

// ---- Take ----

/// Emit `Step::Done` after the first `n` elements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Take(pub usize);

#[doc(hidden)]
pub struct TakeReducer<R> {
    limit: usize,
    count: usize,
    inner: R,
}

impl<A, R: Reducer<A>> Reducer<A> for TakeReducer<R> {
    type Result = R::Result;
    fn init(&self) -> R::Result {
        self.inner.init()
    }
    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        if self.count >= self.limit {
            return Step::Done(acc);
        }
        self.count += 1;
        let result = self.inner.step(acc, input);
        if self.count >= self.limit {
            Step::Done(result.into_inner())
        } else {
            result
        }
    }
    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A> Transducer<A, A> for Take {
    type Reducer<R: Reducer<A>> = TakeReducer<R>;
    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        TakeReducer {
            limit: self.0,
            count: 0,
            inner,
        }
    }
}

// ---- TakeWhile ----

/// Emit `Step::Done` when `pred` first returns false.
pub struct TakeWhile<F>(pub F);

impl<F> fmt::Debug for TakeWhile<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TakeWhile").finish_non_exhaustive()
    }
}

#[doc(hidden)]
pub struct TakeWhileReducer<F, R> {
    pred: F,
    inner: R,
    done: bool,
}

impl<A, F: FnMut(&A) -> bool, R: Reducer<A>> Reducer<A> for TakeWhileReducer<F, R> {
    type Result = R::Result;
    fn init(&self) -> R::Result {
        self.inner.init()
    }
    fn step(&mut self, acc: R::Result, input: A) -> Step<R::Result> {
        if self.done || !(self.pred)(&input) {
            self.done = true;
            Step::Done(acc)
        } else {
            self.inner.step(acc, input)
        }
    }
    fn complete(&mut self, acc: R::Result) -> R::Result {
        self.inner.complete(acc)
    }
}

impl<A, F: FnMut(&A) -> bool> Transducer<A, A> for TakeWhile<F> {
    type Reducer<R: Reducer<A>> = TakeWhileReducer<F, R>;
    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R> {
        TakeWhileReducer {
            pred: self.0,
            inner,
            done: false,
        }
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;

    use super::{Take, TakeReducer, TakeWhile, TakeWhileReducer};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl Describe for Take {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Take", NodeKind::Terminating)
        }
    }

    impl<R: Describe> Describe for TakeReducer<R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("Take", NodeKind::Terminating)
                .with_children(vec![self.inner.describe()])
        }
    }

    impl<F> Describe for TakeWhile<F> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("TakeWhile", NodeKind::Terminating)
        }
    }

    impl<F, R: Describe> Describe for TakeWhileReducer<F, R> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("TakeWhile", NodeKind::Terminating)
                .with_children(vec![self.inner.describe()])
        }
    }
}
