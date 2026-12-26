use core::fmt;

use crate::reducer::{Reducer, Step};

// ---- ZipReducer ----

/// Fan a single input to two independent reducers and return both results as a tuple.
///
/// Requires `A: Clone` to feed each item to both reducers independently.
/// Either `Done` signal terminates both.
#[derive(Debug, Clone)]
pub struct ZipReducer<R1, R2> {
    /// First reducer in the fan-out pair.
    pub r1: R1,
    /// Second reducer in the fan-out pair.
    pub r2: R2,
}

impl<A: Clone, R1: Reducer<A>, R2: Reducer<A>> Reducer<A> for ZipReducer<R1, R2> {
    type Result = (R1::Result, R2::Result);

    fn init(&self) -> (R1::Result, R2::Result) {
        (self.r1.init(), self.r2.init())
    }

    fn step(
        &mut self,
        (a1, a2): (R1::Result, R2::Result),
        item: A,
    ) -> Step<(R1::Result, R2::Result)> {
        let s1 = self.r1.step(a1, item.clone());
        let s2 = self.r2.step(a2, item);
        match (s1, s2) {
            (Step::Done(a1), Step::Done(a2)) => Step::Done((a1, a2)),
            (Step::Done(a1), Step::Continue(a2)) => Step::Done((a1, a2)),
            (Step::Continue(a1), Step::Done(a2)) => Step::Done((a1, a2)),
            (Step::Continue(a1), Step::Continue(a2)) => Step::Continue((a1, a2)),
        }
    }

    fn complete(&mut self, (a1, a2): (R1::Result, R2::Result)) -> (R1::Result, R2::Result) {
        (self.r1.complete(a1), self.r2.complete(a2))
    }
}

// ---- PartitionReducer ----

/// Zero-clone split reducer: routes each input by value to `r1` when `pred(&item)` is `true`,
/// or to `r2` when `false`.
///
/// Unlike [`ZipReducer`], `PartitionReducer` does **not** require `A: Clone`. Once either branch
/// returns `Step::Done`, subsequent items routed to that branch are dropped; overall reduction
/// terminates with `Step::Done` only once **both** branches are done.
pub struct PartitionReducer<P, R1, R2> {
    /// Predicate deciding whether an item is routed to `r1` (`true`) or `r2` (`false`).
    pub pred: P,
    /// Reducer receiving items where `pred(&item)` is `true`.
    pub r1: R1,
    /// Reducer receiving items where `pred(&item)` is `false`.
    pub r2: R2,
    r1_done: bool,
    r2_done: bool,
}

impl<P, R1, R2> PartitionReducer<P, R1, R2> {
    /// Construct a `PartitionReducer` routing items matching `pred` to `r1` and others to `r2`.
    pub fn new(pred: P, r1: R1, r2: R2) -> Self {
        Self {
            pred,
            r1,
            r2,
            r1_done: false,
            r2_done: false,
        }
    }
}

impl<P, R1: fmt::Debug, R2: fmt::Debug> fmt::Debug for PartitionReducer<P, R1, R2> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionReducer")
            .field("r1", &self.r1)
            .field("r2", &self.r2)
            .field("r1_done", &self.r1_done)
            .field("r2_done", &self.r2_done)
            .finish_non_exhaustive()
    }
}

impl<A, P, R1, R2> Reducer<A> for PartitionReducer<P, R1, R2>
where
    P: FnMut(&A) -> bool,
    R1: Reducer<A>,
    R2: Reducer<A>,
{
    type Result = (R1::Result, R2::Result);

    fn init(&self) -> (R1::Result, R2::Result) {
        (self.r1.init(), self.r2.init())
    }

    fn step(
        &mut self,
        (a1, a2): (R1::Result, R2::Result),
        item: A,
    ) -> Step<(R1::Result, R2::Result)> {
        if (self.pred)(&item) {
            if self.r1_done {
                return if self.r2_done {
                    Step::Done((a1, a2))
                } else {
                    Step::Continue((a1, a2))
                };
            }
            match self.r1.step(a1, item) {
                Step::Continue(a1) => Step::Continue((a1, a2)),
                Step::Done(a1) => {
                    self.r1_done = true;
                    if self.r2_done {
                        Step::Done((a1, a2))
                    } else {
                        Step::Continue((a1, a2))
                    }
                }
            }
        } else {
            if self.r2_done {
                return if self.r1_done {
                    Step::Done((a1, a2))
                } else {
                    Step::Continue((a1, a2))
                };
            }
            match self.r2.step(a2, item) {
                Step::Continue(a2) => Step::Continue((a1, a2)),
                Step::Done(a2) => {
                    self.r2_done = true;
                    if self.r1_done {
                        Step::Done((a1, a2))
                    } else {
                        Step::Continue((a1, a2))
                    }
                }
            }
        }
    }

    fn complete(&mut self, (a1, a2): (R1::Result, R2::Result)) -> (R1::Result, R2::Result) {
        (self.r1.complete(a1), self.r2.complete(a2))
    }
}

#[cfg(feature = "describe")]
mod describe_impls {
    use alloc::vec;

    use super::{PartitionReducer, ZipReducer};
    use crate::describe::{Describe, Descriptor, NodeKind};

    impl<R1: Describe, R2: Describe> Describe for ZipReducer<R1, R2> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("ZipReducer", NodeKind::FanOut)
                .with_children(vec![self.r1.describe(), self.r2.describe()])
        }
    }

    impl<P, R1: Describe, R2: Describe> Describe for PartitionReducer<P, R1, R2> {
        fn describe(&self) -> Descriptor {
            Descriptor::new("PartitionReducer", NodeKind::FanOut)
                .with_children(vec![self.r1.describe(), self.r2.describe()])
        }
    }
}
