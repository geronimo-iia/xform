//! Multicast driver: fans one source over N independent reducer chains.
use crate::reducer::{Reducer, Step};

/// Fan-out driver: drives N independent reducer chains over the same source.
///
/// `A: Clone` — each item is cloned once per reducer.
/// For non-Clone types, use `A = Arc<T>` (cheap Arc clone).
pub struct MulticastDriver<A> {
    source: Vec<A>,
}

impl<A: Clone> MulticastDriver<A> {
    /// Collect `source` for fan-out driving. Each item is cloned once per reducer.
    pub fn new(source: impl IntoIterator<Item = A>) -> Self {
        MulticastDriver {
            source: source.into_iter().collect(),
        }
    }

    /// Run `count` independent copies of `reducer` over the same source.
    /// Returns one result per reducer in order.
    pub fn run_all<R: Reducer<A> + Clone>(&self, reducer: R, count: usize) -> Vec<R::Result> {
        let mut reducers: Vec<R> = (0..count).map(|_| reducer.clone()).collect();
        let mut accs: Vec<R::Result> = reducers.iter().map(|r| r.init()).collect();
        let mut dones = vec![false; count];

        for item in &self.source {
            for i in 0..count {
                if dones[i] {
                    continue;
                }
                let acc = std::mem::replace(&mut accs[i], reducers[i].init());
                match reducers[i].step(acc, item.clone()) {
                    Step::Continue(a) => accs[i] = a,
                    Step::Done(a) => {
                        accs[i] = a;
                        dones[i] = true;
                    }
                }
            }
        }

        reducers
            .iter_mut()
            .zip(accs)
            .map(|(r, a)| r.complete(a))
            .collect()
    }
}
