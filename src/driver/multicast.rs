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
    ///
    /// # Panics
    ///
    /// Never panics during normal execution; internal accumulator slots are always
    /// repopulated immediately after each step.
    pub fn run_all<R: Reducer<A> + Clone>(&self, reducer: R, count: usize) -> Vec<R::Result> {
        let mut reducers: Vec<R> = (0..count).map(|_| reducer.clone()).collect();
        let mut accs: Vec<Option<R::Result>> = reducers.iter().map(|r| Some(r.init())).collect();
        let mut dones = vec![false; count];

        for item in &self.source {
            for i in 0..count {
                if dones[i] {
                    continue;
                }
                let acc = accs[i].take().expect("multicast accumulator missing");
                match reducers[i].step(acc, item.clone()) {
                    Step::Continue(a) => accs[i] = Some(a),
                    Step::Done(a) => {
                        accs[i] = Some(a);
                        dones[i] = true;
                    }
                }
            }
        }

        reducers
            .iter_mut()
            .zip(accs)
            .map(|(r, a)| r.complete(a.expect("multicast accumulator missing")))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[derive(Clone)]
    struct InitCountingSum {
        init_calls: Arc<AtomicUsize>,
    }

    impl Reducer<i32> for InitCountingSum {
        type Result = i32;

        fn init(&self) -> i32 {
            self.init_calls.fetch_add(1, Ordering::SeqCst);
            0
        }

        fn step(&mut self, acc: i32, input: i32) -> Step<i32> {
            Step::Continue(acc + input)
        }

        fn complete(&mut self, acc: i32) -> i32 {
            acc
        }
    }

    #[test]
    fn run_all_calls_init_once_per_reducer() {
        let init_calls = Arc::new(AtomicUsize::new(0));
        let driver = MulticastDriver::new(vec![1, 2, 3, 4, 5]);
        let results = driver.run_all(
            InitCountingSum {
                init_calls: Arc::clone(&init_calls),
            },
            3,
        );

        assert_eq!(results, vec![15, 15, 15]);
        assert_eq!(init_calls.load(Ordering::SeqCst), 3);
    }
}
