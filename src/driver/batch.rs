//! Batch driver: runs a reducer over fixed-size chunks of a source.
use alloc::vec::Vec;

use crate::reducer::{Reducer, Step};

/// Driver that groups source items into batches and calls `complete` + re-`init` between each.
///
/// Provides glitch-free semantics: all subscribers see a fully-processed batch before the
/// next batch begins. Returns one `R::Result` per complete batch via `run_batched`.
pub struct BatchDriver<A> {
    source: Vec<A>,
    batch_size: usize,
}

impl<A> BatchDriver<A> {
    /// Wrap `source` with a batch size of `batch_size`. Panics if `batch_size == 0`.
    pub fn new(source: Vec<A>, batch_size: usize) -> Self {
        assert!(batch_size > 0, "batch_size must be > 0");
        BatchDriver { source, batch_size }
    }

    /// Drive `reducer` in batches of `batch_size`. Calls `complete` + `init` between batches.
    /// Returns one result per batch (including a partial final batch if any).
    pub fn run_batched<R: Reducer<A>>(&self, mut reducer: R) -> Vec<R::Result>
    where
        A: Clone,
    {
        let mut results = Vec::new();
        let mut acc = reducer.init();
        let mut in_batch = 0;

        for item in &self.source {
            match reducer.step(acc, item.clone()) {
                Step::Continue(a) => {
                    acc = a;
                    in_batch += 1;
                    if in_batch == self.batch_size {
                        results.push(reducer.complete(acc));
                        acc = reducer.init();
                        in_batch = 0;
                    }
                }
                Step::Done(a) => {
                    results.push(reducer.complete(a));
                    return results;
                }
            }
        }

        if in_batch > 0 {
            results.push(reducer.complete(acc));
        }

        results
    }
}
