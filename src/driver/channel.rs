//! Channel-backed drivers: `ChannelDriver` (unbounded) and `BoundedChannelDriver` (backpressure).
use crate::driver::Driver;
use crate::reducer::{Reducer, Step};

/// Backpressure-aware driver backed by `std::sync::mpsc::sync_channel`.
/// Producer blocks when the channel is full, providing natural backpressure.
#[derive(Debug)]
pub struct BoundedChannelDriver<A> {
    rx: std::sync::mpsc::Receiver<A>,
}

impl<A> BoundedChannelDriver<A> {
    /// Create a `(SyncSender<A>, BoundedChannelDriver<A>)` pair with the given channel bound.
    pub fn channel(bound: usize) -> (std::sync::mpsc::SyncSender<A>, Self) {
        let (tx, rx) = std::sync::mpsc::sync_channel(bound);
        (tx, BoundedChannelDriver { rx })
    }
}

impl<A> Driver<A> for BoundedChannelDriver<A> {
    fn run<R: Reducer<A>>(&self, mut reducer: R) -> R::Result {
        let mut acc = reducer.init();
        for item in self.rx.iter() {
            match reducer.step(acc, item) {
                Step::Continue(a) => acc = a,
                Step::Done(a) => return reducer.complete(a),
            }
        }
        reducer.complete(acc)
    }
}

/// Blocking driver backed by `std::sync::mpsc::Receiver`.
///
/// Terminates when the channel is closed (sender dropped) or `Step::Done` is returned.
#[derive(Debug)]
pub struct ChannelDriver<A> {
    rx: std::sync::mpsc::Receiver<A>,
}

impl<A> ChannelDriver<A> {
    /// Wrap an existing `Receiver<A>` as a `ChannelDriver`.
    pub fn new(rx: std::sync::mpsc::Receiver<A>) -> Self {
        ChannelDriver { rx }
    }
}

impl<A> Driver<A> for ChannelDriver<A> {
    fn run<R: Reducer<A>>(&self, mut reducer: R) -> R::Result {
        let mut acc = reducer.init();
        for item in self.rx.iter() {
            match reducer.step(acc, item) {
                Step::Continue(a) => acc = a,
                Step::Done(a) => return reducer.complete(a),
            }
        }
        reducer.complete(acc)
    }
}
