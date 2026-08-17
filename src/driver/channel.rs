use crate::driver::Driver;
use crate::reducer::{Reducer, Step};

/// Blocking driver backed by `std::sync::mpsc::Receiver`.
///
/// Terminates when the channel is closed (sender dropped) or `Step::Done` is returned.
pub struct ChannelDriver<A> {
    rx: std::sync::mpsc::Receiver<A>,
}

impl<A> ChannelDriver<A> {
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
