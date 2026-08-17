use crate::reducer::Reducer;

pub trait Driver<A> {
    fn run<R: Reducer<A>>(&self, reducer: R) -> R::Result;
}

/// Iterator-backed driver. Wraps `transduce()` behind the `Driver` trait.
pub struct IterDriver<I>(pub I);

impl<A, I> Driver<A> for IterDriver<I>
where
    I: IntoIterator<Item = A> + Clone,
{
    fn run<R: Reducer<A>>(&self, reducer: R) -> R::Result {
        crate::reducer::transduce(reducer, self.0.clone())
    }
}

#[cfg(feature = "channel")]
pub mod channel;
#[cfg(feature = "channel")]
pub use channel::{BoundedChannelDriver, ChannelDriver};

#[cfg(feature = "async")]
pub mod async_driver;
#[cfg(feature = "async")]
pub use async_driver::TokioChannelDriver;
