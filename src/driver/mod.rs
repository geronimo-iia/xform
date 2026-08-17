use crate::reducer::Reducer;

pub mod cancellation;
pub use cancellation::{CancellationHandle, CancellationToken};

pub trait Driver<A> {
    fn run<R: Reducer<A>>(&self, reducer: R) -> R::Result;
}

/// Extension trait adding cancellation support to any `Driver`.
pub trait DriverExt<A>: Driver<A> {
    fn run_cancellable<R: Reducer<A>>(
        &self,
        reducer: R,
        token: &CancellationToken,
    ) -> R::Result;
}

impl<A, D: Driver<A>> DriverExt<A> for D {
    fn run_cancellable<R: Reducer<A>>(
        &self,
        reducer: R,
        token: &CancellationToken,
    ) -> R::Result {
        self.run(cancellation::CancelReducer { inner: reducer, token })
    }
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

pub mod batch;
pub use batch::BatchDriver;

pub mod multicast;
pub use multicast::MulticastDriver;

#[cfg(feature = "channel")]
pub mod channel;
#[cfg(feature = "channel")]
pub use channel::{BoundedChannelDriver, ChannelDriver};

#[cfg(feature = "async")]
pub mod async_driver;
#[cfg(feature = "async")]
pub use async_driver::TokioChannelDriver;
