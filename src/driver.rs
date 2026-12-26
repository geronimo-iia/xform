//! Driver abstraction and built-in drivers.
use crate::reducer::Reducer;

pub mod cancellation;
pub use cancellation::{CancellationHandle, CancellationToken};

/// Drive a reducing function over a source. Owns the iteration loop; the transducer is unaware of it.
pub trait Driver<A> {
    /// Run `reducer` over the full source and return the final accumulated result.
    fn run<R: Reducer<A>>(&self, reducer: R) -> R::Result;
}

/// Extension trait adding cancellation support to any `Driver`.
pub trait DriverExt<A>: Driver<A> {
    /// Run `reducer` over the source, stopping early if `token` is cancelled before the next step.
    fn run_cancellable<R: Reducer<A>>(&self, reducer: R, token: &CancellationToken) -> R::Result;
}

impl<A, D: Driver<A>> DriverExt<A> for D {
    fn run_cancellable<R: Reducer<A>>(&self, reducer: R, token: &CancellationToken) -> R::Result {
        self.run(cancellation::CancelReducer {
            inner: reducer,
            token,
        })
    }
}

/// Iterator-backed driver. Wraps `transduce()` behind the `Driver` trait.
#[derive(Debug, Clone)]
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
pub use multicast::{MulticastDriver, MulticastPolicy};

#[cfg(feature = "channel")]
pub mod channel;
#[cfg(feature = "channel")]
pub use channel::{BoundedChannelDriver, ChannelDriver};

#[cfg(feature = "async")]
pub mod async_driver;
#[cfg(feature = "async")]
pub use async_driver::{BoundedTokioChannelDriver, StreamDriver, TokioChannelDriver};
