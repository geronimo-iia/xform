//! Lending asynchronous item sink for zero-allocation lockstep composition.

use core::future::Future;
use core::marker::PhantomData;
use core::ops::ControlFlow;

/// Lending asynchronous item sink enabling zero-allocation lockstep composition across `.await`
/// points without `AsyncFnMut` HRTB `Send` limitations.
#[doc(hidden)]
pub trait AsyncSink<Item>: Send {
    type Err: Send;

    fn emit(
        &mut self,
        item: Item,
    ) -> impl Future<Output = Result<ControlFlow<()>, Self::Err>> + Send;
}

/// Adapter wrapping a user-facing `FnMut(Item) -> Fut` closure into an [`AsyncSink`].
#[doc(hidden)]
pub struct FnSink<F, Err> {
    f: F,
    _err: PhantomData<fn() -> Err>,
}

impl<F, Err> FnSink<F, Err> {
    #[inline]
    #[must_use]
    pub const fn new(f: F) -> Self {
        Self {
            f,
            _err: PhantomData,
        }
    }
}

impl<Item: Send, Err: Send, F, Fut> AsyncSink<Item> for FnSink<F, Err>
where
    F: FnMut(Item) -> Fut + Send,
    Fut: Future<Output = Result<ControlFlow<()>, Err>> + Send,
{
    type Err = Err;

    #[inline]
    fn emit(
        &mut self,
        item: Item,
    ) -> impl Future<Output = Result<ControlFlow<()>, Self::Err>> + Send {
        (self.f)(item)
    }
}
