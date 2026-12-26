//! `Transducer` trait, composition (`Compose`, `TransducerExt`), and primitive implementations.
use core::fmt;
use core::marker::PhantomData;

use crate::reducer::Reducer;

mod fanout;
mod stateful;
mod stateless;
mod terminating;

pub use fanout::{PartitionReducer, ZipReducer};
pub use stateful::{
    Chunk, ChunkReducer, Dedupe, DedupeBy, DedupeByReducer, DedupeReducer, Enumerate,
    EnumerateReducer, Scan, ScanReducer, Skip, SkipReducer, SkipWhile, SkipWhileReducer, Window,
    WindowReducer,
};
pub use stateless::{
    Filter, FilterMap, FilterMapReducer, FilterReducer, FlatMap, FlatMapReducer, Inspect,
    InspectReducer, Map, MapReducer,
};
pub use terminating::{Take, TakeReducer, TakeWhile, TakeWhileReducer};

/// A transducer transforms a reducer over `A` into a reducer over `B`.
///
/// Note the parameter order: `Transducer<Out, In>` transforms a downstream reducer
/// accepting `Out` into an upstream reducer accepting `In` (data flows `In -> Out`).
///
/// Composition is type-directed and monomorphized at compile time — zero dispatch overhead.
/// The transducer itself is stateless; state lives in the constructed `Reducer`.
///
/// # Taxonomy
/// - **Stateless (1:1, 1:0)** — `Map`, `Filter`: each input produces at most one output
/// - **Stateless (1:N)** — `FlatMap`: each input may produce multiple outputs
/// - **Stateful (N:1, N:M)** — `Scan`: accumulate across inputs
/// - **Terminating** — `Take`, `TakeWhile`: emit `Step::Done` to stop the driver
///
/// # Composition
/// Chain transducers in left-to-right data-flow order with [`TransducerExt::then`] or
/// [`compose`]: `first.then(second)` runs `first` before `second` with zero dispatch overhead.
pub trait Transducer<A, B> {
    /// The constructed reducer type, parameterised over the inner reducer `R`.
    type Reducer<R: Reducer<A>>: Reducer<B>;

    /// Wrap `inner` with this transducer's transformation logic and return the composed reducer.
    fn apply<R: Reducer<A>>(self, inner: R) -> Self::Reducer<R>;
}

// ---- Compose ----

/// Left-to-right composition of two transducers: `first` runs before `second`.
///
/// Given `first: Transducer<M, In>` (`In -> M`) and `second: Transducer<Out, M>` (`M -> Out`),
/// `Compose<F, G, M>` implements `Transducer<Out, In>` by calling
/// `self.first.apply(self.second.apply(inner))`.
pub struct Compose<F, G, M> {
    /// First transducer in data-flow order (`In -> M`).
    pub first: F,
    /// Second transducer in data-flow order (`M -> Out`).
    pub second: G,
    _mid: PhantomData<fn(M) -> M>,
}

impl<F, G, M> Compose<F, G, M> {
    /// Construct a composed transducer running `first` before `second`.
    pub fn new(first: F, second: G) -> Self {
        Compose {
            first,
            second,
            _mid: PhantomData,
        }
    }
}

impl<F: fmt::Debug, G: fmt::Debug, M> fmt::Debug for Compose<F, G, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Compose")
            .field("first", &self.first)
            .field("second", &self.second)
            .finish()
    }
}

impl<Out, Mid, In, F, G> Transducer<Out, In> for Compose<F, G, Mid>
where
    F: Transducer<Mid, In>,
    G: Transducer<Out, Mid>,
{
    type Reducer<R: Reducer<Out>> = F::Reducer<G::Reducer<R>>;

    fn apply<R: Reducer<Out>>(self, inner: R) -> Self::Reducer<R> {
        self.first.apply(self.second.apply(inner))
    }
}

/// Compose two transducers in left-to-right data-flow order (`first`, then `second`).
pub fn compose<Out, Mid, In, F, G>(first: F, second: G) -> Compose<F, G, Mid>
where
    F: Transducer<Mid, In>,
    G: Transducer<Out, Mid>,
{
    Compose::new(first, second)
}

/// Extension methods for composing transducers fluently in data-flow order.
pub trait TransducerExt<Mid, In>: Transducer<Mid, In> + Sized {
    /// Chain `self` (`In -> Mid`) followed by `next` (`Mid -> Out`).
    fn then<Out, G>(self, next: G) -> Compose<Self, G, Mid>
    where
        G: Transducer<Out, Mid>,
    {
        compose(self, next)
    }

    /// Wrap this transducer with a human-readable name for [`Describe`](crate::describe::Describe)
    /// introspection (feature `describe`).
    #[cfg(feature = "describe")]
    fn named(
        self,
        name: impl Into<alloc::borrow::Cow<'static, str>>,
    ) -> crate::describe::Named<Self> {
        crate::describe::Named::new(name, self)
    }
}

impl<Mid, In, T: Transducer<Mid, In>> TransducerExt<Mid, In> for T {}

#[cfg(feature = "describe")]
impl<F, G, M> crate::describe::Describe for Compose<F, G, M>
where
    F: crate::describe::Describe,
    G: crate::describe::Describe,
{
    fn describe(&self) -> crate::describe::Descriptor {
        crate::describe::Descriptor::new("Compose", crate::describe::NodeKind::Composite)
            .with_children(alloc::vec![self.first.describe(), self.second.describe()])
    }
}
