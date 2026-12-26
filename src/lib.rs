#![cfg_attr(not(feature = "std"), no_std)]
#![deny(missing_docs)]
//! Composable transformation primitives.
//!
//! Three paradigms, one protocol:
//! - **Transducer** — composable step functions (Rich Hickey, 2014), lifted to Rust ownership
//! - **Monadic composition** — `UnitResult<S, O>` monad with `and_then`/`map`/`or_else`
//! - **Observable unification** — Rx operators as transducers; driver abstracts push/pull/async
//! - **Behavior tree unification** — BT tick protocol as transducer step; composite nodes as meta-transducers
//!
//! # Feature Flags
//!
//! - `std` *(default)* — enables standard library support (`StdClock`, `Cooldown::new`) and implies `alloc`
//! - `alloc` — enables `#![no_std]` + `alloc` core support
//! - `channel` — `ChannelDriver<A>` and `BoundedChannelDriver<A>` backed by `std::sync::mpsc` (implies `std`)
//! - `async` — `TokioChannelDriver<A>`, `BoundedTokioChannelDriver<A>`, `StreamDriver<S>`, and
//!   async-notifying `CancellationToken::cancelled()` (implies `std`)
//! - `async-nodes` — `AsyncNode` trait, async composites (`AsyncSequence`, `AsyncSelector`,
//!   `AsyncParallel`, `ConcurrentAsyncParallel`, `ConcurrentAsyncRace`), and async decorators
//!   (`SyncToAsync`, `AsyncInverter`, `AsyncForceSuccess`, `AsyncForceFailure`, `AsyncRepeat`,
//!   `AsyncRetry`, `AsyncNodeMapState`, `AsyncIfThenElse`, `Cooldown`; plus `AsyncTimeout` when
//!   `async` is also enabled). Works in `#![no_std]` + `alloc`.
//! - `describe` — unified `Describe`, `Descriptor`, `NodeKind`, `Named<T>`, `NodeExt::named`,
//!   `TransducerExt::named`, `Descriptor::to_mermaid`, and `Descriptor::to_tree_string` (implies `alloc`)
//! - `serde` — `Serialize`/`Deserialize` on `Descriptor` and `NodeKind` (implies `describe`)
//! - `schema` — `Descriptor::params_schema` via `schemars` + `serde_json` (implies `serde`)
//! - `derive` — `#[derive(Describe)]` proc-macro re-exported from `xform-derive` (implies `describe`)
//! - `tracing` — `Traced<N>`, `AsyncTraced<N>` (with `async-nodes`), and `TracedReducer<R>` instrumentation

#[cfg(not(feature = "alloc"))]
compile_error!("xform requires either the `std` or `alloc` feature to be enabled");

#[cfg(feature = "alloc")]
extern crate alloc;

#[cfg(feature = "async-nodes")]
pub mod async_composite;
#[cfg(feature = "async-nodes")]
pub mod async_decorator;
#[cfg(feature = "async-nodes")]
pub mod async_node;
pub mod bridge;
pub mod composite;
pub mod decorator;
#[cfg(feature = "describe")]
pub mod describe;
pub mod driver;
pub mod error;
mod macros;
pub mod node;
pub mod prelude;
pub mod reactive;
pub mod reducer;
pub mod scheduler;
pub mod sink;
#[cfg(feature = "tracing")]
pub mod trace;
pub mod transducer;
pub mod unit_result;

#[cfg(feature = "async-nodes")]
pub use async_composite::{
    AsyncParallel, AsyncSelector, AsyncSequence, ConcurrentAsyncParallel, ConcurrentAsyncRace,
};
#[cfg(all(feature = "async-nodes", feature = "async"))]
pub use async_decorator::AsyncTimeout;
#[cfg(feature = "async-nodes")]
pub use async_decorator::{
    AsyncForceFailure, AsyncForceSuccess, AsyncIfThenElse, AsyncInverter, AsyncNodeMapState,
    AsyncRepeat, AsyncRetry, SyncToAsync,
};
pub use bridge::{BtDrivePolicy, BtReactive, BtReducer, UnitStep};
pub use composite::{Parallel, ReactiveSelector, ReactiveSequence, Selector, Sequence, Switch};
#[cfg(feature = "std")]
pub use decorator::StdClock;
pub use decorator::{
    Clock, Cooldown, ForceFailure, ForceSuccess, Guard, IfThenElse, Inverter, NodeMapState, Repeat,
    RepeatUntil, RepeatWhile, Retry,
};
#[cfg(feature = "describe")]
pub use describe::{Describe, Descriptor, Named, NodeKind};
pub use error::XformError;
#[cfg(feature = "describe")]
pub use node::NodeExt;
pub use node::{
    Action, AlwaysFail, AlwaysSucceed, Condition, DynNode, Node, Outcome, ParallelPolicy, Wait,
    action, condition,
};
#[cfg(feature = "async")]
pub use reactive::async_reactive_transduce;
pub use reactive::{
    Debounce, DefaultErrorHandler, OnError, Reaction, ReactiveStep, Throttle, TimedInput,
    TransducerReactive, reactive_transduce,
};
pub use reducer::{Reducer, Step, transduce};
pub use scheduler::{SchedulerHandle, SimpleScheduler, YieldToken};
pub use sink::{Collect, Count, First, Fold, ForEach, Last};
#[cfg(all(feature = "tracing", feature = "async-nodes"))]
pub use trace::AsyncTraced;
#[cfg(feature = "tracing")]
pub use trace::{Traced, TracedReducer};
pub use transducer::{
    Chunk, Compose, Dedupe, DedupeBy, Enumerate, Filter, FilterMap, FlatMap, Inspect, Map,
    PartitionReducer, Scan, Skip, SkipWhile, Take, TakeWhile, Transducer, TransducerExt, Window,
    ZipReducer, compose,
};
pub use unit_result::{UnitError, UnitResult};
#[cfg(feature = "derive")]
pub use xform_derive::Describe;

#[cfg(all(doctest, feature = "async-nodes", feature = "async"))]
#[doc = include_str!("../README.md")]
mod readme_doctests {}

#[doc(hidden)]
pub mod __private {
    pub use alloc::boxed::Box;
    pub use alloc::vec;
    pub use alloc::vec::Vec;

    #[cfg(feature = "schema")]
    pub fn schema_for_type<T: schemars::JsonSchema>() -> serde_json::Value {
        crate::describe::schema_for_type::<T>()
    }
}
