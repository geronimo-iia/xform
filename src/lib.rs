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
//! - `channel` — `ChannelDriver<A>` and `BoundedChannelDriver<A>` backed by `std::sync::mpsc`
//! - `async` — `TokioChannelDriver<A>`, `BoundedTokioChannelDriver<A>`, `StreamDriver<S>`, and
//!   async-notifying `CancellationToken::cancelled()`
//! - `async-nodes` — `AsyncNode` trait, async composites (`AsyncSequence`, `AsyncSelector`,
//!   `AsyncParallel`, `ConcurrentAsyncParallel`, `ConcurrentAsyncRace`), and async decorators
//!   (`SyncToAsync`, `AsyncInverter`, `AsyncForceSuccess`, `AsyncForceFailure`, `AsyncRepeat`,
//!   `AsyncRetry`, `AsyncNodeMapState`, `AsyncIfThenElse`, `AsyncTimeout`, `Cooldown`)

#[cfg(feature = "async-nodes")]
pub mod async_composite;
#[cfg(feature = "async-nodes")]
pub mod async_decorator;
#[cfg(feature = "async-nodes")]
pub mod async_node;
pub mod bridge;
pub mod composite;
pub mod decorator;
pub mod driver;
pub mod node;
pub mod reactive;
pub mod reducer;
pub mod scheduler;
pub mod sink;
pub mod transducer;
pub mod unit_result;

#[cfg(feature = "async-nodes")]
pub use async_composite::{
    AsyncParallel, AsyncSelector, AsyncSequence, ConcurrentAsyncParallel, ConcurrentAsyncRace,
};
#[cfg(feature = "async-nodes")]
pub use async_decorator::{
    AsyncForceFailure, AsyncForceSuccess, AsyncIfThenElse, AsyncInverter, AsyncNodeMapState,
    AsyncRepeat, AsyncRetry, AsyncTimeout, SyncToAsync,
};
pub use bridge::{BtDrivePolicy, BtReactive, BtReducer, UnitStep};
pub use composite::{Parallel, ReactiveSelector, ReactiveSequence, Selector, Sequence};
pub use decorator::{
    Clock, Cooldown, ForceFailure, ForceSuccess, Guard, IfThenElse, Inverter, NodeMapState, Repeat,
    RepeatUntil, RepeatWhile, Retry, StdClock,
};
pub use node::{
    Action, AlwaysFail, AlwaysSucceed, Condition, DynNode, Node, Outcome, ParallelPolicy, Wait,
    action, condition,
};
pub use reducer::{Reducer, Step, transduce};
pub use scheduler::{SchedulerHandle, SimpleScheduler, YieldToken};
pub use sink::{Collect, Count, First, Fold, ForEach, Last};
pub use transducer::{
    Compose, Filter, FlatMap, Map, Scan, Take, TakeWhile, Transducer, TransducerExt, ZipReducer,
    compose,
};
pub use unit_result::{UnitError, UnitResult};
