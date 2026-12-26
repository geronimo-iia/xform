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
//! - `channel` — `ChannelDriver<A>` backed by `std::sync::mpsc`
//! - `async` — `TokioChannelDriver<A>` backed by `tokio::sync::mpsc`
//! - `async-nodes` — `AsyncNode` trait + async composites (`AsyncSequence`, `AsyncSelector`,
//!   `AsyncParallel`, `ConcurrentAsyncParallel`); uses `futures-util` for `join_all`

#[cfg(feature = "async-nodes")]
pub mod async_composite;
#[cfg(feature = "async-nodes")]
pub mod async_node;
pub mod composite;
pub mod decorator;
pub mod driver;
pub mod node;
pub mod reactive;
pub mod reducer;
pub mod scheduler;
pub mod transducer;
pub mod unit_result;

#[cfg(feature = "async-nodes")]
pub use async_composite::{AsyncParallel, AsyncSelector, AsyncSequence, ConcurrentAsyncParallel};
pub use composite::{Parallel, Selector, Sequence};
pub use decorator::{Inverter, NodeMapState, Repeat};
pub use node::{
    Action, AlwaysFail, AlwaysSucceed, Condition, DynNode, Node, Outcome, ParallelPolicy, Wait,
    action, condition,
};
pub use reducer::{Reducer, Step, transduce};
pub use scheduler::{SchedulerHandle, SimpleScheduler, YieldToken};
pub use transducer::{
    Compose, Filter, FlatMap, Map, Scan, Take, TakeWhile, Transducer, TransducerExt, ZipReducer,
    compose,
};
pub use unit_result::{UnitError, UnitResult};
