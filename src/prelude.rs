//! Convenience prelude re-exporting core traits, transducers, sinks, composites, decorators,
//! drivers, reactive adapters, errors, and construction macros.

#[cfg(feature = "async-nodes")]
pub use crate::async_composite::{
    AsyncParallel, AsyncSelector, AsyncSequence, ConcurrentAsyncParallel, ConcurrentAsyncRace,
};
#[cfg(all(feature = "async-nodes", feature = "async"))]
pub use crate::async_decorator::AsyncTimeout;
#[cfg(feature = "async-nodes")]
pub use crate::async_decorator::{
    AsyncForceFailure, AsyncForceSuccess, AsyncIfThenElse, AsyncInverter, AsyncNodeMapState,
    AsyncRepeat, AsyncRetry, SyncToAsync,
};
#[cfg(feature = "async-nodes")]
pub use crate::async_node::{AsyncNode, DynAsyncNode};
pub use crate::bridge::{BtDrivePolicy, BtReactive, BtReducer, UnitStep};
pub use crate::composite::{
    Parallel, ReactiveSelector, ReactiveSequence, Selector, Sequence, Switch,
};
#[cfg(feature = "std")]
pub use crate::decorator::StdClock;
pub use crate::decorator::{
    Clock, Cooldown, ForceFailure, ForceSuccess, Guard, IfThenElse, Inverter, NodeMapState, Repeat,
    RepeatUntil, RepeatWhile, Retry,
};
#[cfg(feature = "describe")]
pub use crate::describe::{Describe, Descriptor, Named, NodeKind};
pub use crate::driver::{
    BatchDriver, CancellationHandle, CancellationToken, Driver, DriverExt, IterDriver,
    MulticastDriver, MulticastPolicy,
};
#[cfg(feature = "channel")]
pub use crate::driver::{BoundedChannelDriver, ChannelDriver};
#[cfg(feature = "async")]
pub use crate::driver::{BoundedTokioChannelDriver, StreamDriver, TokioChannelDriver};
pub use crate::error::XformError;
#[cfg(feature = "describe")]
pub use crate::node::NodeExt;
pub use crate::node::{
    Action, AlwaysFail, AlwaysSucceed, Condition, DynNode, Node, Outcome, ParallelPolicy, Wait,
    action, condition,
};
#[cfg(feature = "async")]
pub use crate::reactive::async_reactive_transduce;
pub use crate::reactive::{
    Debounce, DefaultErrorHandler, OnError, Reaction, ReactiveStep, Throttle, TimedInput,
    TransducerReactive, reactive_transduce,
};
pub use crate::reducer::{Reducer, Step, transduce};
pub use crate::scheduler::{SchedulerHandle, SimpleScheduler, YieldToken};
pub use crate::sink::{Collect, Count, First, Fold, ForEach, Last};
#[cfg(all(feature = "tracing", feature = "async-nodes"))]
pub use crate::trace::AsyncTraced;
#[cfg(feature = "tracing")]
pub use crate::trace::{Traced, TracedReducer};
pub use crate::transducer::{
    Chunk, Compose, Dedupe, DedupeBy, Enumerate, Filter, FilterMap, FlatMap, Inspect, Map,
    PartitionReducer, Scan, Skip, SkipWhile, Take, TakeWhile, Transducer, TransducerExt, Window,
    ZipReducer, compose,
};
pub use crate::unit_result::{UnitError, UnitResult};
pub use crate::{parallel, reactive_selector, reactive_sequence, selector, sequence};
#[cfg(feature = "derive")]
pub use xform_derive::Describe;
