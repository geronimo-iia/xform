//! Core synchronous and asynchronous transducer traits, step control flow, and macro witnesses.

mod async_sink;
mod async_transducer;
mod bind;
mod builder;
mod fused;
mod step_flow;
mod sync_transducer;

pub use async_sink::{AsyncSink, FnSink};
pub use async_transducer::AsyncTransducer;
pub use bind::{
    bind_async, bind_piped_async, bind_piped_sync, bind_sync, chain_next_async, chain_next_sync,
    chain_sub_async, chain_sub_sync, make_async, make_async_from_marker, make_sync,
    make_sync_from_marker,
};
pub use builder::FusedBuilder;
pub use fused::{
    Fused, RevInto, check_and_then_async, check_filter, check_filter_map, check_filter_map_async,
    check_flat_map, check_inspect, check_map, check_map_async, check_reduce, check_scan,
    check_skip_while, check_take_while, check_try_filter, check_try_filter_map_async,
    check_try_map, none_iter_for,
};
pub use step_flow::StepFlow;
pub use sync_transducer::SyncTransducer;

#[cfg(feature = "std")]
pub use fused::now_instant;
