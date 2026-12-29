//! Compile-time loop-fused monadic transducers for push and pull pipelines in pure safe Rust.
//!
//! `xform` compiles a single declarative pipeline definition ([`xform!`] or
//! [`define_transducer!`]) into a flat, zero-allocation state machine that drives all four
//! execution quadrants under `#![no_std]` + `alloc` and `#![forbid(unsafe_code)]`:
//!
//! - **Sync Pull:** [`SyncTransducer::into_iter_sync`] (`Iterator`) and
//!   [`SyncTransducer::drive_sync`] / [`SyncTransducer::collect_sync`]
//! - **Sync Push:** [`SyncTransducer::push_sync`] + [`SyncTransducer::flush_sync`]
//! - **Async Pull (`futures`):** [`AsyncTransducer::into_stream`] ([`SafeAsyncStream`])
//! - **Async Push (`tokio`):** [`AsyncTransducer::push_async`] +
//!   [`AsyncTransducer::flush_async`] and [`AsyncTransducer::run_channel`]
//! - **Introspection:** automatic [`Describe`] with [`PipelineDescriptor::to_mermaid`] and
//!   [`PipelineDescriptor::to_tree_string`]
//!
//! # Quick Start
//!
//! ```
//! use xform::{Describe, SyncTransducer, xform};
//!
//! let pipe = xform!(u32 {
//!     ["expand"] flat_map(|n| [n, n * 10]) =>
//!     ["even"]   filter(|x| *x % 2 == 0) =>
//!     ["window"] chunk(2) =>
//!     ["sum"]    map(|c| c.into_iter().sum::<u32>()) =>
//! });
//!
//! assert_eq!(pipe.describe().stages.len(), 4);
//! assert_eq!(pipe.collect_sync([1, 2, 3]).unwrap(), vec![12, 50]);
//! ```

#![no_std]
#![warn(missing_docs)]

extern crate alloc;

#[cfg(feature = "std")]
extern crate std;

#[cfg(feature = "bt")]
pub mod bt;
#[cfg(feature = "tokio")]
pub mod channel;
pub mod compose;
pub mod describe;
mod macros;
#[cfg(feature = "futures")]
pub mod stream;
pub mod traits;

#[cfg(feature = "bt")]
pub use bt::{BtStatus, Tick};
#[cfg(feature = "tokio")]
pub use channel::StopReason;
pub use compose::Then;
pub use describe::{Describe, PipelineDescriptor, StageDescriptor, StageKind};
#[cfg(feature = "futures")]
pub use stream::SafeAsyncStream;
pub use traits::{AsyncTransducer, StepFlow, SyncTransducer};

/// Internal macro runtime and type-inference witnesses. Not part of the public semver surface.
#[doc(hidden)]
pub mod __private {
    #[cfg(feature = "bt")]
    pub use crate::bt::{BtBuilder, make_bt_async, make_bt_sync};
    #[cfg(all(feature = "bt", feature = "tokio"))]
    pub use crate::bt::{bt_race_2, bt_sleep, bt_tick_async, bt_timeout};
    pub use crate::compose::{Piped, Then};
    pub use crate::describe::{trace_stage_enter, trace_stage_error};
    #[cfg(feature = "std")]
    pub use crate::traits::now_instant;
    pub use crate::traits::{
        AsyncSink, FnSink, Fused, FusedBuilder, RevInto, bind_async, bind_piped_async,
        bind_piped_sync, bind_sync, chain_next_async, chain_next_sync, chain_sub_async,
        chain_sub_sync, check_and_then_async, check_filter, check_filter_map,
        check_filter_map_async, check_flat_map, check_inspect, check_map, check_map_async,
        check_reduce, check_scan, check_skip_while, check_take_while, check_try_filter,
        check_try_filter_map_async, check_try_map, make_async, make_async_from_marker, make_sync,
        make_sync_from_marker, none_iter_for,
    };
    pub use alloc::borrow::Cow;
    pub use alloc::format;
    pub use alloc::vec::Vec;
}
