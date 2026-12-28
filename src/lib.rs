//! Compile-time loop-fused monadic transducers for push and pull pipelines in pure safe Rust.
//!
//! `xform` compiles a single declarative pipeline definition ([`xform!`] or
//! [`define_transducer!`]) into a flat zero-allocation state machine supporting both
//! synchronous ([`SyncTransducer`]) and asynchronous ([`AsyncTransducer`]) push and pull
//! execution modes under `#![no_std]` + `alloc` and `#![forbid(unsafe_code)]`.

#![no_std]

extern crate alloc;

#[cfg(feature = "std")]
extern crate std;

#[cfg(feature = "tokio")]
pub mod channel;
pub mod compose;
pub mod describe;
mod macros;
#[cfg(feature = "futures")]
pub mod stream;
pub mod traits;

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
