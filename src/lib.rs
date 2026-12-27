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

// Silence `cargo::unused_dependencies` warnings for optional dependencies wired in Phases 3–4.
#[cfg(feature = "futures")]
use futures_core as _;
#[cfg(feature = "tracing")]
use tracing as _;
#[cfg(feature = "tokio")]
use {tokio as _, tokio_util as _};

mod macros;
pub mod traits;

pub use traits::{AsyncTransducer, StepFlow, SyncTransducer};

/// Internal macro runtime and type-inference witnesses. Not part of the public semver surface.
#[doc(hidden)]
pub mod __private {
    pub use crate::traits::{
        Fused, FusedBuilder, RevInto, bind_async, bind_sync, check_and_then_async, check_filter,
        check_filter_map, check_filter_map_async, check_flat_map, check_inspect, check_map,
        check_map_async, check_try_filter, check_try_filter_map_async, check_try_map, make_async,
        make_sync, none_iter_for,
    };
}
