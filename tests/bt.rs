//! Behavior Tree (`xform::bt`) integration tests: stateless fusion, composition,
//! stateful memory composites, loops/retries, differential parity, Tokio timers/parallelism,
//! tracing, and `#![no_implicit_prelude]` hygiene.

#![cfg(feature = "bt")]

extern crate alloc;

#[path = "bt/helpers.rs"]
mod helpers;

#[path = "bt/border_cases.rs"]
mod border_cases;

#[path = "bt/composition.rs"]
mod composition;
#[path = "bt/core.rs"]
mod core_ops;
#[path = "bt/decorators.rs"]
mod decorators;
#[path = "bt/hygiene.rs"]
mod hygiene;
#[path = "bt/memory.rs"]
mod memory;
#[path = "bt/oracle.rs"]
mod oracle;

#[cfg(feature = "tracing")]
#[path = "bt/tracing.rs"]
mod tracing_tests;

#[cfg(feature = "tokio")]
#[path = "bt/tokio_parallel.rs"]
mod tokio_parallel;
#[cfg(feature = "tokio")]
#[path = "bt/tokio_timers.rs"]
mod tokio_timers;
