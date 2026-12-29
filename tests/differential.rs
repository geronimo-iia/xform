#![no_std]

extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

#[path = "differential/helpers.rs"]
mod helpers;

#[path = "differential/border_cases.rs"]
mod border_cases;

#[path = "differential/slicing.rs"]
mod slicing;

#[path = "differential/cascading_flush.rs"]
mod cascading_flush;

#[path = "differential/composition.rs"]
mod composition;

#[path = "differential/hygiene.rs"]
mod hygiene;

#[path = "differential/oracle.rs"]
mod oracle;

#[path = "differential/manual_impl.rs"]
mod manual_impl;

#[cfg(feature = "std")]
#[path = "differential/tokio.rs"]
mod tokio_tests;
