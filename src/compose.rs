//! Modular binary composition ([`Then`]) for synchronous and asynchronous transducers.

mod piped;
mod then;

pub use piped::Piped;
pub use then::Then;
