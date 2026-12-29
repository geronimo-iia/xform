//! Phase 4 tests: compile-time `Describe` introspection, Mermaid/tree exporters,
//! `serde_json` round-trips, and `tracing` hooks.

#[path = "describe/anonymous.rs"]
mod anonymous;
#[path = "describe/composition.rs"]
mod composition;
#[path = "describe/export.rs"]
mod export;
#[path = "describe/fixtures.rs"]
mod fixtures;
#[path = "describe/hygiene.rs"]
mod hygiene;
#[path = "describe/named.rs"]
mod named;
#[cfg(feature = "serde")]
#[path = "describe/serde.rs"]
mod serde;
#[cfg(feature = "tracing")]
#[path = "describe/tracing.rs"]
mod tracing;
