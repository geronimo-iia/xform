//! Phase 3 integration tests: zero-`unsafe` `SafeAsyncStream`, Tokio `run_channel`,
//! biased `CancellationToken` preemption, and time-windowed `chunk_timeout`.

#[path = "async_tokio/chunk_timeout.rs"]
mod chunk_timeout;
#[path = "async_tokio/hygiene.rs"]
mod hygiene;

#[cfg(feature = "futures")]
#[path = "async_tokio/stream.rs"]
mod stream;

#[cfg(feature = "tokio")]
#[path = "async_tokio/channel.rs"]
mod channel;
