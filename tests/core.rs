#![no_std]

extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

/// Minimal `#![no_std]` single-pass executor for ready futures so `AsyncTransducer`
/// works and is tested even under `--no-default-features --features alloc`.
///
/// # Panics
///
/// Panics if the future returns `Poll::Pending`.
pub fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut fut = pin!(fut);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("expected immediate Poll::Ready in no_std ready executor"),
    }
}

pub const fn assert_send<T: Send>(_: &T) {}

#[path = "core/async_ops.rs"]
mod async_ops;
#[path = "core/capture.rs"]
mod capture;
#[path = "core/define_transducer.rs"]
mod define_transducer;
#[path = "core/fallible.rs"]
mod fallible;
#[path = "core/flat_map.rs"]
mod flat_map;
#[path = "core/hygiene.rs"]
mod hygiene;
#[path = "core/inference.rs"]
mod inference;
#[path = "core/push_async.rs"]
mod push_async;
#[path = "core/sink.rs"]
mod sink;
#[cfg(feature = "std")]
#[path = "core/tokio.rs"]
mod tokio;
#[path = "core/zst.rs"]
mod zst;
