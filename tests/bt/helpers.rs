use alloc::vec::Vec;
use core::future::Future;
use core::ops::ControlFlow;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

use xform::SyncTransducer;
use xform::bt::Tick;

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct Drone {
    pub battery: u8,
    pub target_visible: bool,
    pub armed: bool,
    pub safe: bool,
    pub fired: bool,
    pub trace: Vec<&'static str>,
}

impl Drone {
    pub fn new(battery: u8, target_visible: bool, armed: bool, safe: bool) -> Self {
        Self {
            battery,
            target_visible,
            armed,
            safe,
            fired: false,
            trace: Vec::new(),
        }
    }
}

#[derive(Clone, Copy)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn range_usize(&mut self, upper: usize) -> usize {
        usize::try_from(self.next_u64() % (upper as u64)).unwrap()
    }
}

pub fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("future unexpectedly returned Pending"),
    }
}

pub const fn assert_send<T: Send>(_: &T) {}

pub fn tick_sync_once<T, B, Err>(tree: &mut T, bb: B) -> Result<Tick<B>, Err>
where
    T: SyncTransducer<B, Out = Tick<B>, Err = Err>,
{
    let mut out = None;
    let _ = tree.push_sync(bb, |t| {
        out = Some(t);
        Ok(ControlFlow::Continue(()))
    })?;
    Ok(out.expect("behavior tree emits one tick per input"))
}

#[cfg(feature = "tokio")]
pub async fn tick_async_once<T, B, Err>(tree: &mut T, bb: B) -> Result<Tick<B>, Err>
where
    T: xform::AsyncTransducer<B, Out = Tick<B>, Err = Err>,
    B: Send,
    Err: Send,
{
    let mut out = None;
    let _ = tree
        .push_async(bb, |t| {
            out = Some(t);
            core::future::ready(Ok(ControlFlow::Continue(())))
        })
        .await?;
    Ok(out.expect("behavior tree emits one tick per input"))
}
