use alloc::vec;
use alloc::vec::Vec;
use core::future::ready;
use core::mem::size_of_val;
use core::ops::ControlFlow;

use xform::{AsyncTransducer, StepFlow, xform};

use super::{assert_send, block_on_ready};

#[test]
fn push_async_future_size_and_send_bound() {
    let mut pipe = xform!(Vec<u32>, &'static str {
        ["expand"] flat_map(IntoIterator::into_iter) =>
        ["filter"] filter(|x| *x >= 10) =>
        ["scale"]  map(|x| u64::from(x) * 2) =>
        ["rpc"]    and_then_async(|x| async move {
            if x <= 100 {
                Ok(x + 1)
            } else {
                Err("limit_exceeded")
            }
        }) =>
    });

    assert_send(&pipe);

    let mut out = Vec::new();
    {
        let push_async_fut = pipe.push_async(vec![5, 10, 20], |item| {
            out.push(item);
            ready(Ok(ControlFlow::Continue(())))
        });
        assert_send(&push_async_fut);
        assert!(
            size_of_val(&push_async_fut) <= 128,
            "expected fused push_async future <= 128 bytes, got {} bytes",
            size_of_val(&push_async_fut)
        );
        let flow = block_on_ready(push_async_fut).unwrap();
        assert_eq!(flow, StepFlow::Continue);
    }

    assert_eq!(out, vec![21, 41]);
}
