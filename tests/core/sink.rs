use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::ops::ControlFlow;
use core::sync::atomic::{AtomicUsize, Ordering};

use xform::{StepFlow, SyncTransducer, xform};

#[test]
fn sink_break_returns_sink_closed_immediately() {
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_clone = Arc::clone(&seen);

    let mut pipe = xform!(u32 {
        flat_map(|x| [x, x + 1, x + 2]) =>
        inspect(move |_| {
            seen_clone.fetch_add(1, Ordering::SeqCst);
        }) =>
    });

    let mut collected = Vec::new();
    let flow = pipe
        .push_sync(10, |item| {
            collected.push(item);
            if collected.len() == 2 {
                Ok(ControlFlow::Break(()))
            } else {
                Ok(ControlFlow::Continue(()))
            }
        })
        .unwrap();

    assert_eq!(flow, StepFlow::SinkClosed);
    assert_eq!(ControlFlow::from(flow), ControlFlow::Break(()));
    assert_eq!(collected, vec![10, 11]);
    assert_eq!(seen.load(Ordering::SeqCst), 2);
}
