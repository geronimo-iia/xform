use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::future::ready;
use core::ops::ControlFlow;
use core::sync::atomic::{AtomicUsize, Ordering};

use xform::{AsyncTransducer, StepFlow, xform};

#[tokio::test]
async fn tokio_spawn_and_std_deadline_defaults() {
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_clone = Arc::clone(&counter);

    let mut pipe = xform!(Vec<u32>, &'static str {
        ["flatten"] flat_map(IntoIterator::into_iter) =>
        ["odd"]     filter(|x| *x % 2 == 1) =>
        ["count"]   inspect(move |_| {
            counter_clone.fetch_add(1, Ordering::SeqCst);
        }) =>
        ["async"]   and_then_async(|x| async move {
            tokio::task::yield_now().await;
            Ok(x * 10)
        }) =>
    });

    assert_eq!(pipe.next_deadline(), None);
    let timeout_flow = pipe
        .poll_timeout_async(std::time::Instant::now(), |_: u32| {
            ready(Ok(ControlFlow::Continue(())))
        })
        .await
        .unwrap();
    assert_eq!(timeout_flow, StepFlow::Continue);

    let handle =
        tokio::spawn(async move { pipe.collect_async(vec![vec![1, 2, 3], vec![4, 5]]).await });
    let res = handle.await.unwrap();
    assert_eq!(res, Ok(vec![10, 30, 50]));
    assert_eq!(counter.load(Ordering::SeqCst), 3);
}
