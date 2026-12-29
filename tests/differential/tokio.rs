use alloc::vec;
use alloc::vec::Vec;

use xform::{AsyncTransducer, xform};

#[tokio::test]
async fn multi_poll_async_suspension_across_cascading_windows_and_composition() {
    let sub = xform!(u32, &'static str {
        chunk(3) =>
        and_then_async(|batch| async move {
            tokio::task::yield_now().await;
            Ok(batch.into_iter().sum::<u32>())
        }) =>
    });

    let pipe = xform!(u32, &'static str {
        flat_map(|x| [x, x + 10]) =>
        take(5) =>
        pipe_async(sub) =>
        map_async(|s| async move {
            tokio::task::yield_now().await;
            s * 2
        }) =>
        reduce(Vec::new(), Vec::push) =>
    });

    let res = tokio::spawn(async move { pipe.collect_async([1, 2, 3]).await })
        .await
        .unwrap();
    assert_eq!(res, Ok(vec![vec![28, 30]]));
}
