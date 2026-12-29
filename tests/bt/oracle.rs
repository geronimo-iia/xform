use alloc::vec::Vec;
use core::future::ready;
use core::ops::ControlFlow;

use xform::bt::{BtStatus, Tick};
use xform::{AsyncTransducer, SyncTransducer, bt};

use super::helpers::{SplitMix64, block_on_ready};

#[test]
#[allow(clippy::too_many_lines)]
fn differential_parity_across_100_random_tick_sequences() {
    let mut rng = SplitMix64::new(0xB702_CAFE_D00D);

    for case in 0..100_usize {
        let len = 1 + rng.range_usize(12);
        let inputs: Vec<i32> = (0..len)
            .map(|_| i32::try_from(rng.next_u64() % 11).unwrap() - 3)
            .collect();

        let make_tree = || {
            let mut local_rng = SplitMix64::new(0x1234 + case as u64);
            bt!(i32 {
                sequence_mem [
                    guard(|x| *x >= 0, repeat_while(|x| *x < 3, action(|x| {
                        *x += 1;
                        BtStatus::Success
                    }))),
                    fallback_mem [
                        switch(
                            |x| x.rem_euclid(3),
                            {
                                0 => retry_ticks(2, action(|x| {
                                    *x += 2;
                                    if *x % 4 == 0 {
                                        BtStatus::Success
                                    } else {
                                        BtStatus::Failure
                                    }
                                })),
                                1 => sequence_threshold(2, [
                                    condition(|x| *x > 0),
                                    action(|x| { *x += 5; BtStatus::Success }),
                                    condition(|x| *x > 20),
                                ]),
                            },
                            run_once(action(|x| { *x -= 1; BtStatus::Success })),
                        ),
                        random_fallback(
                            move |b| local_rng.range_usize(b),
                            [
                                action(|x| { *x += 1; BtStatus::Failure }),
                                action(|x| { *x *= 2; BtStatus::Success }),
                            ]
                        ),
                    ],
                ]
            })
        };

        // 1. into_iter_sync
        let iter_res: Vec<Tick<i32>> = make_tree()
            .into_iter_sync(inputs.iter().copied())
            .map(Result::unwrap)
            .collect();

        // 2. drive_sync
        let mut drive_res = Vec::new();
        make_tree()
            .drive_sync(inputs.iter().copied(), |t| {
                drive_res.push(t);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();

        // 3. item-by-item push_sync + flush_sync
        let mut push_sync_res = Vec::new();
        let mut ps = make_tree();
        for &x in &inputs {
            let _ = ps
                .push_sync(x, |t| {
                    push_sync_res.push(t);
                    Ok(ControlFlow::Continue(()))
                })
                .unwrap();
        }
        let _ = ps
            .flush_sync(|t| {
                push_sync_res.push(t);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();

        // 4. push_async + flush_async
        let mut async_push_res = Vec::new();
        let mut pa = make_tree();
        for &x in &inputs {
            let _ = block_on_ready(pa.push_async(x, |t| {
                async_push_res.push(t);
                ready(Ok(ControlFlow::Continue(())))
            }))
            .unwrap();
        }
        let _ = block_on_ready(pa.flush_async(|t| {
            async_push_res.push(t);
            ready(Ok(ControlFlow::Continue(())))
        }))
        .unwrap();

        assert_eq!(iter_res, drive_res, "drive_sync mismatch on case {case}");
        assert_eq!(iter_res, push_sync_res, "push_sync mismatch on case {case}");
        assert_eq!(
            iter_res, async_push_res,
            "push_async mismatch on case {case}"
        );

        // 5. into_stream (when `futures` feature enabled)
        #[cfg(feature = "futures")]
        {
            use futures_util::StreamExt as _;
            let stream_res: Vec<Tick<i32>> = block_on_ready(
                make_tree()
                    .into_stream(futures_util::stream::iter(inputs.clone()))
                    .map(Result::unwrap)
                    .collect(),
            );
            assert_eq!(iter_res, stream_res, "into_stream mismatch on case {case}");
        }
    }
}
