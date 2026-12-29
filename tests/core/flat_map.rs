use alloc::vec;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::ops::ControlFlow;

use xform::{AsyncTransducer, StepFlow, SyncTransducer, xform};

use super::block_on_ready;

#[test]
fn flat_map_into_filter_preserves_remaining_batch_items() {
    let make_pipe = || {
        xform!(Vec<u32> {
            ["batch"] flat_map(IntoIterator::into_iter) =>
            ["even"]  filter(|x| *x % 2 == 0) =>
            ["inc"]   map(|x| x + 100) =>
        })
    };

    let input = vec![vec![2, 3, 4, 5, 6], vec![1, 7, 8, 9, 10]];
    let expected = vec![102, 104, 106, 108, 110];

    // 1. collect_sync / drive_sync
    assert_eq!(
        make_pipe().collect_sync(input.clone()),
        Ok(expected.clone())
    );

    // 2. into_iter_sync
    let iter_out: Result<Vec<u32>, Infallible> =
        make_pipe().into_iter_sync(input.clone()).collect();
    assert_eq!(iter_out, Ok(expected.clone()));

    // 3. manual push_sync + flush_sync
    let mut push_pipe = make_pipe();
    let mut pushed = Vec::new();
    for batch in input.clone() {
        let flow = push_pipe
            .push_sync(batch, |item| {
                pushed.push(item);
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        assert!(flow.is_continue());
    }
    assert_eq!(
        push_pipe
            .flush_sync(|_: u32| Ok(ControlFlow::Continue(())))
            .unwrap(),
        StepFlow::Continue
    );
    assert_eq!(pushed, expected);

    // 4. collect_async (automatic sync -> async lifting)
    let async_out = block_on_ready(make_pipe().collect_async(input)).unwrap();
    assert_eq!(async_out, expected);
}

#[test]
fn nested_flat_map_and_flatten_depth_first_equivalence() {
    let make_pipe = || {
        xform!(u32 {
            flat_map(|n| [vec![n, n + 1], vec![], vec![n + 2]]) =>
            flatten() =>
            flat_map(|x| [x * 10, x * 10 + 1]) =>
            filter_map(|v| (v % 3 != 0).then_some(v))
        })
    };

    let input = [1_u32, 4_u32];
    let expected = vec![10, 11, 20, 31, 40, 41, 50, 61];

    assert_eq!(make_pipe().collect_sync(input), Ok(expected.clone()));

    let via_iter: Result<Vec<u32>, Infallible> = make_pipe().into_iter_sync(input).collect();
    assert_eq!(via_iter, Ok(expected.clone()));

    let via_async = block_on_ready(make_pipe().collect_async(input)).unwrap();
    assert_eq!(via_async, expected);
}
