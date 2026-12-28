use alloc::rc::Rc;
use alloc::vec;
use alloc::vec::Vec;

use xform::{AsyncTransducer, SyncTransducer, Then, define_transducer, xform};

use super::helpers::{assert_all_four_drivers_eq, block_on_ready};

define_transducer! {
    fn reusable_window_sum(win: usize): u32 => Result<u32, &'static str> {
        ["chunk"] chunk(win) =>
        ["sum"]   map(|c| c.into_iter().sum::<u32>()) =>
    }
}

define_transducer! {
    async fn async_batch_validator(max_sum: u32): u32 => Result<u32, &'static str> {
        ["window"] pipe(reusable_window_sum(2)) =>
        ["check"]  and_then_async(move |sum| async move {
            if sum <= max_sum { Ok(sum * 10) } else { Err("sum_exceeded") }
        }) =>
    }
}

define_transducer! {
    struct StatefulWindowStruct(win: usize): u32 => Result<Vec<u32>, &'static str> {
        dedup() =>
        chunk(win) =>
    }
}

#[test]
fn modular_composition_then_and_pipe_across_all_positions() {
    let p1 = xform!(u32 { map(|x| x + 1) => });
    let p2 = xform!(u32 { chunk(2) => });
    let composed: Then<_, _> = p1.then(p2);
    let _ = (composed.first(), composed.second());
    let (a, b) = composed.into_parts();
    assert_eq!(
        a.then(b).collect_sync([1, 2, 3]),
        Ok(vec![vec![2, 3], vec![4]])
    );

    let full_seq =
        assert_all_four_drivers_eq("pipe_head_mid_tail", &[1_u32, 1, 2, 3, 3, 4, 5], || {
            let dedup_chunk = StatefulWindowStruct::new(2);
            let tail_fold = xform!(u32, &'static str {
                reduce(0_u32, |acc, v| *acc += v) =>
            });
            xform!(u32, &'static str {
                ["head_pipe"] pipe(dedup_chunk) =>
                ["batch_sum"] map(|batch| batch.into_iter().sum::<u32>()) =>
                ["mid_pipe"]  pipe(reusable_window_sum(2)) =>
                ["tail_pipe"] pipe(tail_fold) =>
            })
        });
    assert_eq!(full_seq, vec![Ok(15)]);

    let sole_seq = assert_all_four_drivers_eq("pipe_sole", &[2_u32, 4, 6], || {
        xform!(u32, &'static str {
            pipe(reusable_window_sum(2)) =>
        })
    });
    assert_eq!(sole_seq, vec![Ok(6), Ok(6)]);

    let back_to_back =
        assert_all_four_drivers_eq("pipe_back_to_back", &[1_u32, 2, 3, 4, 5], || {
            let s1 = xform!(u32 { take(4) => chunk(3) });
            let s2 = xform!(Vec<u32> { map(|v| v.len()) => reduce(0, |a, n| *a += n) });
            xform!(u32 {
                pipe(s1) =>
                pipe(s2) =>
            })
        });
    assert_eq!(back_to_back, vec![Ok(4)]);

    let factor = Rc::new(10_u32);
    let rc_sub = xform!(u32 {
        map(move |x| x * (*factor)) =>
        chunk(2) =>
    });
    let rc_outer = xform!(u32 {
        skip(1) =>
        pipe(rc_sub) =>
    })
    .then(xform!(Vec<u32> {
        map(|v| v.into_iter().sum::<u32>()) =>
    }));
    assert_eq!(rc_outer.collect_sync([9, 1, 2, 3]), Ok(vec![30, 30]));
}

#[test]
fn async_only_then_async_and_pipe_async_cascading_flush() {
    let make_async_pipe = || {
        let stage_a = xform!(u32, &'static str {
            filter(|x| *x % 2 == 1) =>
            map_async(|x| async move { x + 1 }) =>
        });
        let stage_b = async_batch_validator(20);
        let stage_c = xform!(u32, &'static str {
            ["async_splice"] pipe_async(stage_b) =>
            ["total"]        reduce(0_u32, |acc, v| *acc += v) =>
        });
        stage_a.then_async(stage_c)
    };

    let ok_res = block_on_ready(make_async_pipe().collect_async([1, 2, 3, 4, 5]));
    assert_eq!(ok_res, Ok(vec![120]));

    let err_res = block_on_ready(make_async_pipe().collect_async([15, 17]));
    assert_eq!(err_res, Err("sum_exceeded"));
}
