use alloc::vec;
use core::mem::size_of_val;

use xform::{SyncTransducer, xform};

#[test]
fn stateless_three_stage_pipeline_is_zero_sized() {
    let stateless_3_stage = xform!(u32 {
        map(|x| x + 1) =>
        filter(|x| *x % 2 == 0) =>
        map(|x| x * 10) =>
    });

    assert_eq!(size_of_val(&stateless_3_stage), 0);
    assert_eq!(
        stateless_3_stage.collect_sync([1, 2, 3, 4, 5]),
        Ok(vec![20, 40, 60])
    );
}

#[test]
fn deep_multi_stage_pipeline_remains_zero_sized() {
    let deep = xform!(u32, &'static str {
        map(|x| x + 1) =>
        filter(|x| *x > 0) =>
        map(|x| x * 2) =>
        filter_map(Some) =>
        inspect(|_| {}) =>
        tap(|_| {}) =>
        try_map(Ok) =>
        and_then(Ok) =>
        try_filter(|_| Ok(true)) =>
        map(|x| x + 3) =>
        filter(|x| *x % 2 == 1) =>
        map(|x| x - 1) =>
    });

    assert_eq!(size_of_val(&deep), 0);
    assert_eq!(deep.collect_sync([1, 2]), Ok(vec![6, 8]));
}
