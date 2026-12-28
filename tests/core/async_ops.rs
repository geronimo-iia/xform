use alloc::vec;

use xform::{AsyncTransducer, xform};

use super::block_on_ready;

#[test]
fn async_only_operators_work_in_no_std_executor() {
    let pipe = xform!(u32, &'static str {
        ["double"]     map_async(|x| async move { x * 2 }) =>
        ["nonzero"]    filter_map_async(|x| async move { (x > 0).then_some(x + 1) }) =>
        ["under_20"]   try_filter_map_async(|x| async move {
            if x > 20 {
                Err("too_big")
            } else if x % 3 == 0 {
                Ok(None)
            } else {
                Ok(Some(x))
            }
        }) =>
        ["stringify"]  and_then_async(|x| async move { Ok(x * 10) }) =>
    });

    assert_eq!(
        block_on_ready(pipe.collect_async([0, 1, 2, 4, 5])),
        Ok(vec![50, 110])
    );

    let failing_pipe = xform!(u32, &'static str {
        try_filter_map_async(|x| async move {
            if x > 10 { Err("overflow") } else { Ok(Some(x)) }
        }) =>
    });
    assert_eq!(
        block_on_ready(failing_pipe.collect_async([1, 15, 2])),
        Err("overflow")
    );
}
