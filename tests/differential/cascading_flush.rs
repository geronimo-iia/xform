use alloc::vec;
use alloc::vec::Vec;

use xform::xform;

use super::helpers::assert_all_four_drivers_eq;

#[test]
fn progressive_cascading_flush_chains() {
    let take_reduce =
        assert_all_four_drivers_eq("take(3)=>reduce", &[10_u32, 20, 30, 40, 50], || {
            xform!(u32 {
                take(3) =>
                reduce(0, |acc, x| *acc += x) =>
            })
        });
    assert_eq!(take_reduce, vec![Ok(60)]);

    let chunk_map_reduce =
        assert_all_four_drivers_eq("chunk(3)=>map=>reduce", &[1_u32, 2, 3, 4, 5], || {
            xform!(u32 {
                chunk(3) =>
                map(|c| c.into_iter().sum::<u32>() * 2) =>
                fold(100, |acc, s| *acc += s) =>
            })
        });
    assert_eq!(chunk_map_reduce, vec![Ok(130)]);

    let chunk_flat_rev_chunk = assert_all_four_drivers_eq(
        "chunk(3)=>flat_map(rev)=>chunk(2)",
        &[1_u32, 2, 3, 4, 5],
        || {
            xform!(u32 {
                chunk(3) =>
                flat_map(|mut c| {
                    c.reverse();
                    c
                }) =>
                chunk(2) =>
            })
        },
    );
    assert_eq!(
        chunk_flat_rev_chunk,
        vec![Ok(vec![3, 2]), Ok(vec![1, 5]), Ok(vec![4])]
    );

    let four_stage_cascade = assert_all_four_drivers_eq(
        "chunk(3)=>flat_map(rev)=>chunk(2)=>reduce",
        &[1_u32, 2, 3, 4, 5],
        || {
            xform!(u32 {
                chunk(3) =>
                flat_map(|mut c| {
                    c.reverse();
                    c
                }) =>
                chunk(2) =>
                reduce(Vec::new(), |acc, pair| acc.push(pair.len())) =>
            })
        },
    );
    assert_eq!(four_stage_cascade, vec![Ok(vec![2, 2, 1])]);

    let nested_cut = assert_all_four_drivers_eq(
        "flat_map=>try_map=>take=>flat_map=>reduce",
        &[10_u32, 20],
        || {
            xform!(u32, &'static str {
                flat_map(|x| [x, x + 1, x + 2]) =>
                try_map(|x| if x == 12 { Err("must_not_reach_12") } else { Ok(x) }) =>
                take(2) =>
                flat_map(|y| [y, y * 10]) =>
                reduce(0_u32, |acc, z| *acc += z) =>
            })
        },
    );
    assert_eq!(nested_cut, vec![Ok(231)]);
}
