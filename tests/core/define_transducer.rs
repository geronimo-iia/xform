use alloc::vec;
use alloc::vec::Vec;
use core::mem::size_of_val;

use xform::{AsyncTransducer, SyncTransducer, define_transducer};

use super::block_on_ready;

define_transducer! {
    /// Reusable fallible sync+async factory.
    pub fn scale_above(min: u32, factor: u32): u32 => Result<u32, &'static str> {
        ["min"]   filter(move |x| *x >= min) =>
        ["scale"] try_map(move |x| x.checked_mul(factor).ok_or("mul_overflow")) =>
    }
}

define_transducer! {
    /// Reusable infallible sync+async factory.
    pub fn expand_pairs(delta: u32): u32 => u32 {
        flat_map(move |x| [x, x + delta]) =>
    }
}

define_transducer! {
    /// Reusable async-only factory.
    pub async fn async_adder(bonus: u32): u32 => Result<u32, &'static str> {
        ["add"] and_then_async(move |x| async move {
            x.checked_add(bonus).ok_or("add_overflow")
        }) =>
    }
}

define_transducer! {
    /// Nominal zero-arg ZST struct transducer.
    pub struct DoubleEven: u32 => u32 {
        filter(|x| *x % 2 == 0) =>
        map(|x| x * 2) =>
    }
}

define_transducer! {
    /// Nominal parameterized fallible struct transducer.
    pub struct CheckedScaler(factor: u32): u32 => Result<u32, &'static str> {
        try_map(move |x| x.checked_mul(factor).ok_or("overflow")) =>
    }
}

define_transducer! {
    /// Nominal async-only struct transducer.
    pub async struct AsyncMultiplier(factor: u32): u32 => u32 {
        map_async(move |x| async move { x * factor }) =>
    }
}

#[test]
fn define_transducer_factories_and_nominal_structs() {
    assert_eq!(scale_above(5, 3).collect_sync([2, 5, 10]), Ok(vec![15, 30]));
    assert_eq!(
        block_on_ready(scale_above(5, 3).collect_async([2, 5, 10])),
        Ok(vec![15, 30])
    );
    assert_eq!(
        scale_above(1, u32::MAX).collect_sync([2]),
        Err("mul_overflow")
    );

    assert_eq!(
        expand_pairs(100).collect_sync([1, 2]),
        Ok(vec![1, 101, 2, 102])
    );
    assert_eq!(
        block_on_ready(async_adder(7).collect_async([3, 10])),
        Ok(vec![10, 17])
    );

    let zst_struct = DoubleEven::new();
    assert_eq!(size_of_val(&zst_struct), 0);
    assert_eq!(zst_struct.collect_sync([1, 2, 3, 4]), Ok(vec![4, 8]));

    let scaler = CheckedScaler::new(4);
    assert_eq!(
        scaler.into_iter_sync([2, 5]).collect::<Result<Vec<_>, _>>(),
        Ok(vec![8, 20])
    );

    let async_mul = AsyncMultiplier::new(9);
    assert_eq!(
        block_on_ready(async_mul.collect_async([2, 3])),
        Ok(vec![18, 27])
    );
}
