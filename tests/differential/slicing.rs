use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::mem::size_of;
use core::sync::atomic::{AtomicUsize, Ordering};

use xform::{StepFlow, SyncTransducer, xform};

use super::helpers::assert_all_four_drivers_eq;

#[test]
fn take_zero_and_exact_nth_source_done_without_extra_upstream_pull() {
    let pulled = Arc::new(AtomicUsize::new(0));

    let pulled_drive = Arc::clone(&pulled);
    let counting_up = (1..=10_u32).inspect(move |_| {
        pulled_drive.fetch_add(1, Ordering::SeqCst);
    });
    let out = xform!(u32 { take(3) => map(|x| x * 10) })
        .collect_sync(counting_up)
        .unwrap();
    assert_eq!(out, vec![10, 20, 30]);
    assert_eq!(pulled.load(Ordering::SeqCst), 3);

    pulled.store(0, Ordering::SeqCst);
    let pulled_iter = Arc::clone(&pulled);
    let counting_up_iter = (1..=10_u32).inspect(move |_| {
        pulled_iter.fetch_add(1, Ordering::SeqCst);
    });
    let iter_out: Vec<u32> = xform!(u32 { take(3) => map(|x| x * 10) })
        .into_iter_sync(counting_up_iter)
        .map(Result::unwrap)
        .collect();
    assert_eq!(iter_out, vec![10, 20, 30]);
    assert_eq!(pulled.load(Ordering::SeqCst), 3);

    let mut zero_pipe = xform!(u32 { take(0) => map(|x| x + 1) });
    assert_eq!(
        zero_pipe.push_sync(42, |_| panic!("take(0) must never emit")),
        Ok(StepFlow::SourceDone)
    );
    assert_eq!(
        assert_all_four_drivers_eq("take(0)", &[1_u32, 2, 3], || {
            xform!(u32 { take(0) => map(|x| x + 1) })
        }),
        vec![]
    );
    assert_eq!(
        assert_all_four_drivers_eq("take(0) empty", &[], || {
            xform!(u32 { take(0) => reduce(99_u32, |a, x| *a += x) })
        }),
        vec![Ok(99)]
    );
}

#[test]
fn skip_take_while_skip_while_enumerate_and_dedup() {
    let seq = assert_all_four_drivers_eq(
        "skip_enumerate_take_while",
        &[10_u32, 20, 30, 40, 5, 50],
        || {
            xform!(u32 {
                ["skip2"] skip(2) =>
                ["enum"]  enumerate() =>
                ["while"] take_while(|(_, v)| *v >= 30) =>
            })
        },
    );
    assert_eq!(seq, vec![Ok((0, 30)), Ok((1, 40))]);

    let pred_calls = Arc::new(AtomicUsize::new(0));
    let seq_sw = assert_all_four_drivers_eq("skip_while_once", &[1_u32, 2, 5, 1, 2], || {
        let calls = Arc::clone(&pred_calls);
        calls.store(0, Ordering::SeqCst);
        xform!(u32 {
            skip_while(move |x| {
                calls.fetch_add(1, Ordering::SeqCst);
                *x < 5
            }) =>
        })
    });
    assert_eq!(seq_sw, vec![Ok(5), Ok(1), Ok(2)]);
    assert_eq!(pred_calls.load(Ordering::SeqCst), 3);

    let seq_dedup = assert_all_four_drivers_eq(
        "dedup",
        &[1_u32, 1, 2, 2, 2, 1, 3, 3, 1, 1],
        || xform!(u32 { dedup() => }),
    );
    assert_eq!(seq_dedup, vec![Ok(1), Ok(2), Ok(1), Ok(3), Ok(1)]);
}

#[test]
fn scan_infers_accumulator_without_type_annotations_and_chunk_batch_niche() {
    assert_eq!(size_of::<Option<Vec<u32>>>(), size_of::<Vec<u32>>());

    let scanned = assert_all_four_drivers_eq("scan_inferred", &[1_u32, 2, 3, 4], || {
        xform!(u32 {
            scan(0, |acc, x| {
                *acc += x;
                *acc * 10
            }) =>
        })
    });
    assert_eq!(scanned, vec![Ok(10), Ok(30), Ok(60), Ok(100)]);

    let str_scanned = assert_all_four_drivers_eq("scan_string", &['a', 'b', 'c'], || {
        xform!(char {
            scan(String::new(), |buf, ch| {
                buf.push(ch);
                buf.len()
            }) =>
        })
    });
    assert_eq!(str_scanned, vec![Ok(1), Ok(2), Ok(3)]);

    let chunked = assert_all_four_drivers_eq(
        "chunk(3)",
        &[1_u32, 2, 3, 4, 5],
        || xform!(u32 { chunk(3) => }),
    );
    assert_eq!(chunked, vec![Ok(vec![1, 2, 3]), Ok(vec![4, 5])]);

    let chunked_empty = assert_all_four_drivers_eq(
        "chunk(3) empty",
        &[] as &[u32],
        || xform!(u32 { chunk(3) => }),
    );
    assert_eq!(chunked_empty, vec![]);

    let batched = assert_all_four_drivers_eq(
        "batch(3)",
        &[1_u32, 2, 3, 4, 5],
        || xform!(u32 { batch(3) => }),
    );
    assert_eq!(batched, vec![Ok(vec![1, 2, 3])]);
}

#[test]
#[should_panic(expected = "chunk(n) requires n > 0")]
fn chunk_zero_panics_at_construction() {
    let _ = xform!(u32 { chunk(0) => });
}

#[test]
#[should_panic(expected = "batch(n) requires n > 0")]
fn batch_zero_panics_at_construction() {
    let _ = xform!(u32 { batch(0) => });
}
