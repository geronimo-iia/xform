use alloc::string::{String, ToString};
use alloc::vec;
use core::sync::atomic::{AtomicUsize, Ordering};

use xform::{SyncTransducer, xform};

#[test]
fn multi_stage_method_inference_without_closure_type_annotations() {
    let tapped = AtomicUsize::new(0);
    let pipe = xform!(String {
        ["trim"]    map(|s| s.trim().to_string()) =>
        ["nonempty"] filter(|s| !s.is_empty()) =>
        ["tap"]     tap(|_| { tapped.fetch_add(1, Ordering::Relaxed); }) =>
        ["len"]     map(|s| s.len()) =>
        ["inspect"] inspect(|n| assert!(*n > 0)) =>
        ["range"]   flat_map(|n| 0..n) =>
        ["ones"]    map(|i| i.count_ones() + 1)
    });

    let out = pipe
        .collect_sync(["  hi ".to_string(), "   ".to_string(), "rust".to_string()])
        .unwrap();
    assert_eq!(tapped.load(Ordering::Relaxed), 2);
    assert_eq!(out, vec![1, 2, 1, 2, 2, 3]);
}
