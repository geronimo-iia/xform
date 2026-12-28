use alloc::rc::Rc;
use alloc::vec;
use core::mem::size_of_val;

use xform::{SyncTransducer, xform};

#[test]
fn local_capture_and_non_send_rc_sync_pipeline() {
    let offset = 15_u32;
    let mut index = 0_u32;
    let capturing = xform!(u32 {
        map(move |x| {
            index += 1;
            x + offset + index
        }) =>
    });
    assert!(size_of_val(&capturing) > 0);
    assert_eq!(capturing.collect_sync([10, 20]), Ok(vec![26, 37]));

    // Verify `!Send` (`Rc<u32>`) works cleanly in `SyncTransducer` without trivial-bound errors
    let local_factor = Rc::new(3_u32);
    let non_send_pipe = xform!(Rc<u32> {
        map(move |v| (*v) * (*local_factor)) =>
    });
    assert_eq!(
        non_send_pipe.collect_sync([Rc::new(4), Rc::new(7)]),
        Ok(vec![12, 21])
    );
}
