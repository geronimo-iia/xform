use core::time::Duration;
use xform::bt::BtStatus;
use xform::bt;

struct NotClone(u32);

fn main() {
    let _tree = bt!(NotClone {
        timeout(Duration::from_millis(10), action(|s| {
            s.0 += 1;
            BtStatus::Success
        }))
    });
}
