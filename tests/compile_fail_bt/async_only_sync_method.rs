use xform::bt::BtStatus;
use xform::{SyncTransducer, bt};

fn main() {
    let tree = bt!(u32 {
        action_async(|x| async move { (x + 1, BtStatus::Success) })
    });
    let _ = tree.collect_sync([1, 2]);
}
