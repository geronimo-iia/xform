use xform::{SyncTransducer, xform};

fn main() {
    let pipe = xform!(u32, &'static str {
        and_then_async(|x| async move { Ok(x + 1) }) =>
    });
    let _iter = pipe.into_iter_sync([1, 2, 3]);
}
