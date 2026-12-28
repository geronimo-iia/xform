//! Example 01: Driving a single `xform!` pipeline across all synchronous execution modes:
//! 1. External pull (`into_iter_sync` -> standard `Iterator`)
//! 2. Internal pull (`drive_sync` / `collect_sync` -> zero-overhead fused loop)
//! 3. Incremental push (`push_sync` + `flush_sync` -> actors, callbacks, streaming parsers)

use core::ops::ControlFlow;

use xform::{StepFlow, SyncTransducer, xform};

fn make_pipeline(threshold: u32) -> impl SyncTransducer<u32, Out = Vec<u32>, Err = &'static str> {
    xform!(u32, &'static str {
        ["keep"]    filter(move |x| *x >= threshold) =>
        ["validate"] try_map(|x| if x == 999 { Err("poison value") } else { Ok(x * 10) }) =>
        ["window"]  chunk(2) =>
    })
}

fn main() {
    let input = [1, 5, 2, 8, 12];

    // 1. External pull via `Iterator`
    let pulled: Result<Vec<_>, _> = make_pipeline(5).into_iter_sync(input).collect();
    println!("into_iter_sync : {pulled:?}");
    assert_eq!(pulled, Ok(vec![vec![50, 80], vec![120]]));

    // 2. Internal pull via `drive_sync` (fastest fused loop; auto-flushes partial chunks)
    let mut driven = Vec::new();
    make_pipeline(5)
        .drive_sync(input, |batch| {
            driven.push(batch);
            Ok(ControlFlow::Continue(()))
        })
        .expect("pipeline succeeded");
    println!("drive_sync     : {driven:?}");
    assert_eq!(driven, vec![vec![50, 80], vec![120]]);

    // 3. Incremental push (e.g., event callback or packet parser) + explicit final flush
    let mut pipe = make_pipeline(5);
    let mut pushed = Vec::new();
    for item in input {
        let flow = pipe
            .push_sync(item, |batch| {
                pushed.push(batch);
                Ok(ControlFlow::Continue(()))
            })
            .expect("push succeeded");
        assert_eq!(flow, StepFlow::Continue);
    }
    let _ = pipe
        .flush_sync(|batch| {
            pushed.push(batch);
            Ok(ControlFlow::Continue(()))
        })
        .expect("flush succeeded");
    println!("push+flush_sync: {pushed:?}");
    assert_eq!(pushed, driven);
}
