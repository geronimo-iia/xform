use xform::{Describe, StageKind, SyncTransducer, xform};

use super::fixtures::{packet_enricher, remote_scorer};

#[test]
fn describe_composition_trees_then_and_pipe() {
    // 1. Named + Named via `.then(...)` produces two Composite nodes with children
    let reducer = xform!(Vec<u32>, &'static str {
        ["flatten"] flatten() =>
        ["total"]   reduce(0u32, |acc, x| *acc += x) =>
    });
    let composed = packet_enricher(1, 4).then(reducer);
    let desc = composed.describe();
    assert_eq!(desc.name, None);
    assert_eq!(desc.input_type, "u32");
    assert_eq!(desc.output_type, "u32");
    assert_eq!(desc.error_type, "&str");
    assert!(!desc.is_async);
    // First is named -> 1 Composite stage; second is anonymous -> 2 flattened stages
    assert_eq!(desc.stages.len(), 3);
    assert_eq!(desc.stages[0].operator, "then");
    assert_eq!(desc.stages[0].label.as_deref(), Some("packet_enricher"));
    assert_eq!(desc.stages[0].kind, StageKind::Composite);
    assert_eq!(desc.stages[0].children.len(), 3);
    assert_eq!(desc.stages[1].operator, "flatten");
    assert_eq!(desc.stages[2].operator, "reduce");

    // 2. `pipe(sub)` inside `xform!` preserves explicit label + sub-pipeline name + children
    let spliced = xform!(u32, &'static str {
        ["pre"]    map(|x| x + 1) =>
        ["enrich"] pipe(packet_enricher(2, 8)) =>
        ["count"]  map(|batch| batch.len()) =>
    });
    let sdesc = spliced.describe();
    assert_eq!(sdesc.stages.len(), 3);
    assert_eq!(sdesc.stages[0].label.as_deref(), Some("pre"));
    assert_eq!(sdesc.stages[1].operator, "pipe");
    assert_eq!(sdesc.stages[1].label.as_deref(), Some("enrich"));
    assert_eq!(sdesc.stages[1].kind, StageKind::Composite);
    assert_eq!(sdesc.stages[1].detail.as_deref(), Some("packet_enricher"));
    assert_eq!(sdesc.stages[1].children.len(), 3);
    assert_eq!(sdesc.stages[2].label.as_deref(), Some("count"));

    // 3. Async `pipe_async(sub)` propagates `is_async`
    let async_spliced = xform!(u32, &'static str {
        ["pre"]   map(|x| x + 1) =>
        ["score"] pipe_async(remote_scorer()) =>
    });
    let adesc = async_spliced.describe();
    assert!(adesc.is_async);
    assert_eq!(adesc.stages.len(), 2);
    assert_eq!(adesc.stages[1].operator, "pipe_async");
    assert_eq!(adesc.stages[1].label.as_deref(), Some("score"));
    assert_eq!(adesc.stages[1].detail.as_deref(), Some("remote_scorer"));
    assert_eq!(adesc.stages[1].children.len(), 1);
}
