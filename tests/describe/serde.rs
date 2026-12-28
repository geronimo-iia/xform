use xform::{Describe, xform};

use super::fixtures::packet_enricher;

#[test]
fn serde_json_round_trip_preserves_full_descriptor_tree() {
    let pipe = xform!(u32, &'static str {
        ["pre"]    map(|x| x * 2) =>
        ["enrich"] pipe(packet_enricher(5, 16)) =>
        ["sum"]    reduce(0usize, |acc, b| *acc += b.len()) =>
    });

    let original = pipe.describe();
    let json = serde_json::to_string_pretty(&original).expect("serialize PipelineDescriptor");
    let decoded: xform::PipelineDescriptor =
        serde_json::from_str(&json).expect("deserialize PipelineDescriptor");

    assert_eq!(decoded, original);
    assert_eq!(decoded.to_mermaid(), original.to_mermaid());
    assert_eq!(decoded.to_tree_string(), original.to_tree_string());
}
