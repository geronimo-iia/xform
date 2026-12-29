//! Example 04: Compile-time pipeline introspection (`Describe`), modular composition
//! (`define_transducer!`, `.then(...)`, `pipe(...)`), JSON export (`serde`), ASCII tree, and
//! Mermaid diagram rendering.

use xform::{Describe, SyncTransducer, define_transducer, xform};

define_transducer! {
    /// Filters and batches raw readings into fixed-size chunks.
    pub fn sensor_batcher(min_value: u32, window: usize): u32 => Result<Vec<u32>, &'static str> {
        ["validate"] filter(move |x| *x >= min_value) =>
        ["decode"]   try_map(|x| if x == 999 { Err("sensor fault") } else { Ok(x * 2) }) =>
        ["window"]   chunk(window) =>
    }
}

fn main() {
    let pipeline = xform!(u32, &'static str {
        ["normalize"] map(|x| x.saturating_add(1)) =>
        ["ingest"]    pipe(sensor_batcher(10, 4)) =>
    })
    .then(xform!(Vec<u32>, &'static str {
        ["aggregate"] reduce(0_u32, |acc, batch| *acc += batch.into_iter().sum::<u32>()) =>
    }));

    let desc = pipeline.describe();

    println!("=== ASCII Tree ===");
    println!("{}", desc.to_tree_string());

    println!("=== Mermaid Flowchart ===");
    println!("{}", desc.to_mermaid());

    println!("=== JSON Descriptor ===");
    let json = serde_json::to_string_pretty(&desc).expect("serialize PipelineDescriptor");
    println!("{json}");

    // And the exact same pipeline executes with zero introspection overhead:
    let sum = pipeline.collect_sync([5, 9, 15, 20]).unwrap();
    println!("Execution result: {sum:?}");
    assert_eq!(sum, vec![94]);
}
