use xform::{Describe, xform};

use super::fixtures::packet_enricher;

#[test]
fn to_mermaid_and_tree_string_quoting_shapes_and_subgraphs() {
    // Use generic types `Option<Vec<u32>>` and special characters in labels to test escaping.
    let pipe = xform!(Option<Vec<u32>>, &'static str {
        ["unwrap & <check>"] filter_map(|opt| opt) =>
        ["expand \"items\""] flatten() =>
        ["enrich"]           pipe(packet_enricher(1, 2)) =>
        ["async_tag"]        map_async(|v| async move { v }) =>
    });

    let desc = pipe.describe();
    let mermaid = desc.to_mermaid();

    assert!(mermaid.starts_with("flowchart LR\n"));
    // Generic angle brackets in input/output type names must be HTML-escaped inside quotes
    assert!(
        mermaid.contains("&lt;") && mermaid.contains("&gt;"),
        "expected escaped generic angle brackets in Mermaid:\n{mermaid}"
    );
    // Special characters in user labels must be escaped
    assert!(
        mermaid.contains("unwrap &amp; &lt;check&gt;: filter_map"),
        "expected escaped ampersand/angle brackets in label:\n{mermaid}"
    );
    assert!(
        mermaid.contains("expand &quot;items&quot;: flatten"),
        "expected escaped quotes in label:\n{mermaid}"
    );
    // Distinct shapes: Stateless `("...")`, FanOut `[/"..."/]`, Async `{{"..."}}`,
    // Fallible `{"..."}`, Windowing `[["..."]]`
    assert!(mermaid.contains("(\"unwrap &amp; &lt;check&gt;: filter_map\")"));
    assert!(mermaid.contains("[/\"expand &quot;items&quot;: flatten\"/]"));
    assert!(mermaid.contains("subgraph sg_"));
    assert!(mermaid.contains("[\"enrich: pipe (packet_enricher)\"]"));
    assert!(mermaid.contains("direction LR"));
    assert!(mermaid.contains("{\"decode: try_map\"}"));
    assert!(mermaid.contains("[[\"batch: chunk (n = 2)\"]]"));
    assert!(mermaid.contains("{{\"async_tag: map_async\"}}"));
    assert!(mermaid.contains("--> out\n"));

    let tree = desc.to_tree_string();
    assert!(tree.contains("pipeline <anonymous> [async]"));
    assert!(tree.contains("├── [enrich] pipe (Composite, packet_enricher)"));
    assert!(tree.contains("│   ├── [validate] filter (Stateless)"));
    assert!(tree.contains("│   └── [batch] chunk (Windowing, n = 2)"));
    assert!(tree.contains("└── [async_tag] map_async (Async)"));
}
