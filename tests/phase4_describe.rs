//! Phase 4 tests: compile-time `Describe` introspection, Mermaid/tree exporters,
//! `serde_json` round-trips, and `tracing` hooks.

use std::time::Duration;

use xform::{Describe, StageKind, SyncTransducer, define_transducer, xform};

define_transducer! {
    pub fn packet_enricher(min_score: u32, batch_size: usize): u32 => Result<Vec<u32>, &'static str> {
        ["validate"] filter(move |x| *x >= min_score) =>
        ["decode"]   try_map(|x| if x == 999 { Err("bad") } else { Ok(x * 2) }) =>
        ["batch"]    chunk(batch_size) =>
    }
}

define_transducer! {
    pub async fn remote_scorer(): u32 => Result<u32, &'static str> {
        ["rpc"] and_then_async(|x| async move {
            if x == 0 {
                Err("zero")
            } else {
                Ok(x + 10)
            }
        }) =>
    }
}

define_transducer! {
    pub struct NamedStructPipe(limit: usize): u32 => u32 {
        ["limit"] take(limit) =>
        ["sum"]   fold(0u32, |acc, x| *acc += x) =>
    }
}

define_transducer! {
    pub async struct NamedAsyncStructPipe(): u32 => u32 {
        ["async_inc"] map_async(|x| async move { x + 1 }) =>
    }
}

#[test]
fn describe_anonymous_sync_and_async_pipelines() {
    let sync_pipe = xform!(u32, &'static str {
        ["tap_in"]   tap(|_| {}) =>
        ["keep"]     filter(|x| *x > 0) =>
        ["parse"]    and_then(|x| Ok(x + 1)) =>
        ["expand"]   flat_map(|x| [x, x * 10]) =>
        ["skip_one"] skip(1) =>
        ["take_ten"] take(10) =>
        ["index"]    enumerate() =>
        ["dedup"]    dedup() =>
        ["scan"]     scan(0u32, |acc, (_, x)| { *acc += x; *acc }) =>
        ["window"]   chunk(4) =>
        ["sum"]      reduce(0u32, |acc, batch| *acc += batch.into_iter().sum::<u32>()) =>
    });

    let desc = sync_pipe.describe();
    assert_eq!(desc.name, None);
    assert_eq!(desc.input_type, "u32");
    assert_eq!(desc.output_type, "u32");
    assert_eq!(desc.error_type, "&str");
    assert!(!desc.is_async);
    assert_eq!(desc.stages.len(), 11);

    let expected: Vec<(&str, Option<&str>, StageKind, Option<&str>)> = vec![
        ("tap", Some("tap_in"), StageKind::Stateless, None),
        ("filter", Some("keep"), StageKind::Stateless, None),
        ("and_then", Some("parse"), StageKind::Fallible, None),
        ("flat_map", Some("expand"), StageKind::FanOut, None),
        ("skip", Some("skip_one"), StageKind::Slicing, Some("n = 1")),
        ("take", Some("take_ten"), StageKind::Slicing, Some("n = 10")),
        ("enumerate", Some("index"), StageKind::Stateful, None),
        ("dedup", Some("dedup"), StageKind::Stateful, None),
        ("scan", Some("scan"), StageKind::Stateful, None),
        ("chunk", Some("window"), StageKind::Windowing, Some("n = 4")),
        ("reduce", Some("sum"), StageKind::Reducing, None),
    ];

    for (stage, (op, lbl, kind, detail)) in desc.stages.iter().zip(expected) {
        assert_eq!(stage.operator.as_ref(), op);
        assert_eq!(stage.label.as_deref(), lbl);
        assert_eq!(stage.kind, kind);
        assert_eq!(stage.detail.as_deref(), detail);
        assert_eq!(stage.children, []);
    }

    let async_pipe = xform!(u32, &'static str {
        ["timed"] chunk_timeout(8, Duration::from_millis(50)) =>
        ["rpc"]   and_then_async(|batch| async move { Ok(batch.len()) }) =>
    });
    let adesc = async_pipe.describe();
    assert_eq!(adesc.name, None);
    assert!(adesc.is_async);
    assert_eq!(adesc.stages.len(), 2);
    assert_eq!(adesc.stages[0].operator, "chunk_timeout");
    assert_eq!(adesc.stages[0].kind, StageKind::Windowing);
    assert_eq!(
        adesc.stages[0].detail.as_deref(),
        Some("n = 8, timeout = 50ms")
    );
    assert_eq!(adesc.stages[1].operator, "and_then_async");
    assert_eq!(adesc.stages[1].kind, StageKind::Async);
}

#[test]
fn describe_define_transducer_names_for_fn_and_struct() {
    let enricher = packet_enricher(10, 32);
    let d1 = enricher.describe();
    assert_eq!(d1.name.as_deref(), Some("packet_enricher"));
    assert!(!d1.is_async);
    assert_eq!(d1.stages.len(), 3);
    assert_eq!(d1.stages[2].detail.as_deref(), Some("n = 32"));

    let scorer = remote_scorer();
    let d2 = scorer.describe();
    assert_eq!(d2.name.as_deref(), Some("remote_scorer"));
    assert!(d2.is_async);
    assert_eq!(d2.stages.len(), 1);
    assert_eq!(d2.stages[0].kind, StageKind::Async);

    let struct_pipe = NamedStructPipe::new(5);
    let d3 = struct_pipe.describe();
    assert_eq!(d3.name.as_deref(), Some("NamedStructPipe"));
    assert!(!d3.is_async);
    assert_eq!(d3.stages[0].detail.as_deref(), Some("n = 5"));
    assert_eq!(d3.stages[1].operator, "fold");
    assert_eq!(d3.stages[1].kind, StageKind::Reducing);

    let async_struct_pipe = NamedAsyncStructPipe::new();
    let d4 = async_struct_pipe.describe();
    assert_eq!(d4.name.as_deref(), Some("NamedAsyncStructPipe"));
    assert!(d4.is_async);
    assert_eq!(d4.stages[0].kind, StageKind::Async);
}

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

#[cfg(feature = "serde")]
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

#[cfg(feature = "tracing")]
mod tracing_tests {
    use std::sync::{Arc, Mutex};

    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Level, Metadata, Subscriber};
    use xform::AsyncTransducer;

    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct RecordedEvent {
        level: Level,
        message: Option<String>,
        stage: Option<String>,
        operator: Option<String>,
    }

    #[derive(Default)]
    struct FieldVisitor {
        message: Option<String>,
        stage: Option<String>,
        operator: Option<String>,
    }

    impl Visit for FieldVisitor {
        fn record_str(&mut self, field: &Field, value: &str) {
            match field.name() {
                "message" => self.message = Some(value.to_owned()),
                "stage" => self.stage = Some(value.to_owned()),
                "operator" => self.operator = Some(value.to_owned()),
                _ => {}
            }
        }

        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            let formatted = format!("{value:?}");
            let trimmed = formatted.trim_matches('"').to_owned();
            match field.name() {
                "message" => self.message = Some(trimmed),
                "stage" => self.stage = Some(trimmed),
                "operator" => self.operator = Some(trimmed),
                _ => {}
            }
        }
    }

    #[derive(Clone, Default)]
    struct CaptureSubscriber {
        events: Arc<Mutex<Vec<RecordedEvent>>>,
    }

    impl Subscriber for CaptureSubscriber {
        fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _span: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }

        fn record(&self, _span: &Id, _values: &Record<'_>) {}

        fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

        fn event(&self, event: &Event<'_>) {
            let mut visitor = FieldVisitor::default();
            event.record(&mut visitor);
            self.events.lock().unwrap().push(RecordedEvent {
                level: *event.metadata().level(),
                message: visitor.message,
                stage: visitor.stage,
                operator: visitor.operator,
            });
        }

        fn enter(&self, _span: &Id) {}

        fn exit(&self, _span: &Id) {}
    }

    #[test]
    fn tracing_emits_only_for_labeled_stages_and_fallible_errors() {
        let subscriber = CaptureSubscriber::default();
        let captured = Arc::clone(&subscriber.events);

        tracing::subscriber::with_default(subscriber, || {
            // Unlabeled `map` must emit NO trace event; labeled `filter` and `try_map` MUST emit trace events;
            // failing `try_map` MUST emit a debug event.
            let pipe = xform!(u32, &'static str {
                map(|x| x + 1) =>
                ["only_even"] filter(|x| *x % 2 == 0) =>
                ["check_max"] try_map(|x| if x > 4 { Err("too_big") } else { Ok(x) }) =>
            });

            let res = pipe.collect_sync([1, 2, 5]);
            assert_eq!(res, Err("too_big"));
        });

        let events = captured.lock().unwrap();
        // Item 1 -> map -> 2 -> filter("only_even") passes -> try_map("check_max") Ok(2)
        // Item 2 -> map -> 3 -> filter("only_even") drops
        // Item 5 -> map -> 6 -> filter("only_even") passes -> try_map("check_max") Err("too_big") -> debug
        assert!(
            events.iter().all(|e| e.operator.as_deref() != Some("map")),
            "unlabeled map stage must not emit tracing events: {events:?}"
        );

        let trace_stages: Vec<(&str, &str)> = events
            .iter()
            .filter(|e| e.level == Level::TRACE)
            .map(|e| {
                (
                    e.stage.as_deref().unwrap_or(""),
                    e.operator.as_deref().unwrap_or(""),
                )
            })
            .collect();
        assert_eq!(
            trace_stages,
            vec![
                ("only_even", "filter"),
                ("check_max", "try_map"),
                ("only_even", "filter"),
                ("only_even", "filter"),
                ("check_max", "try_map"),
            ]
        );

        let debug_events: Vec<&RecordedEvent> =
            events.iter().filter(|e| e.level == Level::DEBUG).collect();
        assert_eq!(debug_events.len(), 1);
        assert_eq!(debug_events[0].stage.as_deref(), Some("check_max"));
        assert_eq!(debug_events[0].operator.as_deref(), Some("try_map"));
    }

    #[test]
    fn tracing_captures_unlabeled_fallible_error_in_into_iter_sync() {
        let subscriber = CaptureSubscriber::default();
        let captured = Arc::clone(&subscriber.events);

        tracing::subscriber::with_default(subscriber, || {
            let pipe = xform!(u32, &'static str {
                try_filter(|x| if *x == 3 { Err("bad_three") } else { Ok(true) }) =>
            });
            let results: Vec<_> = pipe.into_iter_sync([1, 2, 3]).collect();
            assert_eq!(results, vec![Ok(1), Ok(2), Err("bad_three")]);
        });

        let events = captured.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].level, Level::DEBUG);
        assert_eq!(events[0].stage, None);
        assert_eq!(events[0].operator.as_deref(), Some("try_filter"));
    }

    #[tokio::test]
    async fn tracing_captures_async_labeled_stage_and_fallible_error() {
        let subscriber = CaptureSubscriber::default();
        let captured = Arc::clone(&subscriber.events);

        let _guard = tracing::subscriber::set_default(subscriber);
        let pipe = xform!(u32, &'static str {
            map(|x| x) =>
            ["remote"] and_then_async(|x| async move {
                if x == 0 { Err("zero") } else { Ok(x * 10) }
            }) =>
        });

        let res = pipe.collect_async([2, 0]).await;
        assert_eq!(res, Err("zero"));

        let events = captured.lock().unwrap();
        assert!(events.iter().all(|e| e.operator.as_deref() != Some("map")));
        let traces: Vec<_> = events.iter().filter(|e| e.level == Level::TRACE).collect();
        assert_eq!(traces.len(), 2);
        assert_eq!(traces[0].stage.as_deref(), Some("remote"));
        assert_eq!(traces[0].operator.as_deref(), Some("and_then_async"));

        let debugs: Vec<_> = events.iter().filter(|e| e.level == Level::DEBUG).collect();
        assert_eq!(debugs.len(), 1);
        assert_eq!(debugs[0].stage.as_deref(), Some("remote"));
        assert_eq!(debugs[0].operator.as_deref(), Some("and_then_async"));
    }
}

#[allow(unused_imports)]
mod no_implicit_prelude_phase4_hygiene {
    #![no_implicit_prelude]

    extern crate xform;

    xform::define_transducer! {
        pub fn hygienic_named(): u32 => u32 {
            ["inc"] map(|x| x + 1) =>
        }
    }

    #[test]
    fn describe_compiles_without_implicit_prelude() {
        let p = xform::xform!(u32 {
            ["sub"] pipe(hygienic_named()) =>
            ["win"] chunk(2) =>
        });
        let desc = xform::Describe::describe(&p);
        let _mermaid = desc.to_mermaid();
        let _tree = desc.to_tree_string();
        ::core::assert_eq!(desc.stages.len(), 2);
    }
}
