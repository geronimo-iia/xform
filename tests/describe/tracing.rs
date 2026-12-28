use std::sync::{Arc, Mutex};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};
use xform::{AsyncTransducer, SyncTransducer, xform};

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
