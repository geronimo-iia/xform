//! `tracing` hook tests for `CompiledSyncBt` (`trace_stage_enter` and `trace_stage_error`).

use std::borrow::ToOwned as _;
use std::string::String;
use std::sync::{Arc, Mutex, Once};
use std::vec;
use std::vec::Vec;

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};
use xform::SyncTransducer;
use xform::bt::BtStatus;
use xform::bt::dsl::BtRegistry;

use super::parse_spec;

type TraceEvent = (Level, Option<String>, Option<String>);

#[derive(Default)]
struct Capture {
    events: Arc<Mutex<Vec<TraceEvent>>>,
}

#[derive(Default)]
struct Visitor {
    stage: Option<String>,
    operator: Option<String>,
}

impl Visit for Visitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "stage" => self.stage = Some(value.to_owned()),
            "operator" => self.operator = Some(value.to_owned()),
            _ => {}
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn core::fmt::Debug) {
        let s = alloc::format!("{value:?}").trim_matches('"').to_owned();
        match field.name() {
            "stage" => self.stage = Some(s),
            "operator" => self.operator = Some(s),
            _ => {}
        }
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut v = Visitor::default();
        event.record(&mut v);
        self.events
            .lock()
            .unwrap()
            .push((*event.metadata().level(), v.stage, v.operator));
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

struct EnableThreadLocalInterest;

impl Subscriber for EnableThreadLocalInterest {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        Interest::sometimes()
    }
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        false
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, _: &Event<'_>) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

fn ensure_sometimes_interest() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let _ = tracing::subscriber::set_global_default(EnableThreadLocalInterest);
    });
}

#[test]
fn tracing_emits_enter_for_labeled_nodes_and_error_for_try_action() {
    ensure_sometimes_interest();
    let mut reg = BtRegistry::<u32, &'static str>::new();
    reg.register_condition("pos", |(): ()| |x: &u32| *x > 0)
        .register_try_action("boom_on_one", |(): ()| {
            |x: &mut u32| {
                if *x == 1 {
                    Err("one")
                } else {
                    Ok(BtStatus::Success)
                }
            }
        });

    let spec = parse_spec(
        r#"{
          "version": "0.3",
          "definitions": {
            "inner": {
              "sequence": [
                { "condition": "pos" },
                { "label": "check", "try_action": "boom_on_one" }
              ]
            }
          },
          "root": {
            "label": "root",
            "sequence": [
              { "label": "call_inner", "sub": "inner" }
            ]
          }
        }"#,
    );

    let sub = Capture::default();
    let captured = Arc::clone(&sub.events);

    tracing::subscriber::with_default(sub, || {
        let tree = reg.compile_sync(&spec).unwrap();
        assert_eq!(tree.collect_sync([1]), Err("one"));
    });

    let events = captured.lock().unwrap();
    assert_eq!(
        *events,
        vec![
            (
                Level::TRACE,
                Some("root".to_owned()),
                Some("sequence".to_owned()),
            ),
            (
                Level::TRACE,
                Some("call_inner".to_owned()),
                Some("sub".to_owned()),
            ),
            (
                Level::TRACE,
                Some("sequence".to_owned()),
                Some("sequence".to_owned()),
            ),
            (
                Level::TRACE,
                Some("pos".to_owned()),
                Some("condition".to_owned()),
            ),
            (
                Level::TRACE,
                Some("check".to_owned()),
                Some("try_action".to_owned()),
            ),
            (
                Level::DEBUG,
                Some("check".to_owned()),
                Some("try_action".to_owned()),
            ),
        ]
    );
}

#[test]
fn tracing_emits_fallback_label_for_unlabeled_try_action() {
    ensure_sometimes_interest();
    let mut reg = BtRegistry::<u32, &'static str>::new();
    reg.register_try_action("fire_missile", |(): ()| |_: &mut u32| Err("misfire"));

    let spec = parse_spec(
        r#"{
          "version": "0.3",
          "root": { "try_action": "fire_missile" }
        }"#,
    );

    let sub = Capture::default();
    let captured = Arc::clone(&sub.events);

    tracing::subscriber::with_default(sub, || {
        let tree = reg.compile_sync(&spec).unwrap();
        assert_eq!(tree.collect_sync([0]), Err("misfire"));
    });

    let events = captured.lock().unwrap();
    assert_eq!(
        *events,
        vec![
            (
                Level::TRACE,
                Some("fire_missile".to_owned()),
                Some("try_action".to_owned()),
            ),
            (
                Level::DEBUG,
                Some("fire_missile".to_owned()),
                Some("try_action".to_owned()),
            ),
        ]
    );
}

#[cfg(feature = "tokio")]
#[test]
fn async_vm_tracing_emits_enter_and_try_action_async_error() {
    use xform::AsyncTransducer;
    use xform::bt::Tick;

    ensure_sometimes_interest();
    let mut reg = BtRegistry::<u32, &'static str>::new_clonable();
    reg.register_action_async("step", |(): ()| |x: u32| async move { Tick::ok(x + 1) })
        .register_try_action_async("fail_async", |(): ()| {
            |_: u32| async move { Err::<Tick<u32>, _>("async_boom") }
        });

    let spec = parse_spec(
        r#"{
          "version": "0.3",
          "root": {
            "label": "t_box",
            "timeout": {
              "duration": "100ms",
              "child": {
                "sequence": [
                  { "label": "a_step", "action_async": "step" },
                  { "label": "a_fail", "try_action_async": "fail_async" }
                ]
              }
            }
          }
        }"#,
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let sub = Capture::default();
    let captured = Arc::clone(&sub.events);

    tracing::subscriber::with_default(sub, || {
        let tree = reg.compile_async(&spec).unwrap();
        let res = rt.block_on(tree.collect_async([1]));
        assert_eq!(res, Err("async_boom"));
    });

    let events = captured.lock().unwrap();
    assert_eq!(
        *events,
        vec![
            (
                Level::TRACE,
                Some("t_box".to_owned()),
                Some("timeout".to_owned()),
            ),
            (
                Level::TRACE,
                Some("sequence".to_owned()),
                Some("sequence".to_owned()),
            ),
            (
                Level::TRACE,
                Some("a_step".to_owned()),
                Some("action_async".to_owned()),
            ),
            (
                Level::TRACE,
                Some("a_fail".to_owned()),
                Some("try_action_async".to_owned()),
            ),
            (
                Level::DEBUG,
                Some("a_fail".to_owned()),
                Some("try_action_async".to_owned()),
            ),
        ]
    );
}
