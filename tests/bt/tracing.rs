use std::sync::{Arc, Mutex};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};
use xform::bt::BtStatus;
use xform::{SyncTransducer, bt};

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
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let s = format!("{value:?}").trim_matches('"').to_owned();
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

#[test]
fn bt_tracing_emits_for_labeled_nodes_and_fallible_errors() {
    let sub = Capture::default();
    let captured = Arc::clone(&sub.events);

    tracing::subscriber::with_default(sub, || {
        let tree = bt!(u32, &'static str {
            ["root"] sequence [
                condition(|x| *x > 0),
                ["check"] try_action(|x| if *x == 1 { Err("one") } else { Ok(BtStatus::Success) }),
            ]
        });
        assert_eq!(tree.collect_sync([1]), Err("one"));
    });

    let events = captured.lock().unwrap();
    assert!(events.iter().all(|e| e.2.as_deref() != Some("condition")));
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

#[cfg(feature = "tokio")]
#[tokio::test(start_paused = true)]
async fn bt_tracing_captures_async_tokio_nodes_and_try_action_async_errors() {
    use core::ops::ControlFlow;
    use core::time::Duration;
    use xform::AsyncTransducer;
    use xform::bt::Tick;

    struct WithDispatch<F> {
        dispatch: tracing::Dispatch,
        fut: core::pin::Pin<Box<F>>,
    }

    impl<F: core::future::Future> core::future::Future for WithDispatch<F> {
        type Output = F::Output;
        fn poll(
            self: core::pin::Pin<&mut Self>,
            cx: &mut core::task::Context<'_>,
        ) -> core::task::Poll<Self::Output> {
            let this = self.get_mut();
            tracing::dispatcher::with_default(&this.dispatch, || this.fut.as_mut().poll(cx))
        }
    }

    let sub = Capture::default();
    let captured = Arc::clone(&sub.events);
    let dispatch = tracing::Dispatch::new(sub);

    let fut = async {
        let mut tree = bt!(u32, &'static str {
            ["outer_to"] timeout(
                Duration::from_millis(50),
                ["race_lbl"] parallel_race([
                    ["wait_lbl"] delay_async(
                        Duration::from_millis(5),
                        ["fail_async"] try_action_async(|_| async {
                            Err::<Tick<u32>, _>("async_boom")
                        }),
                    ),
                ]),
            )
        });
        let res = tree
            .push_async(1, |_| async { Ok(ControlFlow::Continue(())) })
            .await;
        assert_eq!(res, Err("async_boom"));
    };

    WithDispatch {
        dispatch,
        fut: Box::pin(fut),
    }
    .await;

    let events = captured.lock().unwrap();
    assert_eq!(
        *events,
        vec![
            (
                Level::TRACE,
                Some("outer_to".to_owned()),
                Some("timeout".to_owned()),
            ),
            (
                Level::TRACE,
                Some("race_lbl".to_owned()),
                Some("parallel_race".to_owned()),
            ),
            (
                Level::TRACE,
                Some("wait_lbl".to_owned()),
                Some("delay_async".to_owned()),
            ),
            (
                Level::TRACE,
                Some("fail_async".to_owned()),
                Some("try_action_async".to_owned()),
            ),
            (
                Level::DEBUG,
                Some("fail_async".to_owned()),
                Some("try_action_async".to_owned()),
            ),
        ]
    );
}
