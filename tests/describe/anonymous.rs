use std::time::Duration;

use xform::{Describe, StageKind, xform};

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
