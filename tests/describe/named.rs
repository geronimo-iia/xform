use xform::{Describe, StageKind};

use super::fixtures::{NamedAsyncStructPipe, NamedStructPipe, packet_enricher, remote_scorer};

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
