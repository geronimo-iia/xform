//! `BtSpec::validate` tests covering version checks, DAG cycle detection, `CompileLimits`, and
//! threshold bounds.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::string::ToString as _;
use alloc::vec;
use core::time::Duration;

use xform::bt::dsl::{
    BtNodeKind, BtNodeSpec, BtSpec, CompileLimits, CountChildSpec, DslDuration, DslError, DslKey,
    DurationChildSpec, LimitKind, ParallelJoinSpec, RepeatUntilSpec, RepeatWhileSpec, SPEC_VERSION,
    SequenceThresholdSpec, SwitchSpec,
};

fn make_spec(root: BtNodeSpec) -> BtSpec {
    BtSpec {
        version: SPEC_VERSION.into(),
        name: None,
        definitions: BTreeMap::new(),
        root,
    }
}

fn leaf(name: &str) -> BtNodeSpec {
    BtNodeSpec::new(BtNodeKind::Action(name.into()))
}

#[test]
fn validate_version_and_dag_cycles() {
    let mut bad_ver = make_spec(leaf("a"));
    bad_ver.version = "0.2".into();
    assert_eq!(
        bad_ver.validate(&CompileLimits::default()),
        Err(DslError::UnsupportedVersion {
            found: "0.2".into(),
            expected: SPEC_VERSION,
        })
    );

    // 2-node cycle: a -> b -> a
    let mut cyc2 = make_spec(BtNodeSpec::new(BtNodeKind::Sub("a".into())));
    cyc2.definitions
        .insert("a".into(), BtNodeSpec::new(BtNodeKind::Sub("b".into())));
    cyc2.definitions
        .insert("b".into(), BtNodeSpec::new(BtNodeKind::Sub("a".into())));
    assert_eq!(
        cyc2.validate(&CompileLimits::default()),
        Err(DslError::CyclicDefinition {
            cycle: vec!["a".into(), "b".into(), "a".into()],
        })
    );

    // 3-node cycle: a -> b -> c -> a (even if unreferenced by root)
    let mut cyc3 = make_spec(leaf("ok"));
    cyc3.definitions
        .insert("a".into(), BtNodeSpec::new(BtNodeKind::Sub("b".into())));
    cyc3.definitions
        .insert("b".into(), BtNodeSpec::new(BtNodeKind::Sub("c".into())));
    cyc3.definitions.insert(
        "c".into(),
        BtNodeSpec::new(BtNodeKind::Sequence(vec![BtNodeSpec::new(
            BtNodeKind::Sub("a".into()),
        )])),
    );
    let err = cyc3.validate(&CompileLimits::default()).unwrap_err();
    assert_eq!(
        err,
        DslError::CyclicDefinition {
            cycle: vec!["a".into(), "b".into(), "c".into(), "a".into()],
        }
    );
    assert!(err.to_string().contains("a -> b -> c -> a"));

    // Acyclic diamond DAG is valid.
    let mut diamond = make_spec(BtNodeSpec::new(BtNodeKind::Sequence(vec![
        BtNodeSpec::new(BtNodeKind::Sub("mid".into())),
        BtNodeSpec::new(BtNodeKind::Sub("mid".into())),
    ])));
    diamond.definitions.insert(
        "mid".into(),
        BtNodeSpec::new(BtNodeKind::Sequence(vec![leaf("x"), leaf("y")])),
    );
    diamond.validate(&CompileLimits::default()).unwrap();
}

#[test]
fn validate_node_and_depth_limits() {
    // 1. max_nodes amplification via DAG fanout (2^4 * leaf > 10)
    let mut amp = make_spec(BtNodeSpec::new(BtNodeKind::Sub("d0".into())));
    for i in 0..4 {
        let next = alloc::format!("d{}", i + 1);
        amp.definitions.insert(
            alloc::format!("d{i}"),
            BtNodeSpec::new(BtNodeKind::Sequence(vec![
                BtNodeSpec::new(BtNodeKind::Sub(next.clone())),
                BtNodeSpec::new(BtNodeKind::Sub(next)),
            ])),
        );
    }
    amp.definitions.insert("d4".into(), leaf("end"));
    let err = amp
        .validate(&CompileLimits {
            max_nodes: 10,
            ..CompileLimits::default()
        })
        .unwrap_err();
    assert!(matches!(
        err,
        DslError::LimitExceeded {
            kind: LimitKind::MaxNodes,
            ..
        }
    ));

    // 2. max_depth with rich path formatting
    let mut cases = BTreeMap::new();
    cases.insert(
        DslKey::from("patrol"),
        BtNodeSpec::new(BtNodeKind::Invert(Box::new(leaf("scan")))),
    );
    let deep = make_spec(BtNodeSpec::new(BtNodeKind::Sequence(vec![
        leaf("first"),
        BtNodeSpec::new(BtNodeKind::Switch(SwitchSpec {
            key: "mode".into(),
            cases,
            default: Box::new(leaf("idle")),
        })),
    ])));
    let err = deep
        .validate(&CompileLimits {
            max_depth: 3,
            ..CompileLimits::default()
        })
        .unwrap_err();
    assert_eq!(err.path(), Some("root.sequence[1].switch[patrol].invert"));
    assert!(matches!(
        err,
        DslError::LimitExceeded {
            kind: LimitKind::MaxDepth,
            ..
        }
    ));
}

#[test]
fn validate_children_loop_and_duration_limits() {
    // 3. max_children_per_node
    let wide = make_spec(BtNodeSpec::new(BtNodeKind::Fallback(vec![
        leaf("a"),
        leaf("b"),
        leaf("c"),
    ])));
    let err = wide
        .validate(&CompileLimits {
            max_children_per_node: 2,
            ..CompileLimits::default()
        })
        .unwrap_err();
    assert!(matches!(
        err,
        DslError::LimitExceeded {
            kind: LimitKind::MaxChildrenPerNode,
            ..
        }
    ));

    // 4. max_loop_count
    let loop_spec = make_spec(BtNodeSpec::new(BtNodeKind::RepeatN(CountChildSpec {
        n: 50,
        child: Box::new(leaf("step")),
    })));
    let err = loop_spec
        .validate(&CompileLimits {
            max_loop_count: 10,
            ..CompileLimits::default()
        })
        .unwrap_err();
    assert!(matches!(
        err,
        DslError::LimitExceeded {
            kind: LimitKind::MaxLoopCount,
            ..
        }
    ));

    // 5. max_duration
    let dur_spec = make_spec(BtNodeSpec::new(BtNodeKind::Timeout(DurationChildSpec {
        duration: DslDuration::from_duration(Duration::from_mins(1)),
        child: Box::new(leaf("slow")),
    })));
    let err = dur_spec
        .validate(&CompileLimits {
            max_duration: Duration::from_secs(30),
            ..CompileLimits::default()
        })
        .unwrap_err();
    assert!(matches!(
        err,
        DslError::LimitExceeded {
            kind: LimitKind::MaxDuration,
            ..
        }
    ));
}

#[test]
fn validate_unbounded_loops_and_thresholds() {
    // 6. allow_unbounded_loops = false rejects all 5 unbounded loop operators
    let strict = CompileLimits {
        allow_unbounded_loops: false,
        ..CompileLimits::default()
    };
    let unbounded_cases = [
        BtNodeKind::RetryUntilSuccess(Box::new(leaf("a"))),
        BtNodeKind::RetryUntilFailure(Box::new(leaf("a"))),
        BtNodeKind::RepeatWhile(RepeatWhileSpec {
            cond: "c".into(),
            with: None,
            child: Box::new(leaf("a")),
        }),
        BtNodeKind::RepeatUntil(RepeatUntilSpec {
            cond: "c".into(),
            with: None,
            child: Box::new(leaf("a")),
        }),
        BtNodeKind::DoWhile(RepeatWhileSpec {
            cond: "c".into(),
            with: None,
            child: Box::new(leaf("a")),
        }),
    ];
    for kind in unbounded_cases {
        let err = make_spec(BtNodeSpec::new(kind))
            .validate(&strict)
            .unwrap_err();
        assert!(matches!(
            err,
            DslError::LimitExceeded {
                kind: LimitKind::UnboundedLoop,
                ..
            }
        ));
    }

    // 7. InvalidThreshold on sequence_threshold and parallel_join
    for bad_k in [0, 3] {
        let st = make_spec(BtNodeSpec::new(BtNodeKind::SequenceThreshold(
            SequenceThresholdSpec {
                k: bad_k,
                children: vec![leaf("a"), leaf("b")],
            },
        )));
        assert_eq!(
            st.validate(&CompileLimits::default()),
            Err(DslError::InvalidThreshold {
                path: "root".into(),
                operator: "sequence_threshold",
                k: bad_k,
                max: 2,
            })
        );

        let pj = make_spec(BtNodeSpec::new(BtNodeKind::ParallelJoin(
            ParallelJoinSpec {
                join: "bus".into(),
                k: bad_k,
                left: Box::new(leaf("l")),
                right: Box::new(leaf("r")),
            },
        )));
        assert_eq!(
            pj.validate(&CompileLimits::default()),
            Err(DslError::InvalidThreshold {
                path: "root".into(),
                operator: "parallel_join",
                k: bad_k,
                max: 2,
            })
        );
    }

    // 8. Unused invalid definition is still validated with `definitions[name]` path.
    let mut unused = make_spec(leaf("ok"));
    unused.definitions.insert(
        "broken".into(),
        BtNodeSpec::new(BtNodeKind::SequenceThreshold(SequenceThresholdSpec {
            k: 1,
            children: vec![],
        })),
    );
    assert_eq!(
        unused.validate(&CompileLimits::default()),
        Err(DslError::InvalidThreshold {
            path: "definitions[broken]".into(),
            operator: "sequence_threshold",
            k: 1,
            max: 0,
        })
    );
}
