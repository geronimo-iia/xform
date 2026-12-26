mod common;

use xform::prelude::*;

#[cfg(feature = "describe")]
mod phase3_describe_tests {
    use core::marker::PhantomData;
    use core::time::Duration;

    use super::common::ZeroClock;
    use xform::{
        Action, AlwaysFail, AlwaysSucceed, BtReactive, BtReducer, Collect, Condition, Cooldown,
        Count, Describe, Descriptor, Filter, First, FlatMap, Fold, ForEach, ForceFailure,
        ForceSuccess, Guard, IfThenElse, Inverter, Last, Map, Named, Node, NodeExt, NodeKind,
        NodeMapState, Outcome, Parallel, ParallelPolicy, ReactiveSelector, ReactiveSequence,
        Repeat, RepeatUntil, RepeatWhile, Retry, Scan, Selector, Sequence, Take, TakeWhile,
        Transducer, TransducerExt, UnitResult, UnitStep, Wait, ZipReducer, action, condition,
        transduce,
    };

    #[test]
    fn describe_transducers_compose_and_sinks() {
        let pipeline = Map(|x: i32| x * 2)
            .named("double")
            .then(Filter(|x: &i32| *x > 4).named("gt_4"))
            .then(Take(3));

        let desc = pipeline.describe();
        assert_eq!(desc.name, "Compose");
        assert_eq!(desc.kind, NodeKind::Composite);
        assert_eq!(desc.children.len(), 2);
        assert_eq!(desc.children[0].name, "Compose");
        assert_eq!(desc.children[0].children[0].name, "double");
        assert_eq!(desc.children[0].children[0].kind, NodeKind::Stateless);
        assert_eq!(desc.children[0].children[1].name, "gt_4");
        assert_eq!(desc.children[0].children[1].kind, NodeKind::Stateless);
        assert_eq!(desc.children[1].name, "Take");
        assert_eq!(desc.children[1].kind, NodeKind::Terminating);

        // Named<T> forwards Transducer execution transparently.
        let out = transduce(pipeline.apply(Collect::new()), [1, 2, 3, 4, 5, 6]);
        assert_eq!(out, vec![6, 8, 10]);

        // Remaining built-in transducers & ZipReducer.
        assert_eq!(
            Scan {
                init: 0i32,
                f: |s: i32, x: i32| s + x,
            }
            .describe()
            .kind,
            NodeKind::Stateful
        );
        assert_eq!(
            TakeWhile(|x: &i32| *x > 0).describe().kind,
            NodeKind::Terminating
        );
        assert_eq!(
            FlatMap(|x: i32| [x, x]).describe().kind,
            NodeKind::Stateless
        );

        let zip = ZipReducer {
            r1: Collect::<i32>::new(),
            r2: Count::new(),
        };
        let zdesc = zip.describe();
        assert_eq!(zdesc.name, "ZipReducer");
        assert_eq!(zdesc.kind, NodeKind::FanOut);
        assert_eq!(zdesc.children.len(), 2);
        assert_eq!(zdesc.children[0].name, "Collect");
        assert_eq!(zdesc.children[1].name, "Count");

        // All built-in sinks.
        assert_eq!(Collect::<i32>::new().describe().name, "Collect");
        assert_eq!(
            Fold::new(0i32, |a: i32, x: i32| a + x).describe().name,
            "Fold"
        );
        assert_eq!(Count::new().describe().name, "Count");
        assert_eq!(First::<i32>::new().describe().kind, NodeKind::Terminating);
        assert_eq!(Last::<i32>::new().describe().name, "Last");
        assert_eq!(
            ForEach::new(|_x: i32| {}).describe().kind,
            NodeKind::Stateless
        );

        // Named<R> forwards Reducer execution transparently.
        let named_sink = Named::new("sum_all", Fold::new(0i32, |a, x: i32| a + x));
        assert_eq!(named_sink.describe().name, "sum_all");
        assert_eq!(transduce(named_sink, [1, 2, 3, 4]), 10);
    }

    #[test]
    fn describe_leaves_decorators_composites_and_bridges() {
        // Leaves
        assert_eq!(
            Condition::<_, i32>::new(|x: &i32| *x > 0).describe().name,
            "Condition"
        );
        assert_eq!(
            Action::<_, i32>::new(|s: i32, x: i32| Outcome::Success(s + x))
                .describe()
                .name,
            "Action"
        );
        assert_eq!(AlwaysSucceed::<i32>::new().describe().name, "AlwaysSucceed");
        assert_eq!(AlwaysFail::<i32>::new().describe().name, "AlwaysFail");
        assert_eq!(Wait::<i32>::new(2).describe().name, "Wait");

        // Decorators
        assert_eq!(
            Inverter::new(AlwaysSucceed::<()>::new())
                .describe()
                .children
                .len(),
            1
        );
        assert_eq!(
            ForceSuccess::new(AlwaysFail::<()>::new()).describe().name,
            "ForceSuccess"
        );
        assert_eq!(
            ForceFailure::new(AlwaysSucceed::<()>::new())
                .describe()
                .name,
            "ForceFailure"
        );
        assert_eq!(
            Repeat::times(AlwaysSucceed::<()>::new(), 3).describe().name,
            "Repeat"
        );
        assert_eq!(
            Retry::times(AlwaysFail::<()>::new(), 2).describe().name,
            "Retry"
        );
        assert_eq!(
            RepeatWhile::new(AlwaysSucceed::<()>::new(), AlwaysSucceed::<()>::new())
                .describe()
                .children
                .len(),
            2
        );
        assert_eq!(
            RepeatUntil::new(AlwaysSucceed::<()>::new(), AlwaysSucceed::<()>::new())
                .describe()
                .children
                .len(),
            2
        );
        assert_eq!(
            IfThenElse::new(
                AlwaysSucceed::<()>::new(),
                AlwaysSucceed::<()>::new(),
                AlwaysFail::<()>::new(),
            )
            .describe()
            .children
            .len(),
            3
        );
        assert_eq!(
            Guard::new(AlwaysSucceed::<()>::new(), AlwaysSucceed::<()>::new())
                .describe()
                .children
                .len(),
            2
        );
        assert_eq!(
            NodeMapState::<_, i32, _, _>::new(
                AlwaysSucceed::<()>::new(),
                |s: i32| {
                    let _ = s;
                },
                |()| 0i32,
            )
            .describe()
            .name,
            "NodeMapState"
        );
        assert_eq!(
            Cooldown::with_clock(
                AlwaysSucceed::<()>::new(),
                Duration::from_secs(1),
                ZeroClock
            )
            .describe()
            .name,
            "Cooldown"
        );

        // Custom Node without Describe uses diagnostic fallback inside composites.
        struct CustomLeaf;
        impl Node<i32> for CustomLeaf {
            type State = i32;
            fn init(&self) -> i32 {
                0
            }
            fn step(&mut self, state: i32, input: i32) -> Outcome<i32> {
                Outcome::Success(state + input)
            }
        }

        // Composite tree with Named closures, decorators, and custom leaf.
        let mut tree = Sequence::<i32, i32>::new(vec![
            Box::new(condition(|x: &i32| *x > 0).named("is_positive")),
            Box::new(Retry::times(
                action(|s: i32, x: i32| Outcome::Success(s + x)).named("accumulate"),
                3,
            )),
            Box::new(CustomLeaf),
        ]);

        let desc = tree.describe();
        assert_eq!(desc.name, "Sequence");
        assert_eq!(desc.kind, NodeKind::Composite);
        assert_eq!(desc.children.len(), 3);
        assert_eq!(desc.children[0].name, "is_positive");
        assert_eq!(desc.children[0].kind, NodeKind::Stateless);
        assert_eq!(desc.children[1].name, "Retry");
        assert_eq!(desc.children[1].kind, NodeKind::Decorator);
        assert_eq!(desc.children[1].children[0].name, "accumulate");
        assert_eq!(desc.children[1].children[0].kind, NodeKind::Stateful);
        assert_eq!(desc.children[2].name, "CustomLeaf");

        // Execution works transparently through Named nodes inside Sequence.
        assert_eq!(tree.step(10, 5), Outcome::Success(20));

        // Other composites
        let sel = Selector::<i32, i32>::new(vec![Box::new(AlwaysFail::new())]);
        assert_eq!(sel.describe().name, "Selector");
        assert_eq!(sel.describe().children.len(), 1);

        let rseq = ReactiveSequence::<i32, i32>::new(vec![Box::new(AlwaysSucceed::new())]);
        assert_eq!(rseq.describe().name, "ReactiveSequence");

        let rsel = ReactiveSelector::<i32, i32>::new(vec![Box::new(AlwaysSucceed::new())]);
        assert_eq!(rsel.describe().name, "ReactiveSelector");

        let par = Parallel::<i32, i32>::new(
            vec![Box::new(AlwaysSucceed::new()), Box::new(Wait::new(1))],
            ParallelPolicy::RequireAll,
        );
        let pdesc = par.describe();
        assert_eq!(pdesc.name, "Parallel");
        assert_eq!(pdesc.children.len(), 2);

        // Bridges
        let bt_red = BtReducer::continuous(AlwaysSucceed::<i32>::new());
        assert_eq!(bt_red.describe().name, "BtReducer");
        assert_eq!(bt_red.describe().children[0].name, "AlwaysSucceed");

        let bt_react = BtReactive::new(AlwaysSucceed::<i32>::new(), |_s: &i32| None::<()>);
        assert_eq!(bt_react.describe().name, "BtReactive");

        let unit = UnitStep::<i32, _, _>::with_default(|s: i32, x: i32| {
            UnitResult::<i32, i32>::Emit(s + x, x)
        });
        assert_eq!(unit.describe().name, "UnitStep");
        assert_eq!(unit.describe().kind, NodeKind::Stateful);
    }

    #[test]
    fn descriptor_to_tree_string_and_to_mermaid_rendering() {
        let tree = Sequence::<i32, i32>::new(vec![
            Box::new(condition(|x: &i32| *x > 0).named("check \"temp\" [C]")),
            Box::new(Retry::times(
                action(|s: i32, x: i32| Outcome::Success(s + x)).named("send_alert"),
                2,
            )),
        ]);

        let desc = tree.describe();

        let rendered_tree = desc.to_tree_string();
        assert_eq!(
            rendered_tree,
            concat!(
                "Sequence [Composite]\n",
                "├── check \"temp\" [C] [Stateless]\n",
                "└── Retry [Decorator]\n",
                "    └── send_alert [Stateful]"
            )
        );

        let rendered_mermaid = desc.to_mermaid();
        assert_eq!(
            rendered_mermaid,
            concat!(
                "flowchart TD\n",
                "    n0[\"Sequence (Composite)\"]\n",
                "    n1[\"check &quot;temp&quot; &#91;C&#93; (Stateless)\"]\n",
                "    n0 --> n1\n",
                "    n2[\"Retry (Decorator)\"]\n",
                "    n0 --> n2\n",
                "    n3[\"send_alert (Stateful)\"]\n",
                "    n2 --> n3"
            )
        );
    }

    #[cfg(feature = "async-nodes")]
    #[tokio::test]
    async fn describe_async_nodes_composites_decorators_and_named() {
        use xform::async_node::AsyncNode;
        use xform::{
            AsyncForceFailure, AsyncForceSuccess, AsyncIfThenElse, AsyncInverter,
            AsyncNodeMapState, AsyncParallel, AsyncRepeat, AsyncRetry, AsyncSelector,
            AsyncSequence, ConcurrentAsyncParallel, ConcurrentAsyncRace, SyncToAsync,
        };

        let mut named_async = Named::new(
            "async_add",
            SyncToAsync::new(action(|s: i32, x: i32| Outcome::Success(s + x))),
        );
        assert_eq!(named_async.step(2, 3).await, Outcome::Success(5));
        assert_eq!(named_async.describe().name, "async_add");

        let seq = AsyncSequence::<i32, i32>::new(vec![
            Box::new(Named::new(
                "guard",
                SyncToAsync::new(condition(|x: &i32| *x > 0)),
            )),
            Box::new(AsyncRetry::times(
                SyncToAsync::new(action(|s: i32, x: i32| Outcome::Success(s + x)).named("act")),
                2,
            )),
        ]);
        let desc = seq.describe();
        assert_eq!(desc.name, "AsyncSequence");
        assert_eq!(desc.children.len(), 2);
        assert_eq!(desc.children[0].name, "guard");
        assert_eq!(desc.children[1].name, "AsyncRetry");
        assert_eq!(desc.children[1].children[0].name, "SyncToAsync");
        assert_eq!(desc.children[1].children[0].children[0].name, "act");

        // Verify all async decorators & composites implement Describe.
        let leaf = SyncToAsync::new(AlwaysSucceed::<i32>::new());
        assert_eq!(AsyncInverter::new(leaf).describe().name, "AsyncInverter");
        assert_eq!(
            AsyncForceSuccess::new(SyncToAsync::new(AlwaysFail::<i32>::new()))
                .describe()
                .name,
            "AsyncForceSuccess"
        );
        assert_eq!(
            AsyncForceFailure::new(SyncToAsync::new(AlwaysSucceed::<i32>::new()))
                .describe()
                .name,
            "AsyncForceFailure"
        );
        assert_eq!(
            AsyncRepeat::times(SyncToAsync::new(AlwaysSucceed::<i32>::new()), 2)
                .describe()
                .name,
            "AsyncRepeat"
        );
        assert_eq!(
            AsyncNodeMapState::<_, i32, _, _>::new(
                SyncToAsync::new(AlwaysSucceed::<()>::new()),
                |_: i32| (),
                |()| 0i32,
            )
            .describe()
            .name,
            "AsyncNodeMapState"
        );
        assert_eq!(
            AsyncIfThenElse::new(
                SyncToAsync::new(AlwaysSucceed::<()>::new()),
                SyncToAsync::new(AlwaysSucceed::<()>::new()),
                SyncToAsync::new(AlwaysFail::<()>::new()),
            )
            .describe()
            .children
            .len(),
            3
        );
        assert_eq!(
            AsyncSelector::<i32, i32>::new(vec![]).describe().name,
            "AsyncSelector"
        );
        assert_eq!(
            AsyncParallel::<i32, i32>::new(vec![], ParallelPolicy::RequireAll)
                .describe()
                .name,
            "AsyncParallel"
        );
        assert_eq!(
            ConcurrentAsyncParallel::<i32, i32>::new(vec![], ParallelPolicy::RequireAll)
                .describe()
                .name,
            "ConcurrentAsyncParallel"
        );
        assert_eq!(
            ConcurrentAsyncRace::<i32, i32>::new(vec![]).describe().name,
            "ConcurrentAsyncRace"
        );

        #[cfg(feature = "async")]
        {
            use xform::AsyncTimeout;
            let timed = AsyncTimeout::new(
                SyncToAsync::new(AlwaysSucceed::<()>::new()),
                Duration::from_millis(50),
            );
            assert_eq!(timed.describe().name, "AsyncTimeout");
            assert_eq!(timed.describe().children[0].name, "SyncToAsync");
        }
    }

    #[cfg(feature = "schema")]
    #[test]
    fn descriptor_serde_roundtrip_and_schemars_params_schema() {
        #[derive(schemars::JsonSchema)]
        #[allow(dead_code)]
        struct ThresholdConfig {
            min_value: f64,
            strict: bool,
        }

        let desc = Descriptor::new("threshold_filter", NodeKind::Stateless)
            .with_diagnostic_input("f64")
            .with_diagnostic_output("f64")
            .with_schema_for::<ThresholdConfig>()
            .with_children(vec![Descriptor::new("inner", NodeKind::Stateful)]);

        let schema = desc
            .params_schema
            .as_ref()
            .expect("params_schema should be populated");
        assert_eq!(schema["title"], "ThresholdConfig");
        assert!(schema["properties"]["min_value"].is_object());
        assert!(schema["properties"]["strict"].is_object());

        let json = serde_json::to_string(&desc).expect("Descriptor should serialize to JSON");
        let roundtrip: Descriptor =
            serde_json::from_str(&json).expect("Descriptor should deserialize from JSON");
        assert_eq!(roundtrip, desc);
    }

    #[cfg(feature = "derive")]
    #[test]
    fn derive_describe_supports_defaults_attributes_generics_and_config_schema() {
        #[derive(Describe)]
        struct DefaultLeaf;

        let d0 = DefaultLeaf.describe();
        assert_eq!(d0.name, "DefaultLeaf");
        assert_eq!(d0.kind, NodeKind::Stateless);
        assert!(d0.children.is_empty());

        #[derive(Describe)]
        #[describe(kind = "Stateful", name = "battery_monitor")]
        struct BatteryMonitor<T> {
            _marker: PhantomData<T>,
        }

        let d1 = BatteryMonitor::<f32> {
            _marker: PhantomData,
        }
        .describe();
        assert_eq!(d1.name, "battery_monitor");
        assert_eq!(d1.kind, NodeKind::Stateful);

        #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
        #[allow(dead_code)]
        struct LimiterConfig {
            max_per_sec: u32,
        }

        #[derive(Describe)]
        #[describe(kind = "Decorator", name = "rate_limiter", config = "LimiterConfig")]
        struct RateLimiter;

        let d2 = RateLimiter.describe();
        assert_eq!(d2.name, "rate_limiter");
        assert_eq!(d2.kind, NodeKind::Decorator);

        #[cfg(feature = "schema")]
        {
            let schema = d2
                .params_schema
                .as_ref()
                .expect("config attribute should populate params_schema when schema is enabled");
            assert_eq!(schema["title"], "LimiterConfig");
            assert!(schema["properties"]["max_per_sec"].is_object());
        }
    }
}

#[test]
fn xform_error_display_and_std_error_and_try_new() {
    assert_eq!(
        BatchDriver::try_new(vec![1, 2, 3], 0).unwrap_err(),
        XformError::InvalidBatchSize
    );
    let batch = BatchDriver::try_new(vec![1, 2, 3, 4, 5], 2).expect("valid batch size");
    assert_eq!(
        batch.run_batched(Collect::new()),
        vec![vec![1, 2], vec![3, 4], vec![5]]
    );

    assert_eq!(Chunk::try_new(0).unwrap_err(), XformError::InvalidChunkSize);
    assert_eq!(Chunk::try_new(3).expect("valid chunk").size(), 3);

    assert_eq!(
        Window::try_new(0).unwrap_err(),
        XformError::InvalidWindowSize
    );
    assert_eq!(Window::try_new(2).expect("valid window").size(), 2);

    let empty_err = Parallel::<i32, ()>::try_new(vec![], ParallelPolicy::RequireAll).unwrap_err();
    assert_eq!(empty_err, XformError::EmptyComposite);

    let threshold_err = Parallel::<i32, ()>::try_new(
        vec![Box::new(AlwaysSucceed::new()), Box::new(AlwaysFail::new())],
        ParallelPolicy::RequireN(3),
    )
    .unwrap_err();
    assert_eq!(
        threshold_err,
        XformError::InvalidThreshold {
            required: 3,
            total: 2,
        }
    );

    let valid_parallel = Parallel::<i32, ()>::try_new(
        vec![Box::new(AlwaysSucceed::new()), Box::new(AlwaysFail::new())],
        ParallelPolicy::RequireN(1),
    )
    .expect("valid parallel");
    assert_eq!(valid_parallel.init().len(), 2);

    // Verify Display + core::error::Error trait object compatibility.
    let errs: [&dyn core::error::Error; 5] = [
        &XformError::InvalidBatchSize,
        &XformError::InvalidChunkSize,
        &XformError::InvalidWindowSize,
        &XformError::InvalidThreshold {
            required: 4,
            total: 2,
        },
        &XformError::EmptyComposite,
    ];
    for e in errs {
        assert!(!e.to_string().is_empty());
    }
}

#[cfg(feature = "tracing")]
#[test]
fn traced_node_and_reducer_forward_execution() {
    let mut node = Traced::new("add_step", action(|s: i32, x: i32| Outcome::Success(s + x)));
    assert_eq!(node.name(), "add_step");
    let s = node.init();
    assert_eq!(node.step(s, 7), Outcome::Success(7));
    node.reset();
    node.interrupt();
    let _inner = node.into_inner();

    let pipeline = TracedReducer::new("double_sum", Map(|x: i32| x * 2).apply(Collect::new()));
    assert_eq!(pipeline.name(), "double_sum");
    let res = transduce(pipeline, [1, 2, 3]);
    assert_eq!(res, vec![2, 4, 6]);
}

#[cfg(all(feature = "tracing", feature = "async-nodes"))]
#[tokio::test]
async fn async_traced_forwards_execution() {
    let mut node = AsyncTraced::new(
        "async_add",
        SyncToAsync::new(action(|s: i32, x: i32| Outcome::Success(s + x))),
    );
    assert_eq!(node.name(), "async_add");
    let s = node.init().await;
    assert_eq!(node.step(s, 9).await, Outcome::Success(9));
    node.reset().await;
    node.interrupt().await;
    let _inner = node.into_inner();
}

#[cfg(feature = "describe")]
#[test]
fn describe_impls_for_phase4_types() {
    assert_eq!(Chunk::new(2).describe().name, "Chunk");
    assert_eq!(Dedupe::new().describe().name, "Dedupe");
    assert_eq!(
        DedupeBy::<_, i32>::new(|x: &i32| *x).describe().name,
        "DedupeBy"
    );
    assert_eq!(Window::new(2).describe().name, "Window");
    assert_eq!(Skip(1).describe().name, "Skip");
    assert_eq!(
        SkipWhile::new(|x: &i32| *x < 0).describe().name,
        "SkipWhile"
    );
    assert_eq!(Inspect::new(|_: &i32| {}).describe().name, "Inspect");
    assert_eq!(
        FilterMap::new(|x: i32| Some(x)).describe().name,
        "FilterMap"
    );
    assert_eq!(Enumerate::new().describe().name, "Enumerate");
    assert_eq!(Debounce::new(2).describe().name, "Debounce");
    assert_eq!(Throttle::new(2).describe().name, "Throttle");

    let part = PartitionReducer::new(|x: &i32| *x > 0, Collect::<i32>::new(), Count::new());
    let p_desc = part.describe();
    assert_eq!(p_desc.name, "PartitionReducer");
    assert_eq!(p_desc.kind, NodeKind::FanOut);
    assert_eq!(p_desc.children.len(), 2);

    let rx = TransducerReactive::<_, &str>::new(Chunk::new(2).apply(Collect::<Vec<i32>>::new()));
    let rx_desc = rx.describe();
    assert_eq!(rx_desc.name, "TransducerReactive");
    assert_eq!(rx_desc.children[0].name, "Chunk");

    let sw = Switch::new(|_: &(), x: &i32| *x)
        .case(1, AlwaysSucceed::new())
        .with_default(AlwaysFail::new());
    let sw_desc = sw.describe();
    assert_eq!(sw_desc.name, "Switch");
    assert_eq!(sw_desc.kind, NodeKind::Composite);
    assert_eq!(sw_desc.children.len(), 2);

    #[cfg(feature = "tracing")]
    {
        let traced = Traced::new("t", AlwaysSucceed::<()>::new());
        assert_eq!(traced.describe().name, "Traced");
        let tr_red = TracedReducer::new("r", Collect::<i32>::new());
        assert_eq!(tr_red.describe().name, "TracedReducer");
    }
}

#[test]
fn debug_impls_on_public_types() {
    assert!(format!("{:?}", Chunk::new(2)).contains("Chunk"));
    assert!(format!("{:?}", Window::new(3)).contains("Window"));
    assert!(format!("{:?}", Dedupe::new()).contains("Dedupe"));
    assert!(format!("{:?}", DedupeBy::<_, i32>::new(|x: &i32| *x)).contains("DedupeBy"));
    assert!(format!("{:?}", Map(|x: i32| x + 1)).contains("Map"));
    assert!(format!("{:?}", Filter(|x: &i32| *x > 0)).contains("Filter"));
    assert!(
        format!(
            "{:?}",
            PartitionReducer::new(|x: &i32| *x > 0, Collect::<i32>::new(), Count::new())
        )
        .contains("PartitionReducer")
    );
    assert!(format!("{:?}", Debounce::new(2)).contains("Debounce"));
    assert!(format!("{:?}", Throttle::new(2)).contains("Throttle"));
    assert!(
        format!(
            "{:?}",
            TransducerReactive::<_, ()>::new(Collect::<i32>::new())
        )
        .contains("TransducerReactive")
    );
    let seq: Sequence<i32, ()> = sequence![AlwaysSucceed::new()];
    assert!(format!("{seq:?}").contains("Sequence"));
    let sw = Switch::new(|_: &(), x: &i32| *x).case(1, AlwaysSucceed::new());
    assert!(format!("{sw:?}").contains("Switch"));
}
