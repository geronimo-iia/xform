#![cfg(feature = "async-nodes")]

mod common;

mod async_node_tests {
    use xform::Outcome;
    use xform::async_node::AsyncNode;

    struct Counter;

    impl AsyncNode<u32> for Counter {
        type State = u32;
        async fn init(&self) -> u32 {
            0
        }
        async fn step(&mut self, state: u32, input: u32) -> Outcome<u32> {
            let next = state + input;
            if next >= 10 {
                Outcome::Success(next)
            } else {
                Outcome::Running(next)
            }
        }
    }

    #[tokio::test]
    async fn async_node_accumulates_until_threshold() {
        let mut node = Counter;
        let s0 = node.init().await;
        let r1 = node.step(s0, 3).await;
        assert!(matches!(r1, Outcome::Running(3)));
        let r2 = node.step(3, 4).await;
        assert!(matches!(r2, Outcome::Running(7)));
        let r3 = node.step(7, 5).await;
        assert!(matches!(r3, Outcome::Success(12)));
    }

    // ---- DynAsyncNode tests ----

    #[tokio::test]
    async fn dyn_async_node_via_box() {
        use xform::async_node::DynAsyncNode;

        struct Doubler;
        impl AsyncNode<i32> for Doubler {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, input: i32) -> Outcome<i32> {
                Outcome::Success(state + input * 2)
            }
        }

        let mut node: Box<dyn DynAsyncNode<i32, i32>> = Box::new(Doubler);
        let s = node.dyn_async_init().await;
        let outcome = node.dyn_async_step(s, 3).await;
        assert!(matches!(outcome, Outcome::Success(6)));
    }

    // ---- AsyncSequence tests ----

    #[tokio::test]
    async fn async_sequence_succeeds_when_all_children_succeed() {
        use xform::async_composite::AsyncSequence;

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut seq =
            AsyncSequence::<(), i32>::new(vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)]);
        let s = seq.init().await;
        let outcome = seq.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(2)));
    }

    #[tokio::test]
    async fn async_sequence_fails_on_first_failure() {
        use xform::async_composite::AsyncSequence;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut seq =
            AsyncSequence::<(), i32>::new(vec![Box::new(AlwaysFail), Box::new(AlwaysSucceed)]);
        let s = seq.init().await;
        let outcome = seq.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Failure(_)));
    }

    // ---- AsyncSelector tests ----

    #[tokio::test]
    async fn async_selector_succeeds_on_first_success() {
        use xform::async_composite::AsyncSelector;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 10)
            }
        }

        let mut sel =
            AsyncSelector::<(), i32>::new(vec![Box::new(AlwaysFail), Box::new(AlwaysSucceed)]);
        let s = sel.init().await;
        let outcome = sel.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(10)));
    }

    #[tokio::test]
    async fn async_selector_fails_when_all_children_fail() {
        use xform::async_composite::AsyncSelector;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        let mut sel =
            AsyncSelector::<(), i32>::new(vec![Box::new(AlwaysFail), Box::new(AlwaysFail)]);
        let s = sel.init().await;
        let outcome = sel.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Failure(_)));
    }

    // ---- AsyncParallel tests ----

    #[tokio::test]
    async fn async_parallel_require_all_succeeds_when_all_succeed() {
        use xform::ParallelPolicy;
        use xform::async_composite::AsyncParallel;

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = AsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireAll,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(_)));
        if let Outcome::Success(states) = outcome {
            assert_eq!(states, vec![1, 1]);
        }
    }

    #[tokio::test]
    async fn async_parallel_require_all_fails_on_any_failure() {
        use xform::ParallelPolicy;
        use xform::async_composite::AsyncParallel;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = AsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysFail)],
            ParallelPolicy::RequireAll,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Failure(_)));
    }

    #[tokio::test]
    async fn async_parallel_require_one_succeeds_on_first_success() {
        use xform::ParallelPolicy;
        use xform::async_composite::AsyncParallel;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = AsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysFail), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireOne,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(_)));
    }

    // ---- ConcurrentAsyncParallel tests ----

    #[tokio::test]
    async fn concurrent_parallel_require_all_succeeds_when_all_succeed() {
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = ConcurrentAsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireAll,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(_)));
        if let Outcome::Success(states) = outcome {
            assert_eq!(states, vec![1, 1]);
        }
    }

    #[tokio::test]
    async fn concurrent_parallel_require_all_fails_on_any_failure() {
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = ConcurrentAsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysFail)],
            ParallelPolicy::RequireAll,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Failure(_)));
    }

    #[tokio::test]
    async fn concurrent_parallel_require_one_succeeds_on_first_success() {
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = ConcurrentAsyncParallel::<(), i32>::new(
            vec![Box::new(AlwaysFail), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireOne,
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(_)));
    }

    #[tokio::test]
    async fn concurrent_parallel_require_n_succeeds_when_enough_succeed() {
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        struct AlwaysFail;
        impl AsyncNode<()> for AlwaysFail {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Failure(state)
            }
        }

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = i32;
            async fn init(&self) -> i32 {
                0
            }
            async fn step(&mut self, state: i32, _: ()) -> Outcome<i32> {
                Outcome::Success(state + 1)
            }
        }

        let mut par = ConcurrentAsyncParallel::<(), i32>::new(
            vec![
                Box::new(AlwaysSucceed),
                Box::new(AlwaysSucceed),
                Box::new(AlwaysFail),
            ],
            ParallelPolicy::RequireN(2),
        );
        let s = par.init().await;
        let outcome = par.step(s, ()).await;
        assert!(matches!(outcome, Outcome::Success(_)));
    }

    #[tokio::test]
    async fn concurrent_parallel_all_children_dispatched_per_step() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        let counter = Arc::new(AtomicUsize::new(0));

        struct CountStep {
            counter: Arc<AtomicUsize>,
        }
        impl AsyncNode<()> for CountStep {
            type State = ();
            async fn init(&self) {}
            async fn step(&mut self, _: (), _: ()) -> Outcome<()> {
                self.counter.fetch_add(1, Ordering::SeqCst);
                Outcome::Success(())
            }
        }

        let c1 = counter.clone();
        let c2 = counter.clone();
        let mut par = ConcurrentAsyncParallel::<(), ()>::new(
            vec![
                Box::new(CountStep { counter: c1 }),
                Box::new(CountStep { counter: c2 }),
            ],
            ParallelPolicy::RequireAll,
        );
        let s = par.init().await;
        par.step(s, ()).await;
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn async_parallel_require_n_handles_k_gt_n_and_zero() {
        use xform::ParallelPolicy;
        use xform::async_composite::{AsyncParallel, ConcurrentAsyncParallel};

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = ();
            async fn init(&self) {}
            async fn step(&mut self, (): (), (): ()) -> Outcome<()> {
                Outcome::Success(())
            }
        }

        let mut par_fail = AsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireN(5),
        );
        let s = par_fail.init().await;
        assert!(par_fail.step(s, ()).await.is_failure());

        let mut par_zero = AsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireN(0),
        );
        let s = par_zero.init().await;
        assert!(par_zero.step(s, ()).await.is_success());

        let mut cpar_fail = ConcurrentAsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireN(5),
        );
        let s = cpar_fail.init().await;
        assert!(cpar_fail.step(s, ()).await.is_failure());

        let mut cpar_zero = ConcurrentAsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireN(0),
        );
        let s = cpar_zero.init().await;
        assert!(cpar_zero.step(s, ()).await.is_success());
    }

    #[tokio::test]
    #[should_panic(expected = "AsyncParallel::step")]
    async fn async_parallel_panics_on_state_length_mismatch() {
        use xform::ParallelPolicy;
        use xform::async_composite::AsyncParallel;

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = ();
            async fn init(&self) {}
            async fn step(&mut self, (): (), (): ()) -> Outcome<()> {
                Outcome::Success(())
            }
        }

        let mut par = AsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireAll,
        );
        let _ = par.step(vec![()], ()).await;
    }

    #[tokio::test]
    #[should_panic(expected = "ConcurrentAsyncParallel::step")]
    async fn concurrent_async_parallel_panics_on_state_length_mismatch() {
        use xform::ParallelPolicy;
        use xform::async_composite::ConcurrentAsyncParallel;

        struct AlwaysSucceed;
        impl AsyncNode<()> for AlwaysSucceed {
            type State = ();
            async fn init(&self) {}
            async fn step(&mut self, (): (), (): ()) -> Outcome<()> {
                Outcome::Success(())
            }
        }

        let mut par = ConcurrentAsyncParallel::<(), ()>::new(
            vec![Box::new(AlwaysSucceed), Box::new(AlwaysSucceed)],
            ParallelPolicy::RequireAll,
        );
        let _ = par.step(vec![()], ()).await;
    }

    #[tokio::test]
    async fn async_sequence_and_selector_reset_children_on_interrupted() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use xform::async_composite::{AsyncSelector, AsyncSequence};

        struct TrackedChild {
            outcome_mode: u8, // 0 = succeed, 1 = fail, 2 = interrupt
            resets: Arc<AtomicUsize>,
            interrupts: Arc<AtomicUsize>,
            steps: Arc<AtomicUsize>,
        }

        impl AsyncNode<()> for TrackedChild {
            type State = ();
            async fn init(&self) {}
            async fn step(&mut self, (): (), (): ()) -> Outcome<()> {
                self.steps.fetch_add(1, Ordering::SeqCst);
                match self.outcome_mode {
                    0 => Outcome::Success(()),
                    1 => Outcome::Failure(()),
                    _ => Outcome::Interrupted(()),
                }
            }
            async fn reset(&mut self) {
                self.resets.fetch_add(1, Ordering::SeqCst);
            }
            async fn interrupt(&mut self) {
                self.interrupts.fetch_add(1, Ordering::SeqCst);
            }
        }

        // AsyncSequence: child 0 succeeds, child 1 interrupts -> both reset, current resets to 0.
        let r0 = Arc::new(AtomicUsize::new(0));
        let i0 = Arc::new(AtomicUsize::new(0));
        let s0 = Arc::new(AtomicUsize::new(0));
        let r1 = Arc::new(AtomicUsize::new(0));
        let i1 = Arc::new(AtomicUsize::new(0));
        let s1 = Arc::new(AtomicUsize::new(0));

        let mut seq = AsyncSequence::<(), ()>::new(vec![
            Box::new(TrackedChild {
                outcome_mode: 0,
                resets: Arc::clone(&r0),
                interrupts: Arc::clone(&i0),
                steps: Arc::clone(&s0),
            }),
            Box::new(TrackedChild {
                outcome_mode: 2,
                resets: Arc::clone(&r1),
                interrupts: Arc::clone(&i1),
                steps: Arc::clone(&s1),
            }),
        ]);

        assert!(seq.step((), ()).await.is_interrupted());
        assert_eq!(r0.load(Ordering::SeqCst), 1);
        assert_eq!(r1.load(Ordering::SeqCst), 1);
        assert_eq!(i0.load(Ordering::SeqCst), 0);
        assert_eq!(i1.load(Ordering::SeqCst), 0);
        // Next step starts from child 0 again (current == 0).
        assert!(seq.step((), ()).await.is_interrupted());
        assert_eq!(s0.load(Ordering::SeqCst), 2);

        // AsyncSelector: child 0 fails, child 1 interrupts -> both reset, current resets to 0.
        let sr0 = Arc::new(AtomicUsize::new(0));
        let si0 = Arc::new(AtomicUsize::new(0));
        let ss0 = Arc::new(AtomicUsize::new(0));
        let sr1 = Arc::new(AtomicUsize::new(0));
        let si1 = Arc::new(AtomicUsize::new(0));
        let ss1 = Arc::new(AtomicUsize::new(0));

        let mut sel = AsyncSelector::<(), ()>::new(vec![
            Box::new(TrackedChild {
                outcome_mode: 1,
                resets: Arc::clone(&sr0),
                interrupts: Arc::clone(&si0),
                steps: Arc::clone(&ss0),
            }),
            Box::new(TrackedChild {
                outcome_mode: 2,
                resets: Arc::clone(&sr1),
                interrupts: Arc::clone(&si1),
                steps: Arc::clone(&ss1),
            }),
        ]);

        assert!(sel.step((), ()).await.is_interrupted());
        assert_eq!(sr0.load(Ordering::SeqCst), 1);
        assert_eq!(sr1.load(Ordering::SeqCst), 1);
        assert_eq!(si0.load(Ordering::SeqCst), 0);
        assert_eq!(si1.load(Ordering::SeqCst), 0);
        assert!(sel.step((), ()).await.is_interrupted());
        assert_eq!(ss0.load(Ordering::SeqCst), 2);
    }
}

mod async_bt_parity_tests {
    use core::time::Duration;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[cfg(feature = "async")]
    use xform::AsyncTimeout;
    use xform::async_node::AsyncNode;
    use xform::{
        AsyncForceFailure, AsyncForceSuccess, AsyncIfThenElse, AsyncInverter, AsyncNodeMapState,
        AsyncRepeat, AsyncRetry, AsyncSequence, ConcurrentAsyncParallel, ConcurrentAsyncRace,
        Cooldown, Outcome, ParallelPolicy, SyncToAsync, Wait, action, condition,
    };

    use super::common::MockClock;

    #[tokio::test]
    async fn sync_to_async_lifts_sync_nodes_into_async_sequence() {
        let mut seq = AsyncSequence::<i32, i32>::new(vec![
            Box::new(SyncToAsync::new(condition(|x: &i32| *x > 0))),
            Box::new(SyncToAsync::new(Wait::new(1))),
            Box::new(SyncToAsync::new(action(|s: i32, x: i32| {
                Outcome::Success(s + x)
            }))),
        ]);

        let s0 = seq.init().await;
        // Tick 1: condition succeeds, Wait returns Running.
        let r1 = seq.step(s0, 5).await;
        assert_eq!(r1, Outcome::Running(0));
        // Tick 2: Wait completes, action adds 5.
        let r2 = seq.step(r1.take_state(), 5).await;
        assert_eq!(r2, Outcome::Success(5));
    }

    struct AsyncStepFn<F>(F);

    impl<F> AsyncNode<i32> for AsyncStepFn<F>
    where
        F: FnMut(i32, i32) -> Outcome<i32> + Send + Sync,
    {
        type State = i32;
        async fn init(&self) -> i32 {
            0
        }
        async fn step(&mut self, state: i32, input: i32) -> Outcome<i32> {
            (self.0)(state, input)
        }
    }

    #[tokio::test]
    async fn async_basic_decorators_inverter_force_repeat_retry() {
        // AsyncInverter
        let mut inv = AsyncInverter::new(SyncToAsync::new(condition::<_, i32>(|x: &i32| *x > 0)));
        assert_eq!(inv.step(1, 5).await, Outcome::Failure(1));
        assert_eq!(inv.step(1, -1).await, Outcome::Success(1));

        // AsyncForceSuccess & AsyncForceFailure
        let mut fs = AsyncForceSuccess::new(AsyncStepFn(|s, _| Outcome::Failure(s + 1)));
        assert_eq!(fs.step(0, 0).await, Outcome::Success(1));

        let mut ff = AsyncForceFailure::new(AsyncStepFn(|s, _| Outcome::Success(s + 1)));
        assert_eq!(ff.step(0, 0).await, Outcome::Failure(1));

        // AsyncRepeat::times
        let mut rep = AsyncRepeat::times(AsyncStepFn(|s, _| Outcome::Success(s + 10)), 3);
        let s0 = rep.init().await;
        let r1 = rep.step(s0, 0).await;
        assert_eq!(r1, Outcome::Running(10));
        let r2 = rep.step(r1.take_state(), 0).await;
        assert_eq!(r2, Outcome::Running(20));
        let r3 = rep.step(r2.take_state(), 0).await;
        assert_eq!(r3, Outcome::Success(30));

        // AsyncRetry::times succeeds on 3rd attempt
        let mut attempt = 0usize;
        let mut retry = AsyncRetry::times(
            AsyncStepFn(move |s, _| {
                attempt += 1;
                if attempt < 3 {
                    Outcome::Failure(s + 1)
                } else {
                    Outcome::Success(s + 100)
                }
            }),
            3,
        );
        let r1 = retry.step(0, 0).await;
        assert_eq!(r1, Outcome::Running(1));
        let r2 = retry.step(r1.take_state(), 0).await;
        assert_eq!(r2, Outcome::Running(2));
        let r3 = retry.step(r2.take_state(), 0).await;
        assert_eq!(r3, Outcome::Success(102));

        // AsyncRetry::times exhausts attempts -> Failure
        let mut exhaust = AsyncRetry::times(AsyncStepFn(|s, _| Outcome::Failure(s + 1)), 2);
        let e1 = exhaust.step(0, 0).await;
        assert_eq!(e1, Outcome::Running(1));
        let e2 = exhaust.step(e1.take_state(), 0).await;
        assert_eq!(e2, Outcome::Failure(2));
    }

    #[tokio::test]
    async fn async_node_map_state_and_if_then_else() {
        // Adapt ConcurrentAsyncParallel<i32, i32> (State = Vec<i32>) into scalar i32.
        let par = ConcurrentAsyncParallel::<i32, i32>::new(
            vec![
                Box::new(SyncToAsync::new(action(|s: i32, x: i32| {
                    Outcome::Success(s + x)
                }))),
                Box::new(SyncToAsync::new(action(|s: i32, x: i32| {
                    Outcome::Success(s + x * 2)
                }))),
            ],
            ParallelPolicy::RequireAll,
        );
        let mut mapped =
            AsyncNodeMapState::new(par, |s: i32| vec![s, s], |v: Vec<i32>| v.into_iter().sum());
        let s0 = mapped.init().await;
        assert_eq!(s0, 0);
        assert_eq!(mapped.step(1, 5).await, Outcome::Success(17)); // (1+5) + (1+10)

        // AsyncIfThenElse tracks active Running branch without re-evaluating condition.
        let cond_calls = Arc::new(AtomicUsize::new(0));
        let cond_calls_c = Arc::clone(&cond_calls);
        let cond = SyncToAsync::new(action(move |s: i32, x: i32| {
            cond_calls_c.fetch_add(1, Ordering::SeqCst);
            if x > 0 {
                Outcome::Success(s)
            } else {
                Outcome::Failure(s)
            }
        }));
        let then_branch = SyncToAsync::new(Wait::new(1));
        let else_branch = SyncToAsync::new(action(|s: i32, _: i32| Outcome::Success(s + 99)));

        let mut ite = AsyncIfThenElse::new(cond, then_branch, else_branch);
        assert_eq!(ite.step(0, 1).await, Outcome::Running(0));
        assert_eq!(cond_calls.load(Ordering::SeqCst), 1);
        // Even with negative input on tick 2, active then_branch resumes directly.
        assert_eq!(ite.step(0, -1).await, Outcome::Success(0));
        assert_eq!(cond_calls.load(Ordering::SeqCst), 1);
        // Next cycle re-evaluates condition -> routes to else_branch.
        assert_eq!(ite.step(0, -1).await, Outcome::Success(99));
        assert_eq!(cond_calls.load(Ordering::SeqCst), 2);
    }

    struct TrackedSlowNode {
        delay: Duration,
        delta: i32,
        outcome_kind: u8, // 0 = Success, 1 = Failure, 2 = Running
        interrupts: Arc<AtomicUsize>,
        resets: Arc<AtomicUsize>,
    }

    impl AsyncNode<()> for TrackedSlowNode {
        type State = i32;

        async fn init(&self) -> i32 {
            0
        }

        async fn step(&mut self, state: i32, (): ()) -> Outcome<i32> {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            match self.outcome_kind {
                0 => Outcome::Success(state + self.delta),
                1 => Outcome::Failure(state + self.delta),
                _ => Outcome::Running(state + self.delta),
            }
        }

        async fn reset(&mut self) {
            self.resets.fetch_add(1, Ordering::SeqCst);
        }

        async fn interrupt(&mut self) {
            self.interrupts.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[cfg(feature = "async")]
    #[tokio::test]
    async fn async_timeout_preserves_state_and_interrupts_resets_inner() {
        let interrupts = Arc::new(AtomicUsize::new(0));
        let resets = Arc::new(AtomicUsize::new(0));

        let slow = TrackedSlowNode {
            delay: Duration::from_millis(200),
            delta: 999,
            outcome_kind: 0,
            interrupts: Arc::clone(&interrupts),
            resets: Arc::clone(&resets),
        };
        let mut timed = AsyncTimeout::new(slow, Duration::from_millis(20));
        assert_eq!(timed.duration(), Duration::from_millis(20));

        let outcome = timed.step(42, ()).await;
        assert_eq!(outcome, Outcome::Failure(42));
        assert_eq!(interrupts.load(Ordering::SeqCst), 1);
        assert_eq!(resets.load(Ordering::SeqCst), 1);

        // Fast node completes normally with updated state.
        let fast = TrackedSlowNode {
            delay: Duration::ZERO,
            delta: 8,
            outcome_kind: 0,
            interrupts: Arc::new(AtomicUsize::new(0)),
            resets: Arc::new(AtomicUsize::new(0)),
        };
        let mut fast_timed = AsyncTimeout::new(fast, Duration::from_millis(100));
        assert_eq!(fast_timed.step(42, ()).await, Outcome::Success(50));
    }

    #[tokio::test]
    async fn concurrent_async_race_cancels_interrupts_and_resets_losing_siblings() {
        let slow_interrupts = Arc::new(AtomicUsize::new(0));
        let slow_resets = Arc::new(AtomicUsize::new(0));
        let fast_interrupts = Arc::new(AtomicUsize::new(0));
        let fast_resets = Arc::new(AtomicUsize::new(0));

        let slow_child = TrackedSlowNode {
            delay: Duration::from_millis(200),
            delta: 100,
            outcome_kind: 0,
            interrupts: Arc::clone(&slow_interrupts),
            resets: Arc::clone(&slow_resets),
        };
        let fast_child = TrackedSlowNode {
            delay: Duration::from_millis(10),
            delta: 7,
            outcome_kind: 0,
            interrupts: Arc::clone(&fast_interrupts),
            resets: Arc::clone(&fast_resets),
        };

        let mut race =
            ConcurrentAsyncRace::<(), i32>::new(vec![Box::new(slow_child), Box::new(fast_child)]);

        let out = race.step(vec![10, 20], ()).await;
        // Fast child (index 1) wins with 20 + 7 = 27; losing sibling (index 0) preserves 10.
        assert_eq!(out, Outcome::Success(vec![10, 27]));
        assert_eq!(slow_interrupts.load(Ordering::SeqCst), 1);
        assert_eq!(slow_resets.load(Ordering::SeqCst), 1);
        assert_eq!(fast_interrupts.load(Ordering::SeqCst), 0);
        assert_eq!(fast_resets.load(Ordering::SeqCst), 0);

        // Empty race fails cleanly without panicking.
        let mut empty_race = ConcurrentAsyncRace::<(), i32>::new(vec![]);
        assert_eq!(empty_race.step(vec![], ()).await, Outcome::Failure(vec![]));
    }

    #[tokio::test]
    async fn cooldown_with_deterministic_mock_clock_async() {
        let clock = MockClock::new(500);
        let inner = SyncToAsync::new(action(|s: i32, (): ()| Outcome::Success(s + 1)));
        let cd = Cooldown::with_clock(inner, Duration::from_millis(50), clock.clone());

        // Works inside AsyncSequence via DynAsyncNode blanket impl.
        let mut seq = AsyncSequence::<(), i32>::new(vec![Box::new(cd)]);
        assert_eq!(seq.step(0, ()).await, Outcome::Success(1));

        clock.advance_ms(25);
        assert_eq!(seq.step(1, ()).await, Outcome::Failure(1));

        clock.advance_ms(25);
        assert_eq!(seq.step(1, ()).await, Outcome::Success(2));
    }
}
