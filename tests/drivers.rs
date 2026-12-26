mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::{SumReducer, VecSink};
use xform::driver::{
    BatchDriver, CancellationToken, Driver, DriverExt, IterDriver, MulticastDriver, MulticastPolicy,
};
use xform::{Filter, Reducer, Step, Take, Transducer};

#[test]
fn iter_driver_run() {
    let driver = IterDriver(vec![1i32, 2, 3, 4, 5]);
    let result = driver.run(Filter(|x: &i32| x % 2 == 0).apply(VecSink::new()));
    assert_eq!(result, vec![2, 4]);
}

#[cfg(feature = "channel")]
#[test]
fn channel_driver_run() {
    use xform::driver::ChannelDriver;
    let (tx, rx) = std::sync::mpsc::channel();
    tx.send(1i32).unwrap();
    tx.send(2).unwrap();
    tx.send(3).unwrap();
    drop(tx);
    let driver = ChannelDriver::new(rx);
    let result = driver.run(VecSink::new());
    assert_eq!(result, vec![1, 2, 3]);
}

#[cfg(feature = "async")]
#[tokio::test]
async fn tokio_channel_driver_run() {
    use xform::driver::TokioChannelDriver;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tx.send(1i32).unwrap();
    tx.send(2).unwrap();
    tx.send(3).unwrap();
    drop(tx);
    let driver = TokioChannelDriver::new(rx);
    let result = driver.run(VecSink::new()).await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[cfg(feature = "channel")]
#[test]
fn bounded_driver_collects_all_items() {
    use xform::driver::BoundedChannelDriver;

    let (tx, driver) = BoundedChannelDriver::channel(2);
    let t = std::thread::spawn(move || {
        for i in 0..4i32 {
            tx.send(i).unwrap();
        }
    });
    let result = driver.run(VecSink::new());
    t.join().unwrap();
    assert_eq!(result, vec![0, 1, 2, 3]);
}

#[test]
fn cancellation_token_stops_iter_driver() {
    let (token, handle) = CancellationToken::new();
    // Cancel after 3 items via a wrapper that cancels mid-run
    struct CancelAfter3 {
        count: usize,
        handle: xform::driver::CancellationHandle,
    }
    impl Reducer<i32> for CancelAfter3 {
        type Result = Vec<i32>;
        fn init(&self) -> Vec<i32> {
            vec![]
        }
        fn step(&mut self, mut acc: Vec<i32>, x: i32) -> Step<Vec<i32>> {
            acc.push(x);
            self.count += 1;
            if self.count == 3 {
                self.handle.cancel();
            }
            Step::Continue(acc)
        }
        fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
            acc
        }
    }

    let driver = IterDriver(vec![1, 2, 3, 4, 5, 6]);
    let result = driver.run_cancellable(CancelAfter3 { count: 0, handle }, &token);
    // stops after cancel check on next step (item 4 triggers Done)
    assert!(result.len() <= 4);
    assert!(result.contains(&1));
}

#[test]
fn cancellation_handle_cancel_before_run_stops_immediately() {
    let (token, handle) = CancellationToken::new();
    handle.cancel(); // cancel before run
    let driver = IterDriver(vec![1, 2, 3]);
    let result = driver.run_cancellable(VecSink::new(), &token);
    assert!(result.is_empty());
}

#[test]
fn multicast_driver_fans_out_to_n_reducers() {
    let driver = MulticastDriver::new(vec![1, 2, 3, 4]);
    let results = driver.run_all(SumReducer, 3);
    assert_eq!(results, vec![10, 10, 10]);
}

#[test]
fn multicast_driver_single_reducer() {
    let driver = MulticastDriver::new(vec![1, 2, 3]);
    let results = driver.run_all(SumReducer, 1);
    assert_eq!(results, vec![6]);
}

#[test]
fn batch_driver_completes_per_batch() {
    let driver = BatchDriver::new(vec![1, 2, 3, 4, 5, 6], 2);
    let batches = driver.run_batched(VecSink::new());
    assert_eq!(batches, vec![vec![1, 2], vec![3, 4], vec![5, 6]]);
}

#[test]
fn batch_driver_partial_final_batch() {
    let driver = BatchDriver::new(vec![1, 2, 3, 4, 5], 2);
    let batches = driver.run_batched(VecSink::new());
    assert_eq!(batches, vec![vec![1, 2], vec![3, 4], vec![5]]);
}

#[test]
fn batch_driver_step_done_stops_early() {
    let driver = BatchDriver::new(vec![1, 2, 3, 4, 5, 6], 2);
    // Take(3) counter persists across batch boundaries: items 1+2 complete batch 1,
    // item 3 triggers Step::Done mid batch 2 → two batches total
    let batches = driver.run_batched(Take(3).apply(VecSink::new()));
    assert_eq!(batches, vec![vec![1, 2], vec![3]]);
}

#[test]
fn cancellation_hierarchy_parent_cancels_descendants_not_vice_versa() {
    let (root_tok, root_handle) = CancellationToken::new();
    let (child_a, child_a_handle) = root_tok.child();
    let (child_b, _child_b_handle) = root_tok.child();
    let (grandchild_a, _gc_handle) = child_a.child();

    assert!(!root_tok.is_cancelled());
    assert!(!child_a.is_cancelled());
    assert!(!child_b.is_cancelled());
    assert!(!grandchild_a.is_cancelled());

    // Cancelling child_a cancels grandchild_a, but NOT root or sibling child_b.
    child_a_handle.cancel();
    assert!(child_a.is_cancelled());
    assert!(grandchild_a.is_cancelled());
    assert!(!root_tok.is_cancelled());
    assert!(!child_b.is_cancelled());

    // Cancelling root cancels root and remaining sibling child_b.
    root_handle.cancel();
    assert!(root_tok.is_cancelled());
    assert!(child_b.is_cancelled());

    // Child token created after parent cancellation observes cancelled immediately.
    let (late_child, _) = root_tok.child();
    assert!(late_child.is_cancelled());
}

#[test]
fn cancellation_child_token_stops_sync_driver_when_parent_cancels() {
    let (parent_tok, parent_handle) = CancellationToken::new();
    let (child_tok, _child_handle) = parent_tok.child();

    struct CancelParentAt2 {
        parent_handle: xform::driver::CancellationHandle,
    }
    impl Reducer<i32> for CancelParentAt2 {
        type Result = Vec<i32>;
        fn init(&self) -> Vec<i32> {
            Vec::new()
        }
        fn step(&mut self, mut acc: Vec<i32>, item: i32) -> Step<Vec<i32>> {
            acc.push(item);
            if acc.len() == 2 {
                self.parent_handle.cancel();
            }
            Step::Continue(acc)
        }
        fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
            acc
        }
    }

    let driver = IterDriver(vec![10, 20, 30, 40]);
    let out = driver.run_cancellable(CancelParentAt2 { parent_handle }, &child_tok);
    assert_eq!(out, vec![10, 20]);
}

#[derive(Clone)]
struct IndexedTakeReducer {
    next_id: Arc<AtomicUsize>,
    id: Option<usize>,
    limit: usize,
    seen: usize,
}

impl IndexedTakeReducer {
    fn new() -> Self {
        Self {
            next_id: Arc::new(AtomicUsize::new(0)),
            id: None,
            limit: usize::MAX,
            seen: 0,
        }
    }
}

impl Reducer<i32> for IndexedTakeReducer {
    type Result = Vec<i32>;

    fn init(&self) -> Vec<i32> {
        Vec::new()
    }

    fn step(&mut self, mut acc: Vec<i32>, item: i32) -> Step<Vec<i32>> {
        let id = *self.id.get_or_insert_with(|| {
            let assigned = self.next_id.fetch_add(1, Ordering::SeqCst);
            self.limit = if assigned == 0 { 2 } else { usize::MAX };
            assigned
        });
        let _ = id;
        acc.push(item);
        self.seen += 1;
        if self.seen >= self.limit {
            Step::Done(acc)
        } else {
            Step::Continue(acc)
        }
    }

    fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
        acc
    }
}

#[test]
fn multicast_policy_all_vs_first_done() {
    let driver = MulticastDriver::new(vec![1, 2, 3, 4, 5]);

    let all_results = driver.run_with_policy(IndexedTakeReducer::new(), 3, MulticastPolicy::All);
    assert_eq!(
        all_results,
        vec![vec![1, 2], vec![1, 2, 3, 4, 5], vec![1, 2, 3, 4, 5]]
    );

    let first_done_results =
        driver.run_with_policy(IndexedTakeReducer::new(), 3, MulticastPolicy::FirstDone);
    // Reducer 0 finishes on item 2 and halts the entire multicast immediately, so reducers 1
    // and 2 only saw item 1 before the outer loop broke.
    assert_eq!(first_done_results, vec![vec![1, 2], vec![1], vec![1]]);
}

#[cfg(feature = "async")]
mod async_driver_tests {
    use core::pin::Pin;
    use core::task::{Context, Poll};
    use core::time::Duration;
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures_core::Stream;
    use xform::driver::{
        BoundedTokioChannelDriver, CancellationToken, StreamDriver, TokioChannelDriver,
    };
    use xform::{Collect, Filter, Map, Reducer, Step, Take, Transducer, TransducerExt};

    #[tokio::test]
    async fn async_cancellation_parent_and_grandparent_wake_child_immediately() {
        let (root, root_handle) = CancellationToken::new();
        let (mid, _mid_handle) = root.child();
        let (leaf, _leaf_handle) = mid.child();
        let (sibling, sibling_handle) = root.child();

        // Dropping temporary child exercises Weak pruning without issues.
        {
            let (_ephemeral, _eh) = root.child();
        }

        let leaf_waiter = tokio::spawn({
            let leaf = leaf.clone();
            async move {
                leaf.cancelled().await;
            }
        });

        // Cancelling sibling must NOT wake leaf.
        sibling_handle.cancel();
        assert!(sibling.is_cancelled());
        tokio::task::yield_now().await;
        assert!(!leaf.is_cancelled());
        assert!(!leaf_waiter.is_finished());

        // Cancelling root cascades immediately through mid -> leaf.
        root_handle.cancel();
        tokio::time::timeout(Duration::from_millis(200), leaf_waiter)
            .await
            .expect("leaf waiter should wake immediately on ancestor cancel")
            .expect("waiter task should not panic");

        // Already-cancelled descendant resolves immediately.
        tokio::time::timeout(Duration::from_millis(50), leaf.cancelled())
            .await
            .expect("already-cancelled token should resolve immediately");
    }

    #[tokio::test]
    async fn bounded_tokio_channel_driver_backpressure_and_run_batched() {
        let (tx, driver) = BoundedTokioChannelDriver::channel(2);

        // Fill the bounded channel to verify real backpressure.
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        assert!(
            tx.try_send(3).is_err(),
            "bounded channel of capacity 2 must apply backpressure when full"
        );

        let producer = tokio::spawn(async move {
            for i in 3..=10 {
                tx.send(i).await.unwrap();
            }
        });

        let out = driver
            .run_batched(Filter(|x: &i32| x % 2 == 0).apply(Collect::new()), 4)
            .await;
        producer.await.unwrap();
        assert_eq!(out, vec![2, 4, 6, 8, 10]);

        // Unbounded TokioChannelDriver::run_batched with early Step::Done termination.
        let (utx, udriver) = TokioChannelDriver::channel();
        for i in 1..=10 {
            utx.send(i).unwrap();
        }
        drop(utx);
        let taken = udriver.run_batched(Take(3).apply(Collect::new()), 4).await;
        assert_eq!(taken, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn async_channel_drivers_run_cancellable_wakes_while_idle() {
        struct CountingCollect {
            complete_calls: Arc<AtomicUsize>,
        }
        impl Reducer<i32> for CountingCollect {
            type Result = Vec<i32>;
            fn init(&self) -> Vec<i32> {
                Vec::new()
            }
            fn step(&mut self, mut acc: Vec<i32>, item: i32) -> Step<Vec<i32>> {
                acc.push(item);
                Step::Continue(acc)
            }
            fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
                self.complete_calls.fetch_add(1, Ordering::SeqCst);
                acc
            }
        }

        // BoundedTokioChannelDriver cancelled via parent token while awaiting idle channel.
        let (parent, parent_handle) = CancellationToken::new();
        let (child, _child_handle) = parent.child();
        let (tx, driver) = BoundedTokioChannelDriver::channel(4);
        tx.send(10).await.unwrap();
        tx.send(20).await.unwrap();

        let complete_calls = Arc::new(AtomicUsize::new(0));
        let driver_task = tokio::spawn({
            let complete_calls = Arc::clone(&complete_calls);
            async move {
                driver
                    .run_cancellable(CountingCollect { complete_calls }, &child)
                    .await
            }
        });

        // Keep `tx` alive so the driver blocks on recv(), then cancel via parent.
        tokio::time::sleep(Duration::from_millis(15)).await;
        parent_handle.cancel();

        let out = tokio::time::timeout(Duration::from_millis(200), driver_task)
            .await
            .expect("bounded driver should wake promptly on cancellation")
            .unwrap();
        drop(tx);
        assert_eq!(out, vec![10, 20]);
        assert_eq!(complete_calls.load(Ordering::SeqCst), 1);

        // TokioChannelDriver cancelled while awaiting idle channel.
        let (tok, handle) = CancellationToken::new();
        let (utx, udriver) = TokioChannelDriver::channel();
        utx.send(7).unwrap();
        let u_task =
            tokio::spawn(async move { udriver.run_cancellable(Collect::new(), &tok).await });
        tokio::time::sleep(Duration::from_millis(15)).await;
        handle.cancel();
        let u_out = tokio::time::timeout(Duration::from_millis(200), u_task)
            .await
            .expect("unbounded driver should wake promptly on cancellation")
            .unwrap();
        drop(utx);
        assert_eq!(u_out, vec![7]);
    }

    struct VecStream<T> {
        items: VecDeque<T>,
        pend_forever_after_empty: bool,
    }

    impl<T: Unpin> Stream for VecStream<T> {
        type Item = T;

        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<T>> {
            if let Some(item) = self.items.pop_front() {
                Poll::Ready(Some(item))
            } else if self.pend_forever_after_empty {
                Poll::Pending
            } else {
                Poll::Ready(None)
            }
        }
    }

    #[tokio::test]
    async fn stream_driver_run_and_run_cancellable() {
        let stream = VecStream {
            items: VecDeque::from([1, 2, 3, 4, 5, 6]),
            pend_forever_after_empty: false,
        };
        let pipeline = Map(|x: i32| x * 10)
            .then(Filter(|x: &i32| *x >= 30))
            .then(Take(2));
        let result = StreamDriver::new(stream)
            .run(pipeline.apply(Collect::new()))
            .await;
        assert_eq!(result, vec![30, 40]);

        // Stream that yields two items then pends forever must terminate promptly on cancel.
        let (root, root_handle) = CancellationToken::new();
        let (child, _ch) = root.child();
        let pending_stream = VecStream {
            items: VecDeque::from([100, 200]),
            pend_forever_after_empty: true,
        };
        let handle = tokio::spawn(async move {
            StreamDriver::new(pending_stream)
                .run_cancellable(Collect::new(), &child)
                .await
        });
        tokio::time::sleep(Duration::from_millis(15)).await;
        root_handle.cancel();
        let cancelled_out = tokio::time::timeout(Duration::from_millis(200), handle)
            .await
            .expect("StreamDriver should cancel cleanly on pending stream")
            .unwrap();
        assert_eq!(cancelled_out, vec![100, 200]);
    }
}
