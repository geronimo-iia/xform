mod common;

use common::VecSink;
use xform::{
    Chunk, Collect, Count, Dedupe, DedupeBy, Enumerate, Filter, FilterMap, First, FlatMap, Fold,
    ForEach, Inspect, Last, Map, PartitionReducer, Reducer, Scan, Skip, SkipWhile, Step, Take,
    TakeWhile, Transducer, TransducerExt, Window, ZipReducer, compose, transduce,
};

#[test]
fn map_doubles() {
    let result = transduce(Map(|x: i32| x * 2).apply(VecSink::new()), [1, 2, 3]);
    assert_eq!(result, vec![2, 4, 6]);
}

#[test]
fn filter_evens() {
    let result = transduce(
        Filter(|x: &i32| x % 2 == 0).apply(VecSink::new()),
        [1, 2, 3, 4, 5],
    );
    assert_eq!(result, vec![2, 4]);
}

#[test]
fn scan_running_sum() {
    let result = transduce(
        Scan {
            init: 0i32,
            f: |acc, x| acc + x,
        }
        .apply(VecSink::new()),
        [1, 2, 3, 4],
    );
    assert_eq!(result, vec![1, 3, 6, 10]);
}

#[test]
fn take_first_n() {
    let result = transduce(Take(3).apply(VecSink::new()), [1, 2, 3, 4, 5]);
    assert_eq!(result, vec![1, 2, 3]);
}

#[test]
fn take_while_positive() {
    let result = transduce(
        TakeWhile(|x: &i32| *x > 0).apply(VecSink::new()),
        [1, 2, -1, 3, 4],
    );
    assert_eq!(result, vec![1, 2]);
}

#[test]
fn flat_map_expand() {
    let result = transduce(
        FlatMap(|x: i32| vec![x, x * 10]).apply(VecSink::new()),
        [1, 2, 3],
    );
    assert_eq!(result, vec![1, 10, 2, 20, 3, 30]);
}

#[test]
fn nested_composition_filter_then_map() {
    // filter(even) runs first, then map(double): nest inner-first in apply chain
    let result = transduce(
        Filter(|x: &i32| x % 2 == 0).apply(Map(|x: i32| x * 2).apply(VecSink::new())),
        [1, 2, 3, 4, 5],
    );
    assert_eq!(result, vec![4, 8]);
}

#[test]
fn zip_reducer_fans_to_two_independent_chains() {
    struct SumR;
    impl Reducer<i32> for SumR {
        type Result = i32;
        fn init(&self) -> i32 {
            0
        }
        fn step(&mut self, acc: i32, x: i32) -> Step<i32> {
            Step::Continue(acc + x)
        }
        fn complete(&mut self, acc: i32) -> i32 {
            acc
        }
    }

    struct CountR;
    impl Reducer<i32> for CountR {
        type Result = usize;
        fn init(&self) -> usize {
            0
        }
        fn step(&mut self, acc: usize, _: i32) -> Step<usize> {
            Step::Continue(acc + 1)
        }
        fn complete(&mut self, acc: usize) -> usize {
            acc
        }
    }

    let (sum, count) = transduce(
        ZipReducer {
            r1: SumR,
            r2: CountR,
        },
        vec![1, 2, 3, 4],
    );
    assert_eq!(sum, 10);
    assert_eq!(count, 4);
}

#[test]
fn zip_reducer_stops_on_first_done() {
    struct TakeTwo {
        seen: usize,
    }
    impl Reducer<i32> for TakeTwo {
        type Result = Vec<i32>;
        fn init(&self) -> Vec<i32> {
            vec![]
        }
        fn step(&mut self, mut acc: Vec<i32>, x: i32) -> Step<Vec<i32>> {
            acc.push(x);
            self.seen += 1;
            if self.seen >= 2 {
                Step::Done(acc)
            } else {
                Step::Continue(acc)
            }
        }
        fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
            acc
        }
    }

    struct CollectR;
    impl Reducer<i32> for CollectR {
        type Result = Vec<i32>;
        fn init(&self) -> Vec<i32> {
            vec![]
        }
        fn step(&mut self, mut acc: Vec<i32>, x: i32) -> Step<Vec<i32>> {
            acc.push(x);
            Step::Continue(acc)
        }
        fn complete(&mut self, acc: Vec<i32>) -> Vec<i32> {
            acc
        }
    }

    let (limited, all) = transduce(
        ZipReducer {
            r1: TakeTwo { seen: 0 },
            r2: CollectR,
        },
        vec![1, 2, 3, 4, 5],
    );
    assert_eq!(limited, vec![1, 2]);
    assert_eq!(all, vec![1, 2]);
}

#[test]
fn transducer_then_chains_three_plus_left_to_right() {
    // Order matters: filter evens -> double -> add 1 -> take 2 -> format as string.
    // Input:  [1, 2, 3, 4, 5, 6]
    // Filter: [2, 4, 6]
    // Map*2:  [4, 8, 12]
    // Map+1:  [5, 9, 13]
    // Take 2: [5, 9]
    // Map str: ["5", "9"]
    let pipeline = Filter(|x: &i32| x % 2 == 0)
        .then(Map(|x: i32| x * 2))
        .then(Map(|x: i32| x + 1))
        .then(Take(2))
        .then(Map(|x: i32| x.to_string()));

    let result = transduce(pipeline.apply(VecSink::new()), [1, 2, 3, 4, 5, 6]);
    assert_eq!(result, vec!["5".to_string(), "9".to_string()]);

    // Verify standalone compose() has the same left-to-right order.
    let composed = compose(Map(|x: i32| x + 1), Map(|x: i32| x * 10));
    let result = transduce(composed.apply(VecSink::new()), [1, 2, 3]);
    assert_eq!(result, vec![20, 30, 40]);
}

#[test]
fn transducers_accept_stateful_fn_mut_closures() {
    let mut map_calls = 0usize;
    let mapped = transduce(
        Map(|x: i32| {
            map_calls += 1;
            x + i32::try_from(map_calls).unwrap()
        })
        .apply(VecSink::new()),
        [10, 20, 30],
    );
    assert_eq!(mapped, vec![11, 22, 33]);
    assert_eq!(map_calls, 3);

    let mut filter_calls = 0usize;
    let filtered = transduce(
        Filter(|_: &i32| {
            filter_calls += 1;
            filter_calls % 2 == 1
        })
        .apply(VecSink::new()),
        [10, 20, 30, 40],
    );
    assert_eq!(filtered, vec![10, 30]);

    let mut scan_calls = 0i32;
    let scanned = transduce(
        Scan {
            init: 0i32,
            f: |acc, x: i32| {
                scan_calls += 1;
                acc + x + scan_calls
            },
        }
        .apply(VecSink::new()),
        [1, 1, 1],
    );
    assert_eq!(scanned, vec![2, 5, 9]);

    let mut tw_calls = 0usize;
    let taken = transduce(
        TakeWhile(|_: &i32| {
            tw_calls += 1;
            tw_calls <= 2
        })
        .apply(VecSink::new()),
        [10, 20, 30, 40],
    );
    assert_eq!(taken, vec![10, 20]);

    let mut fm_calls = 0i32;
    let expanded = transduce(
        FlatMap(|x: i32| {
            fm_calls += 1;
            [x, fm_calls]
        })
        .apply(VecSink::new()),
        [10, 20],
    );
    assert_eq!(expanded, vec![10, 1, 20, 2]);
}

#[test]
fn all_six_built_in_sinks_behave_as_specified() {
    // Collect
    let collected = transduce(
        Filter(|x: &i32| x % 2 == 0).apply(Collect::new()),
        [1, 2, 3, 4, 5],
    );
    assert_eq!(collected, vec![2, 4]);

    // Fold
    let sum = transduce(Fold::new(10i32, |acc, x: i32| acc + x), [1, 2, 3, 4]);
    assert_eq!(sum, 20);

    // Count
    let count = transduce(
        Filter(|x: &i32| *x > 2).apply(Count::new()),
        [1, 2, 3, 4, 5],
    );
    assert_eq!(count, 3);

    // First (verifies early termination via Step::Done)
    let mut inspected = 0usize;
    let first = transduce(
        Map(|x: i32| {
            inspected += 1;
            x * 10
        })
        .apply(First::new()),
        [7, 8, 9],
    );
    assert_eq!(first, Some(70));
    assert_eq!(
        inspected, 1,
        "First must short-circuit after the first item"
    );

    let first_empty: Option<i32> = transduce(First::new(), std::iter::empty());
    assert_eq!(first_empty, None);

    // Last
    let last = transduce(Last::new(), [10, 20, 30]);
    assert_eq!(last, Some(30));
    let last_empty: Option<i32> = transduce(Last::new(), std::iter::empty());
    assert_eq!(last_empty, None);

    // ForEach
    let mut seen = Vec::new();
    transduce(
        Map(|x: i32| x + 1).apply(ForEach::new(|x| seen.push(x))),
        [1, 2, 3],
    );
    assert_eq!(seen, vec![2, 3, 4]);

    // Verify direct Step::Done guard on First if stepped again manually.
    let mut f = First::new();
    let s1 = f.step(None, 42);
    assert_eq!(s1, Step::Done(Some(42)));
    let s2 = f.step(Some(42), 99);
    assert_eq!(s2, Step::Done(Some(42)));
}

#[test]
fn chunk_flushes_remainder_and_handles_exact_empty_and_take() {
    let with_rem = transduce(Chunk::new(3).apply(Collect::new()), 1..=7);
    assert_eq!(with_rem, vec![vec![1, 2, 3], vec![4, 5, 6], vec![7]]);

    let exact = transduce(Chunk::new(2).apply(Collect::new()), 1..=4);
    assert_eq!(exact, vec![vec![1, 2], vec![3, 4]]);

    let empty: Vec<Vec<i32>> = transduce(Chunk::new(3).apply(Collect::new()), []);
    assert!(empty.is_empty());

    let early = transduce(Chunk::new(2).then(Take(1)).apply(Collect::new()), 1..=7);
    assert_eq!(early, vec![vec![1, 2]]);
}

#[test]
fn dedupe_and_dedupe_by_without_clone() {
    let deduped = transduce(
        Dedupe::new().apply(Collect::new()),
        [1, 1, 2, 2, 2, 1, 3, 3],
    );
    assert_eq!(deduped, vec![1, 2, 1, 3]);

    // Non-Clone item proves DedupeBy does not clone values.
    #[derive(Debug, PartialEq, Eq)]
    struct Reading {
        sensor: u8,
        val: i32,
    }
    let readings = vec![
        Reading { sensor: 1, val: 10 },
        Reading { sensor: 1, val: 11 },
        Reading { sensor: 2, val: 20 },
        Reading { sensor: 1, val: 12 },
    ];
    let out = transduce(
        DedupeBy::new(|r: &Reading| r.sensor).apply(Collect::new()),
        readings,
    );
    assert_eq!(
        out,
        vec![
            Reading { sensor: 1, val: 10 },
            Reading { sensor: 2, val: 20 },
            Reading { sensor: 1, val: 12 },
        ]
    );
}

#[test]
fn window_sliding_and_short_streams() {
    let wins = transduce(Window::new(3).apply(Collect::new()), 1..=5);
    assert_eq!(wins, vec![vec![1, 2, 3], vec![2, 3, 4], vec![3, 4, 5]]);

    let short = transduce(Window::new(4).apply(Collect::new()), 1..=3);
    assert!(short.is_empty());

    let single = transduce(Window::new(1).apply(Collect::new()), [10, 20]);
    assert_eq!(single, vec![vec![10], vec![20]]);
}

#[test]
fn skip_skip_while_inspect_filter_map_and_enumerate() {
    let skipped = transduce(Skip(2).apply(Collect::new()), [10, 20, 30, 40]);
    assert_eq!(skipped, vec![30, 40]);

    let skipped_all = transduce(Skip::new(10).apply(Collect::new()), [1, 2]);
    assert!(skipped_all.is_empty());

    let sw = transduce(
        SkipWhile::new(|x: &i32| *x < 3).apply(Collect::new()),
        [1, 2, 3, 1, 4],
    );
    assert_eq!(sw, vec![3, 1, 4]);

    let mut observed = Vec::new();
    let piped = transduce(
        Inspect::new(|x: &i32| observed.push(*x))
            .then(FilterMap::new(|x: i32| (x % 2 == 0).then_some(x * 10)))
            .then(Enumerate::new())
            .apply(Collect::new()),
        1..=5,
    );
    assert_eq!(observed, vec![1, 2, 3, 4, 5]);
    assert_eq!(piped, vec![(0, 20), (1, 40)]);
}

#[test]
fn partition_reducer_zero_clone_and_dual_done_termination() {
    // Non-Clone item proves zero-clone routing.
    #[derive(Debug, PartialEq, Eq)]
    struct Item(i32);

    let items = (1..=10).map(Item);
    let mut seen = 0usize;
    let part = PartitionReducer::new(
        |item: &Item| {
            seen += 1;
            item.0 % 2 == 0
        },
        Take(2).apply(Collect::new()),
        Take(1).apply(Collect::new()),
    );
    let (evens, odds) = transduce(part, items);
    assert_eq!(evens, vec![Item(2), Item(4)]);
    assert_eq!(odds, vec![Item(1)]);
    // 1 -> odds (done!), 2 -> evens (1), 3 -> odds skipped, 4 -> evens (done! both done => stop)
    assert_eq!(seen, 4);
}
