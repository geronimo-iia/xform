#![no_std]

extern crate alloc;
#[cfg(feature = "std")]
extern crate std;

use alloc::rc::Rc;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::fmt::Debug;
use core::future::{Future, ready};
use core::mem::size_of;
use core::ops::ControlFlow;
use core::pin::pin;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context, Poll, Waker};

use xform::__private::AsyncSink;
use xform::{AsyncTransducer, StepFlow, SyncTransducer, Then, define_transducer, xform};

/// Minimal `#![no_std]` single-pass executor for ready futures.
fn block_on_ready<F: Future>(fut: F) -> F::Output {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut fut = pin!(fut);
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(out) => out,
        Poll::Pending => panic!("expected immediate Poll::Ready in no_std ready executor"),
    }
}

/// Runs a pipeline factory across all 4 drivers (`into_iter_sync`, `drive_sync`,
/// manual `push_sync + flush_sync`, and `push_async + flush_async`) and asserts
/// exact bit-for-bit output and error sequence equality.
fn assert_all_four_drivers_eq<In, Out, Err, P, Make>(
    label: &str,
    input: &[In],
    make_pipe: Make,
) -> Vec<Result<Out, Err>>
where
    In: Clone + Send + Debug,
    Out: PartialEq + Debug + Send,
    Err: PartialEq + Debug + Send,
    P: SyncTransducer<In, Out = Out, Err = Err> + AsyncTransducer<In, Out = Out, Err = Err>,
    Make: Fn() -> P,
{
    // 1. External pull: `into_iter_sync`
    let mut iter = make_pipe().into_iter_sync(input.iter().cloned());
    let mut seq_iter = Vec::new();
    for item in iter.by_ref() {
        seq_iter.push(item);
    }
    assert_eq!(
        iter.next(),
        None,
        "{label}: into_iter_sync must remain fused (None) after completion"
    );

    // 2. Internal pull: `drive_sync`
    let mut drive_pipe = make_pipe();
    let mut seq_drive = Vec::new();
    if let Err(err) = drive_pipe.drive_sync(input.iter().cloned(), |item| {
        seq_drive.push(Ok(item));
        Ok(ControlFlow::Continue(()))
    }) {
        seq_drive.push(Err(err));
    }

    // 3. Manual sync push: `push_sync` + `flush_sync`
    let mut sync_pipe = make_pipe();
    let mut seq_manual_sync = Vec::new();
    let mut halted_without_flush = false;
    for val in input.iter().cloned() {
        match sync_pipe.push_sync(val, |item| {
            seq_manual_sync.push(Ok(item));
            Ok(ControlFlow::Continue(()))
        }) {
            Ok(StepFlow::Continue) => {}
            Ok(StepFlow::SourceDone) => break,
            Ok(StepFlow::SinkClosed) => {
                halted_without_flush = true;
                break;
            }
            Err(err) => {
                seq_manual_sync.push(Err(err));
                halted_without_flush = true;
                break;
            }
        }
    }
    if !halted_without_flush
        && let Err(err) = sync_pipe.flush_sync(|item| {
            seq_manual_sync.push(Ok(item));
            Ok(ControlFlow::Continue(()))
        })
    {
        seq_manual_sync.push(Err(err));
    }

    // 4. Manual async push: `push_async` + `flush_async`
    let mut async_pipe = make_pipe();
    let mut seq_async = Vec::new();
    block_on_ready(async {
        let mut halted = false;
        for val in input.iter().cloned() {
            match async_pipe
                .push_async(val, |item| {
                    seq_async.push(Ok(item));
                    ready(Ok(ControlFlow::Continue(())))
                })
                .await
            {
                Ok(StepFlow::Continue) => {}
                Ok(StepFlow::SourceDone) => break,
                Ok(StepFlow::SinkClosed) => {
                    halted = true;
                    break;
                }
                Err(err) => {
                    seq_async.push(Err(err));
                    halted = true;
                    break;
                }
            }
        }
        if !halted
            && let Err(err) = async_pipe
                .flush_async(|item| {
                    seq_async.push(Ok(item));
                    ready(Ok(ControlFlow::Continue(())))
                })
                .await
        {
            seq_async.push(Err(err));
        }
    });

    assert_eq!(
        seq_iter, seq_drive,
        "{label}: into_iter_sync != drive_sync on input {input:?}"
    );
    assert_eq!(
        seq_iter, seq_manual_sync,
        "{label}: into_iter_sync != push_sync+flush_sync on input {input:?}"
    );
    assert_eq!(
        seq_iter, seq_async,
        "{label}: into_iter_sync != push_async+flush_async on input {input:?}"
    );

    seq_iter
}

// ============================================================================
// 1. Deterministic Unit Tests for Slicing, Indexing, Stateful & Windowing Ops
// ============================================================================

#[test]
fn take_zero_and_exact_nth_source_done_without_extra_upstream_pull() {
    // Verify `take(3)` signals `SourceDone` immediately upon emitting the 3rd item
    // so upstream does NOT pull a 4th item.
    let pulled = Arc::new(AtomicUsize::new(0));

    let pulled_drive = Arc::clone(&pulled);
    let counting_up = (1..=10_u32).inspect(move |_| {
        pulled_drive.fetch_add(1, Ordering::SeqCst);
    });
    let out = xform!(u32 { take(3) => map(|x| x * 10) })
        .collect_sync(counting_up)
        .unwrap();
    assert_eq!(out, vec![10, 20, 30]);
    assert_eq!(pulled.load(Ordering::SeqCst), 3);

    pulled.store(0, Ordering::SeqCst);
    let pulled_iter = Arc::clone(&pulled);
    let counting_up_iter = (1..=10_u32).inspect(move |_| {
        pulled_iter.fetch_add(1, Ordering::SeqCst);
    });
    let iter_out: Vec<u32> = xform!(u32 { take(3) => map(|x| x * 10) })
        .into_iter_sync(counting_up_iter)
        .map(Result::unwrap)
        .collect();
    assert_eq!(iter_out, vec![10, 20, 30]);
    assert_eq!(pulled.load(Ordering::SeqCst), 3);

    // `take(0)` returns `StepFlow::SourceDone` cleanly
    let mut zero_pipe = xform!(u32 { take(0) => map(|x| x + 1) });
    assert_eq!(
        zero_pipe.push_sync(42, |_| panic!("take(0) must never emit")),
        Ok(StepFlow::SourceDone)
    );
    assert_eq!(
        assert_all_four_drivers_eq("take(0)", &[1_u32, 2, 3], || {
            xform!(u32 { take(0) => map(|x| x + 1) })
        }),
        vec![]
    );
    assert_eq!(
        assert_all_four_drivers_eq("take(0) empty", &[], || {
            xform!(u32 { take(0) => reduce(99_u32, |a, x| *a += x) })
        }),
        vec![Ok(99)]
    );
}

#[test]
fn skip_take_while_skip_while_enumerate_and_dedup() {
    // `skip` + `enumerate` + `take_while`
    let seq = assert_all_four_drivers_eq(
        "skip_enumerate_take_while",
        &[10_u32, 20, 30, 40, 5, 50],
        || {
            xform!(u32 {
                ["skip2"] skip(2) =>
                ["enum"]  enumerate() =>
                ["while"] take_while(|(_, v)| *v >= 30) =>
            })
        },
    );
    assert_eq!(seq, vec![Ok((0, 30)), Ok((1, 40))]);

    // `skip_while` must NOT invoke its predicate again once it returns `false`
    let pred_calls = Arc::new(AtomicUsize::new(0));
    let seq_sw = assert_all_four_drivers_eq("skip_while_once", &[1_u32, 2, 5, 1, 2], || {
        let calls = Arc::clone(&pred_calls);
        calls.store(0, Ordering::SeqCst);
        xform!(u32 {
            skip_while(move |x| {
                calls.fetch_add(1, Ordering::SeqCst);
                *x < 5
            }) =>
        })
    });
    assert_eq!(seq_sw, vec![Ok(5), Ok(1), Ok(2)]);
    assert_eq!(pred_calls.load(Ordering::SeqCst), 3);

    // `dedup` suppresses consecutive duplicates while keeping non-adjacent repeats
    let seq_dedup = assert_all_four_drivers_eq(
        "dedup",
        &[1_u32, 1, 2, 2, 2, 1, 3, 3, 1, 1],
        || xform!(u32 { dedup() => }),
    );
    assert_eq!(seq_dedup, vec![Ok(1), Ok(2), Ok(1), Ok(3), Ok(1)]);
}

#[test]
fn scan_infers_accumulator_without_type_annotations_and_chunk_batch_niche() {
    // Niche optimization guarantee: `Option<Vec<u32>>` == `Vec<u32>`
    assert_eq!(size_of::<Option<Vec<u32>>>(), size_of::<Vec<u32>>());

    // `scan(init, f)` with zero type annotations on closure parameters or accumulator
    let scanned = assert_all_four_drivers_eq("scan_inferred", &[1_u32, 2, 3, 4], || {
        xform!(u32 {
            scan(0, |acc, x| {
                *acc += x;
                *acc * 10
            }) =>
        })
    });
    assert_eq!(scanned, vec![Ok(10), Ok(30), Ok(60), Ok(100)]);

    // `scan` with owned `String` state changing output type to `usize`
    let str_scanned = assert_all_four_drivers_eq("scan_string", &['a', 'b', 'c'], || {
        xform!(char {
            scan(String::new(), |buf, ch| {
                buf.push(ch);
                buf.len()
            }) =>
        })
    });
    assert_eq!(str_scanned, vec![Ok(1), Ok(2), Ok(3)]);

    // `chunk(3)` flushes partial tail; `batch(3)` drops partial tail
    let chunked = assert_all_four_drivers_eq(
        "chunk(3)",
        &[1_u32, 2, 3, 4, 5],
        || xform!(u32 { chunk(3) => }),
    );
    assert_eq!(chunked, vec![Ok(vec![1, 2, 3]), Ok(vec![4, 5])]);

    let chunked_empty = assert_all_four_drivers_eq(
        "chunk(3) empty",
        &[] as &[u32],
        || xform!(u32 { chunk(3) => }),
    );
    assert_eq!(chunked_empty, vec![]);

    let batched = assert_all_four_drivers_eq(
        "batch(3)",
        &[1_u32, 2, 3, 4, 5],
        || xform!(u32 { batch(3) => }),
    );
    assert_eq!(batched, vec![Ok(vec![1, 2, 3])]);
}

#[test]
#[should_panic(expected = "chunk(n) requires n > 0")]
fn chunk_zero_panics_at_construction() {
    let _ = xform!(u32 { chunk(0) => });
}

#[test]
#[should_panic(expected = "batch(n) requires n > 0")]
fn batch_zero_panics_at_construction() {
    let _ = xform!(u32 { batch(0) => });
}

// ============================================================================
// 2. Progressive Multi-Stage Cascading Flush Tests
// ============================================================================

#[test]
fn progressive_cascading_flush_chains() {
    // 1. `take(3) => reduce(...)` flushes the 3-item reduction when `take(3)` hits `SourceDone`
    let take_reduce =
        assert_all_four_drivers_eq("take(3)=>reduce", &[10_u32, 20, 30, 40, 50], || {
            xform!(u32 {
                take(3) =>
                reduce(0, |acc, x| *acc += x) =>
            })
        });
    assert_eq!(take_reduce, vec![Ok(60)]);

    // 2. `chunk(3) => map(...) => reduce(...)`
    let chunk_map_reduce =
        assert_all_four_drivers_eq("chunk(3)=>map=>reduce", &[1_u32, 2, 3, 4, 5], || {
            xform!(u32 {
                chunk(3) =>
                map(|c| c.into_iter().sum::<u32>() * 2) =>
                fold(100, |acc, s| *acc += s) =>
            })
        });
    // [1,2,3] -> 12; partial [4,5] -> 18; fold(100): 100 + 12 + 18 = 130
    assert_eq!(chunk_map_reduce, vec![Ok(130)]);

    // 3. `chunk(3) => flat_map(rev) => chunk(2)`
    let chunk_flat_rev_chunk = assert_all_four_drivers_eq(
        "chunk(3)=>flat_map(rev)=>chunk(2)",
        &[1_u32, 2, 3, 4, 5],
        || {
            xform!(u32 {
                chunk(3) =>
                flat_map(|mut c| {
                    c.reverse();
                    c
                }) =>
                chunk(2) =>
            })
        },
    );
    assert_eq!(
        chunk_flat_rev_chunk,
        vec![Ok(vec![3, 2]), Ok(vec![1, 5]), Ok(vec![4])]
    );

    // 4. `chunk(3) => flat_map(rev) => chunk(2) => reduce(...)`
    let four_stage_cascade = assert_all_four_drivers_eq(
        "chunk(3)=>flat_map(rev)=>chunk(2)=>reduce",
        &[1_u32, 2, 3, 4, 5],
        || {
            xform!(u32 {
                chunk(3) =>
                flat_map(|mut c| {
                    c.reverse();
                    c
                }) =>
                chunk(2) =>
                reduce(Vec::new(), |acc, pair| acc.push(pair.len())) =>
            })
        },
    );
    assert_eq!(four_stage_cascade, vec![Ok(vec![2, 2, 1])]);

    // 5. Upstream `flat_map` halted mid-batch by `take` while downstream `flat_map` + `reduce` drain & flush
    let nested_cut = assert_all_four_drivers_eq(
        "flat_map=>try_map=>take=>flat_map=>reduce",
        &[10_u32, 20],
        || {
            xform!(u32, &'static str {
                flat_map(|x| [x, x + 1, x + 2]) =>
                try_map(|x| if x == 12 { Err("must_not_reach_12") } else { Ok(x) }) =>
                take(2) =>
                flat_map(|y| [y, y * 10]) =>
                reduce(0_u32, |acc, z| *acc += z) =>
            })
        },
    );
    // Sub-items 10 -> [10, 100], 11 -> [11, 110]; 12 is cut by take(2)! Sum = 231.
    assert_eq!(nested_cut, vec![Ok(231)]);
}

// ============================================================================
// 3. Modular Composition Tests (`Then<A, B>`, `.then`, `.then_async`, `pipe`)
// ============================================================================

define_transducer! {
    fn reusable_window_sum(win: usize): u32 => Result<u32, &'static str> {
        ["chunk"] chunk(win) =>
        ["sum"]   map(|c| c.into_iter().sum::<u32>()) =>
    }
}

define_transducer! {
    async fn async_batch_validator(max_sum: u32): u32 => Result<u32, &'static str> {
        ["window"] pipe(reusable_window_sum(2)) =>
        ["check"]  and_then_async(move |sum| async move {
            if sum <= max_sum { Ok(sum * 10) } else { Err("sum_exceeded") }
        }) =>
    }
}

define_transducer! {
    struct StatefulWindowStruct(win: usize): u32 => Result<Vec<u32>, &'static str> {
        dedup() =>
        chunk(win) =>
    }
}

#[test]
fn modular_composition_then_and_pipe_across_all_positions() {
    // `.then(...)` + `Then` accessors (`first`, `second`, `into_parts`)
    let p1 = xform!(u32 { map(|x| x + 1) => });
    let p2 = xform!(u32 { chunk(2) => });
    let composed: Then<_, _> = p1.then(p2);
    let _ = (composed.first(), composed.second());
    let (a, b) = composed.into_parts();
    assert_eq!(
        a.then(b).collect_sync([1, 2, 3]),
        Ok(vec![vec![2, 3], vec![4]])
    );

    // `pipe(sub)` at head, middle, and tail with zero closure type annotations after `pipe`
    let full_seq =
        assert_all_four_drivers_eq("pipe_head_mid_tail", &[1_u32, 1, 2, 3, 3, 4, 5], || {
            let dedup_chunk = StatefulWindowStruct::new(2);
            let tail_fold = xform!(u32, &'static str {
                reduce(0_u32, |acc, v| *acc += v) =>
            });
            xform!(u32, &'static str {
                ["head_pipe"] pipe(dedup_chunk) =>
                ["batch_sum"] map(|batch| batch.into_iter().sum::<u32>()) =>
                ["mid_pipe"]  pipe(reusable_window_sum(2)) =>
                ["tail_pipe"] pipe(tail_fold) =>
            })
        });
    // Input [1,1,2,3,3,4,5] -> dedup: [1,2,3,4,5] -> chunk(2): [[1,2],[3,4],[5]]
    // -> batch_sum: [3, 7, 5] -> reusable_window_sum(2): [10, 5] -> tail_fold: [15]
    assert_eq!(full_seq, vec![Ok(15)]);

    // `pipe(sub)` as sole stage and back-to-back `pipe(s1) => pipe(s2)`
    let sole_seq = assert_all_four_drivers_eq("pipe_sole", &[2_u32, 4, 6], || {
        xform!(u32, &'static str {
            pipe(reusable_window_sum(2)) =>
        })
    });
    assert_eq!(sole_seq, vec![Ok(6), Ok(6)]);

    let back_to_back =
        assert_all_four_drivers_eq("pipe_back_to_back", &[1_u32, 2, 3, 4, 5], || {
            let s1 = xform!(u32 { take(4) => chunk(3) });
            let s2 = xform!(Vec<u32> { map(|v| v.len()) => reduce(0, |a, n| *a += n) });
            xform!(u32 {
                pipe(s1) =>
                pipe(s2) =>
            })
        });
    assert_eq!(back_to_back, vec![Ok(4)]);

    // `!Send` (`Rc<u32>`) works with both `.then(...)` and `pipe(...)`
    let factor = Rc::new(10_u32);
    let rc_sub = xform!(u32 {
        map(move |x| x * (*factor)) =>
        chunk(2) =>
    });
    let rc_outer = xform!(u32 {
        skip(1) =>
        pipe(rc_sub) =>
    })
    .then(xform!(Vec<u32> {
        map(|v| v.into_iter().sum::<u32>()) =>
    }));
    assert_eq!(rc_outer.collect_sync([9, 1, 2, 3]), Ok(vec![30, 30]));
}

#[test]
fn async_only_then_async_and_pipe_async_cascading_flush() {
    let make_async_pipe = || {
        let stage_a = xform!(u32, &'static str {
            filter(|x| *x % 2 == 1) =>
            map_async(|x| async move { x + 1 }) =>
        });
        let stage_b = async_batch_validator(20);
        let stage_c = xform!(u32, &'static str {
            ["async_splice"] pipe_async(stage_b) =>
            ["total"]        reduce(0_u32, |acc, v| *acc += v) =>
        });
        stage_a.then_async(stage_c)
    };

    // Input [1, 2, 3, 4, 5] -> filter odd: [1, 3, 5] -> +1: [2, 4, 6]
    // -> window_sum(2): [6, 6] -> *10: [60, 60] -> reduce: [120]
    let ok_res = block_on_ready(make_async_pipe().collect_async([1, 2, 3, 4, 5]));
    assert_eq!(ok_res, Ok(vec![120]));

    // Input [15, 17] -> [16, 18] -> sum 34 > 20 -> Err("sum_exceeded")
    let err_res = block_on_ready(make_async_pipe().collect_async([15, 17]));
    assert_eq!(err_res, Err("sum_exceeded"));
}

mod no_implicit_prelude_phase2_hygiene {
    #![no_implicit_prelude]

    ::xform::define_transducer! {
        pub(super) fn sub_stage(): u32 => u32 {
            ["dedup"] dedup() =>
            ["scan"]  scan(0_u32, |acc, x| {
                *acc += x;
                *acc
            }) =>
        }
    }

    #[test]
    fn all_phase2_ops_compile_and_run_without_implicit_prelude() {
        let p = ::xform::xform!(u32 {
            skip(1) =>
            skip_while(|x| *x < 2) =>
            take_while(|x| *x < 100) =>
            take(5) =>
            pipe(sub_stage()) =>
            enumerate() =>
            map(|(i, v)| v + (i.count_ones())) =>
            chunk(2) =>
            flat_map(|c| c) =>
            batch(2) =>
            flat_map(|b| b) =>
            fold(0_u32, |acc, x| *acc += x) =>
        });
        let res = ::xform::SyncTransducer::collect_sync(p, [0, 1, 2, 2, 3, 4, 5, 200]);
        ::core::assert!(::core::matches!(res, ::core::result::Result::Ok(_)));
    }
}

// ============================================================================
// 4. Randomized Differential Equivalence Oracle (50 Pipelines x 200 Inputs)
// ============================================================================

/// Deterministic `SplitMix64` PRNG (zero external crates).
#[derive(Clone, Copy)]
struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range_usize(&mut self, low: usize, high_inclusive: usize) -> usize {
        let span = (high_inclusive - low + 1) as u64;
        low + usize::try_from(self.next_u64() % span).unwrap()
    }

    fn range_i64(&mut self, low: i64, high_inclusive: i64) -> i64 {
        let span = (high_inclusive - low + 1).cast_unsigned();
        low + (self.next_u64() % span).cast_signed()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DiffErr {
    code: u8,
    at_val: i64,
}

#[derive(Debug, Clone, Copy)]
enum StageSpec {
    MapFilter {
        add: i64,
        keep_mod: i64,
    },
    FlatMapFilter {
        fanout: usize,
        delta: i64,
    },
    Take {
        n: usize,
    },
    Skip {
        n: usize,
    },
    SkipThenTake {
        skip_n: usize,
        take_n: usize,
    },
    TakeWhile {
        bound: i64,
    },
    SkipWhileDedup {
        bound: i64,
    },
    EnumerateMix {
        weight: i64,
    },
    Dedup,
    Scan {
        init: i64,
    },
    ChunkSum {
        n: usize,
    },
    ChunkRevFlat {
        n: usize,
    },
    ChunkRevChunkFlat {
        n1: usize,
        n2: usize,
    },
    BatchRevFlat {
        n: usize,
    },
    ReduceSum {
        init: i64,
    },
    TakeReduce {
        take_n: usize,
        init: i64,
    },
    ChunkMapFold {
        chunk_n: usize,
        init: i64,
    },
    TryMap {
        trigger_mod: i64,
        code: u8,
    },
    FlatTryMap {
        fanout: usize,
        trigger_mod: i64,
        code: u8,
    },
    NestedPipeChunkScan {
        chunk_n: usize,
        init: i64,
    },
}

impl StageSpec {
    fn random(rng: &mut SplitMix64) -> Self {
        match rng.range_usize(0, 19) {
            0 => Self::MapFilter {
                add: rng.range_i64(-5, 7),
                keep_mod: rng.range_i64(2, 4),
            },
            1 => Self::FlatMapFilter {
                fanout: rng.range_usize(0, 3),
                delta: rng.range_i64(-3, 5),
            },
            2 => Self::Take {
                n: rng.range_usize(0, 9),
            },
            3 => Self::Skip {
                n: rng.range_usize(0, 6),
            },
            4 => Self::SkipThenTake {
                skip_n: rng.range_usize(0, 4),
                take_n: rng.range_usize(0, 7),
            },
            5 => Self::TakeWhile {
                bound: rng.range_i64(4, 18),
            },
            6 => Self::SkipWhileDedup {
                bound: rng.range_i64(-2, 6),
            },
            7 => Self::EnumerateMix {
                weight: rng.range_i64(1, 3),
            },
            8 => Self::Dedup,
            9 => Self::Scan {
                init: rng.range_i64(-10, 10),
            },
            10 => Self::ChunkSum {
                n: rng.range_usize(1, 5),
            },
            11 => Self::ChunkRevFlat {
                n: rng.range_usize(1, 5),
            },
            12 => Self::ChunkRevChunkFlat {
                n1: rng.range_usize(1, 4),
                n2: rng.range_usize(1, 3),
            },
            13 => Self::BatchRevFlat {
                n: rng.range_usize(1, 4),
            },
            14 => Self::ReduceSum {
                init: rng.range_i64(0, 20),
            },
            15 => Self::TakeReduce {
                take_n: rng.range_usize(0, 6),
                init: rng.range_i64(-5, 15),
            },
            16 => Self::ChunkMapFold {
                chunk_n: rng.range_usize(1, 4),
                init: rng.range_i64(0, 10),
            },
            17 => Self::TryMap {
                trigger_mod: rng.range_i64(7, 13),
                code: u8::try_from(rng.range_usize(1, 9)).unwrap(),
            },
            18 => Self::FlatTryMap {
                fanout: rng.range_usize(1, 3),
                trigger_mod: rng.range_i64(9, 15),
                code: u8::try_from(rng.range_usize(10, 19)).unwrap(),
            },
            _ => Self::NestedPipeChunkScan {
                chunk_n: rng.range_usize(1, 4),
                init: rng.range_i64(1, 8),
            },
        }
    }
}

/// Concrete sum type wrapping 20 genuine multi-stage macro-fused `xform!` pipelines so
/// `SplitMix64` can assemble arbitrary multi-segment topologies at runtime without `Box<dyn>`!
macro_rules! define_segment_enum {
    ( $( $variant:ident ( $ty:ty ) ),+ $(,)? ) => {
        enum FusedSegment<$( $variant ),+> {
            $( $variant ( $ty ) ),+
        }

        impl<$( $variant ),+> SyncTransducer<i64> for FusedSegment<$( $variant ),+>
        where
            $( $variant: SyncTransducer<i64, Out = i64, Err = DiffErr> ),+
        {
            type Out = i64;
            type Err = DiffErr;

            fn push_sync<F>(&mut self, val: i64, on_item: F) -> Result<StepFlow, Self::Err>
            where
                F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
            {
                match self {
                    $( Self::$variant(inner) => inner.push_sync(val, on_item) ),+
                }
            }

            fn flush_sync<F>(&mut self, on_item: F) -> Result<StepFlow, Self::Err>
            where
                F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
            {
                match self {
                    $( Self::$variant(inner) => inner.flush_sync(on_item) ),+
                }
            }

            fn into_iter_sync<I>(self, upstream: I) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
            where
                I: IntoIterator<Item = i64>,
            {
                let up = upstream.into_iter().map(Ok);
                self.__into_try_iter_sync(up)
            }

            fn __into_try_iter_sync<I>(
                self,
                upstream: I,
            ) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
            where
                I: IntoIterator<Item = Result<i64, Self::Err>>,
            {
                enum SegIter<$( $variant ),+> {
                    $( $variant ( $variant ) ),+
                }
                impl<$( $variant ),+> Iterator for SegIter<$( $variant ),+>
                where
                    $( $variant: Iterator<Item = Result<i64, DiffErr>> ),+
                {
                    type Item = Result<i64, DiffErr>;
                    fn next(&mut self) -> Option<Self::Item> {
                        match self {
                            $( Self::$variant(it) => it.next() ),+
                        }
                    }
                }

                match self {
                    $( Self::$variant(inner) => SegIter::$variant(inner.__into_try_iter_sync(upstream)) ),+
                }
            }
        }

        #[allow(clippy::manual_async_fn)]
        impl<$( $variant ),+> AsyncTransducer<i64> for FusedSegment<$( $variant ),+>
        where
            $( $variant: AsyncTransducer<i64, Out = i64, Err = DiffErr> ),+
        {
            type Out = i64;
            type Err = DiffErr;

            fn push_async<F, Fut>(
                &mut self,
                val: i64,
                on_item: F,
            ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
            where
                F: FnMut(Self::Out) -> Fut + Send,
                Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
            {
                async move {
                    match self {
                        $( Self::$variant(inner) => inner.push_async(val, on_item).await ),+
                    }
                }
            }

            fn flush_async<F, Fut>(
                &mut self,
                on_item: F,
            ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
            where
                F: FnMut(Self::Out) -> Fut + Send,
                Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
            {
                async move {
                    match self {
                        $( Self::$variant(inner) => inner.flush_async(on_item).await ),+
                    }
                }
            }

            fn __push_sink_async<S>(
                &mut self,
                val: i64,
                sink: &mut S,
            ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
            where
                S: AsyncSink<Self::Out, Err = Self::Err>,
            {
                async move {
                    match self {
                        $( Self::$variant(inner) => inner.__push_sink_async(val, sink).await ),+
                    }
                }
            }

            fn __flush_sink_async<S>(
                &mut self,
                sink: &mut S,
            ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
            where
                S: AsyncSink<Self::Out, Err = Self::Err>,
            {
                async move {
                    match self {
                        $( Self::$variant(inner) => inner.__flush_sink_async(sink).await ),+
                    }
                }
            }
        }
    };
}

define_segment_enum!(
    S0(S0),
    S1(S1),
    S2(S2),
    S3(S3),
    S4(S4),
    S5(S5),
    S6(S6),
    S7(S7),
    S8(S8),
    S9(S9),
    S10(S10),
    S11(S11),
    S12(S12),
    S13(S13),
    S14(S14),
    S15(S15),
    S16(S16),
    S17(S17),
    S18(S18),
    S19(S19),
);

#[allow(clippy::too_many_lines)]
fn build_segment(
    spec: StageSpec,
) -> impl SyncTransducer<i64, Out = i64, Err = DiffErr> + AsyncTransducer<i64, Out = i64, Err = DiffErr>
{
    match spec {
        StageSpec::MapFilter { add, keep_mod } => FusedSegment::S0(xform!(i64, DiffErr {
            map(move |x| x.wrapping_add(add)) =>
            filter(move |x| x.rem_euclid(keep_mod) != 0) =>
        })),
        StageSpec::FlatMapFilter { fanout, delta } => FusedSegment::S1(xform!(i64, DiffErr {
            flat_map(move |x| {
                (0..fanout).map(move |k| {
                    x.wrapping_add(delta * i64::try_from(k).unwrap())
                })
            }) =>
            filter(|v| *v != -999) =>
        })),
        StageSpec::Take { n } => FusedSegment::S2(xform!(i64, DiffErr {
            take(n) =>
        })),
        StageSpec::Skip { n } => FusedSegment::S3(xform!(i64, DiffErr {
            skip(n) =>
        })),
        StageSpec::SkipThenTake { skip_n, take_n } => FusedSegment::S4(xform!(i64, DiffErr {
            skip(skip_n) =>
            take(take_n) =>
        })),
        StageSpec::TakeWhile { bound } => FusedSegment::S5(xform!(i64, DiffErr {
            take_while(move |x| x.wrapping_abs() <= bound) =>
        })),
        StageSpec::SkipWhileDedup { bound } => FusedSegment::S6(xform!(i64, DiffErr {
            skip_while(move |x| *x < bound) =>
            dedup() =>
        })),
        StageSpec::EnumerateMix { weight } => FusedSegment::S7(xform!(i64, DiffErr {
            enumerate() =>
            map(move |(idx, x)| x.wrapping_add(i64::try_from(idx).unwrap().wrapping_mul(weight))) =>
        })),
        StageSpec::Dedup => FusedSegment::S8(xform!(i64, DiffErr {
            dedup() =>
        })),
        StageSpec::Scan { init } => FusedSegment::S9(xform!(i64, DiffErr {
            scan(init, |acc, x| {
                *acc = acc.wrapping_add(x);
                *acc
            }) =>
        })),
        StageSpec::ChunkSum { n } => FusedSegment::S10(xform!(i64, DiffErr {
            chunk(n) =>
            map(|c| c.into_iter().fold(0_i64, i64::wrapping_add)) =>
        })),
        StageSpec::ChunkRevFlat { n } => FusedSegment::S11(xform!(i64, DiffErr {
            chunk(n) =>
            flat_map(|mut c| {
                c.reverse();
                c
            }) =>
        })),
        StageSpec::ChunkRevChunkFlat { n1, n2 } => FusedSegment::S12(xform!(i64, DiffErr {
            chunk(n1) =>
            flat_map(|mut c| {
                c.reverse();
                c
            }) =>
            chunk(n2) =>
            flat_map(|c| c) =>
        })),
        StageSpec::BatchRevFlat { n } => FusedSegment::S13(xform!(i64, DiffErr {
            batch(n) =>
            flat_map(|mut b| {
                b.reverse();
                b
            }) =>
        })),
        StageSpec::ReduceSum { init } => FusedSegment::S14(xform!(i64, DiffErr {
            reduce(init, |acc, x| *acc = acc.wrapping_add(x)) =>
        })),
        StageSpec::TakeReduce { take_n, init } => FusedSegment::S15(xform!(i64, DiffErr {
            take(take_n) =>
            reduce(init, |acc, x| *acc = acc.wrapping_add(x)) =>
        })),
        StageSpec::ChunkMapFold { chunk_n, init } => FusedSegment::S16(xform!(i64, DiffErr {
            chunk(chunk_n) =>
            map(|c| c.into_iter().fold(0_i64, i64::wrapping_add)) =>
            fold(init, |acc, s| *acc = acc.wrapping_add(s)) =>
        })),
        StageSpec::TryMap { trigger_mod, code } => FusedSegment::S17(xform!(i64, DiffErr {
            try_map(move |x| {
                if x.rem_euclid(trigger_mod) == trigger_mod - 1 {
                    Err(DiffErr { code, at_val: x })
                } else {
                    Ok(x.wrapping_mul(2).wrapping_sub(1))
                }
            }) =>
        })),
        StageSpec::FlatTryMap {
            fanout,
            trigger_mod,
            code,
        } => FusedSegment::S18(xform!(i64, DiffErr {
            flat_map(move |x| (0..fanout).map(move |i| x.wrapping_add(i64::try_from(i).unwrap()))) =>
            try_map(move |v| {
                if v.rem_euclid(trigger_mod) == trigger_mod - 1 {
                    Err(DiffErr { code, at_val: v })
                } else {
                    Ok(v)
                }
            }) =>
        })),
        StageSpec::NestedPipeChunkScan { chunk_n, init } => {
            let sub = xform!(i64, DiffErr {
                chunk(chunk_n) =>
                map(|c| c.into_iter().fold(0_i64, i64::wrapping_add)) =>
            });
            FusedSegment::S19(xform!(i64, DiffErr {
                pipe(sub) =>
                scan(init, |acc, s| {
                    *acc = acc.wrapping_add(s);
                    *acc
                }) =>
            }))
        }
    }
}

#[test]
fn differential_equivalence_oracle_50_random_pipelines_x_200_inputs() {
    const NUM_PIPELINES: usize = 50;
    const NUM_INPUTS: usize = 200;

    let mut rng = SplitMix64::new(0x5846_4F52_4D5F_5632); // "XFORM_V2"

    // Pre-generate 200 diverse input vectors covering empty, singleton, duplicate runs,
    // negative numbers, error-trigger candidates, and multi-chunk lengths (0..=32).
    let mut input_corpus: Vec<Vec<i64>> = Vec::with_capacity(NUM_INPUTS);
    input_corpus.push(Vec::new());
    input_corpus.push(vec![0]);
    input_corpus.push(vec![7, 7, 7, 7]);
    for _ in 3..NUM_INPUTS {
        let len = rng.range_usize(0, 32);
        let mut vec_in = Vec::with_capacity(len);
        for _ in 0..len {
            // 25% chance to repeat previous element so `dedup()` gets frequent consecutive hits
            if !vec_in.is_empty() && rng.range_usize(0, 3) == 0 {
                vec_in.push(*vec_in.last().unwrap());
            } else {
                vec_in.push(rng.range_i64(-15, 25));
            }
        }
        input_corpus.push(vec_in);
    }

    for pipe_idx in 0..NUM_PIPELINES {
        let s_a = StageSpec::random(&mut rng);
        let s_b = StageSpec::random(&mut rng);
        let s_c = StageSpec::random(&mut rng);
        let s_d = StageSpec::random(&mut rng);
        let use_fourth = rng.range_usize(0, 1) == 1;

        let make_pipeline = || {
            let seg_a = build_segment(s_a);
            let seg_b = build_segment(s_b);
            let seg_c = build_segment(s_c);

            // Mix both `.then(...)` combinator composition AND `xform! { pipe(...) }` splicing!
            let ab = seg_a.then(seg_b);
            let abc = xform!(i64, DiffErr {
                pipe(ab) =>
                pipe(seg_c) =>
            });

            if use_fourth {
                abc.then(build_segment(s_d))
            } else {
                // Identity tail keeps return type concrete without `Box<dyn>`
                abc.then(build_segment(StageSpec::Skip { n: 0 }))
            }
        };

        for (input_idx, input) in input_corpus.iter().enumerate() {
            let full_seq = assert_all_four_drivers_eq("splitmix64_oracle", input, make_pipeline);

            // Also verify downstream `SinkClosed` early-break parity across drivers when >= 2 items emit!
            if full_seq.len() >= 2 && full_seq[0].is_ok() {
                let limit = 1 + ((pipe_idx + input_idx) % (full_seq.len() - 1));
                let iter_prefix: Vec<Result<i64, DiffErr>> = make_pipeline()
                    .into_iter_sync(input.iter().copied())
                    .take(limit)
                    .collect();

                // `drive_sync` breaking after `limit` items
                let mut drive_pipe = make_pipeline();
                let mut drive_prefix = Vec::new();
                if let Err(err) = drive_pipe.drive_sync(input.iter().copied(), |item| {
                    drive_prefix.push(Ok(item));
                    if drive_prefix.len() == limit {
                        Ok(ControlFlow::Break(()))
                    } else {
                        Ok(ControlFlow::Continue(()))
                    }
                }) {
                    drive_prefix.push(Err(err));
                }

                // `drive_async` breaking after `limit` items
                let mut async_pipe = make_pipeline();
                let mut async_prefix = Vec::new();
                if let Err(err) =
                    block_on_ready(async_pipe.drive_async(input.iter().copied(), |item| {
                        async_prefix.push(Ok(item));
                        let flow = if async_prefix.len() == limit {
                            ControlFlow::Break(())
                        } else {
                            ControlFlow::Continue(())
                        };
                        ready(Ok(flow))
                    }))
                {
                    async_prefix.push(Err(err));
                }

                assert_eq!(
                    iter_prefix, drive_prefix,
                    "SinkClosed prefix mismatch (iter vs drive_sync) on pipe #{pipe_idx} ({s_a:?} => {s_b:?} => {s_c:?} => {s_d:?}), input #{input_idx}"
                );
                assert_eq!(
                    iter_prefix, async_prefix,
                    "SinkClosed prefix mismatch (iter vs drive_async) on pipe #{pipe_idx} ({s_a:?} => {s_b:?} => {s_c:?} => {s_d:?}), input #{input_idx}"
                );
            }
        }
    }
}

#[test]
fn deep_single_block_fused_topologies_across_200_random_inputs() {
    let mut rng = SplitMix64::new(0xF05E_D002_CAFE_BEEF);
    let mut inputs = Vec::with_capacity(200);
    inputs.push(Vec::new());
    for _ in 1..200 {
        let len = rng.range_usize(0, 30);
        let mut v = Vec::with_capacity(len);
        for _ in 0..len {
            v.push(rng.range_i64(-8, 16));
        }
        inputs.push(v);
    }

    for (idx, input) in inputs.iter().enumerate() {
        let c1 = 1 + (idx % 4);
        let c2 = 1 + ((idx / 2) % 3);
        let take_limit = idx % 9;
        let skip_n = idx % 4;

        // 11-stage single-block `Fused<Ops, State>` pipeline exercising multiple `flat_map`s,
        // multiple `chunk`s, `batch`, `take`, `skip_while`, `enumerate`, `dedup`, `scan`,
        // `try_map`, and `reduce` inside ONE fused state machine.
        let _ = assert_all_four_drivers_eq("deep_11_stage_fused", input, || {
            xform!(i64, DiffErr {
                skip(skip_n) =>
                skip_while(|x| *x < -4) =>
                flat_map(|x| [x, x, x.wrapping_add(1)]) =>
                dedup() =>
                enumerate() =>
                scan(0_i64, |acc, (i, x)| {
                    *acc = acc.wrapping_add(x).wrapping_add(i64::try_from(i).unwrap());
                    *acc
                }) =>
                chunk(c1) =>
                flat_map(|mut c| {
                    c.reverse();
                    c
                }) =>
                take(take_limit) =>
                chunk(c2) =>
                try_map(|pair| {
                    let s = pair.into_iter().fold(0_i64, i64::wrapping_add);
                    if s.rem_euclid(17) == 16 {
                        Err(DiffErr { code: 77, at_val: s })
                    } else {
                        Ok(s)
                    }
                }) =>
                reduce(5_i64, |acc, s| *acc = acc.wrapping_add(s)) =>
            })
        });
    }
}

#[test]
fn custom_manual_transducer_impl_composes_via_default_trait_bridges() {
    struct ManualDoubler;

    impl SyncTransducer<u32> for ManualDoubler {
        type Out = u32;
        type Err = &'static str;

        fn push_sync<F>(&mut self, val: u32, mut on_item: F) -> Result<StepFlow, Self::Err>
        where
            F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
        {
            if val == 99 {
                return Err("manual_err");
            }
            Ok(StepFlow::from_sink(on_item(val * 2)?))
        }

        fn flush_sync<F>(&mut self, mut on_item: F) -> Result<StepFlow, Self::Err>
        where
            F: FnMut(Self::Out) -> Result<ControlFlow<()>, Self::Err>,
        {
            Ok(StepFlow::from_sink(on_item(1000)?))
        }

        fn into_iter_sync<I>(
            mut self,
            upstream: I,
        ) -> impl Iterator<Item = Result<Self::Out, Self::Err>>
        where
            I: IntoIterator<Item = u32>,
        {
            let mut out = Vec::new();
            if let Err(e) = self.drive_sync(upstream, |v| {
                out.push(Ok(v));
                Ok(ControlFlow::Continue(()))
            }) {
                out.push(Err(e));
            }
            out.into_iter()
        }
    }

    #[allow(clippy::manual_async_fn)]
    impl AsyncTransducer<u32> for ManualDoubler {
        type Out = u32;
        type Err = &'static str;

        fn push_async<F, Fut>(
            &mut self,
            val: u32,
            mut on_item: F,
        ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
        where
            F: FnMut(Self::Out) -> Fut + Send,
            Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
        {
            async move {
                if val == 99 {
                    return Err("manual_err");
                }
                Ok(StepFlow::from_sink(on_item(val * 2).await?))
            }
        }

        fn flush_async<F, Fut>(
            &mut self,
            mut on_item: F,
        ) -> impl Future<Output = Result<StepFlow, Self::Err>> + Send
        where
            F: FnMut(Self::Out) -> Fut + Send,
            Fut: Future<Output = Result<ControlFlow<()>, Self::Err>> + Send,
        {
            async move { Ok(StepFlow::from_sink(on_item(1000).await?)) }
        }
    }

    let ok_seq = assert_all_four_drivers_eq("manual_bridge_ok", &[1_u32, 2, 3], || {
        xform!(u32, &'static str {
            map(|x| x + 1) =>
            pipe(ManualDoubler) =>
            chunk(2) =>
        })
    });
    // [1,2,3] -> +1: [2,3,4] -> *2 + flush(1000): [4, 6, 8, 1000] -> chunk(2): [[4,6], [8,1000]]
    assert_eq!(ok_seq, vec![Ok(vec![4, 6]), Ok(vec![8, 1000])]);

    let err_seq = assert_all_four_drivers_eq("manual_bridge_err", &[1_u32, 98, 2], || {
        xform!(u32, &'static str { map(|x| x + 1) => }).then(ManualDoubler)
    });
    assert_eq!(err_seq, vec![Ok(4), Err("manual_err")]);
}

#[cfg(feature = "std")]
#[tokio::test]
async fn multi_poll_async_suspension_across_cascading_windows_and_composition() {
    let sub = xform!(u32, &'static str {
        chunk(3) =>
        and_then_async(|batch| async move {
            tokio::task::yield_now().await;
            Ok(batch.into_iter().sum::<u32>())
        }) =>
    });

    let pipe = xform!(u32, &'static str {
        flat_map(|x| [x, x + 10]) =>
        take(5) =>
        pipe_async(sub) =>
        map_async(|s| async move {
            tokio::task::yield_now().await;
            s * 2
        }) =>
        reduce(Vec::new(), Vec::push) =>
    });

    // Input [1, 2, 3]:
    // flat_map: [1, 11, 2, 12, 3, 13] -> take(5): [1, 11, 2, 12, 3]
    // sub chunk(3): [1, 11, 2] -> 14, flush [12, 3] -> 15
    // map_async(*2): [28, 30] -> reduce: [vec![28, 30]]
    let res = tokio::spawn(async move { pipe.collect_async([1, 2, 3]).await })
        .await
        .unwrap();
    assert_eq!(res, Ok(vec![vec![28, 30]]));
}
