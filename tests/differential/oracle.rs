use alloc::vec;
use alloc::vec::Vec;
use core::future::{Future, ready};
use core::ops::ControlFlow;

use xform::__private::AsyncSink;
use xform::{AsyncTransducer, StepFlow, SyncTransducer, xform};

use super::helpers::{assert_all_four_drivers_eq, block_on_ready};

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
        StageSpec::Take { n } => FusedSegment::S2(xform!(i64, DiffErr { take(n) => })),
        StageSpec::Skip { n } => FusedSegment::S3(xform!(i64, DiffErr { skip(n) => })),
        StageSpec::SkipThenTake { skip_n, take_n } => FusedSegment::S4(xform!(i64, DiffErr {
            skip(skip_n) => take(take_n) =>
        })),
        StageSpec::TakeWhile { bound } => FusedSegment::S5(xform!(i64, DiffErr {
            take_while(move |x| x.wrapping_abs() <= bound) =>
        })),
        StageSpec::SkipWhileDedup { bound } => FusedSegment::S6(xform!(i64, DiffErr {
            skip_while(move |x| *x < bound) => dedup() =>
        })),
        StageSpec::EnumerateMix { weight } => FusedSegment::S7(xform!(i64, DiffErr {
            enumerate() =>
            map(move |(idx, x)| x.wrapping_add(i64::try_from(idx).unwrap().wrapping_mul(weight))) =>
        })),
        StageSpec::Dedup => FusedSegment::S8(xform!(i64, DiffErr { dedup() => })),
        StageSpec::Scan { init } => FusedSegment::S9(xform!(i64, DiffErr {
            scan(init, |acc, x| { *acc = acc.wrapping_add(x); *acc }) =>
        })),
        StageSpec::ChunkSum { n } => FusedSegment::S10(xform!(i64, DiffErr {
            chunk(n) => map(|c| c.into_iter().fold(0_i64, i64::wrapping_add)) =>
        })),
        StageSpec::ChunkRevFlat { n } => FusedSegment::S11(xform!(i64, DiffErr {
            chunk(n) => flat_map(|mut c| { c.reverse(); c }) =>
        })),
        StageSpec::ChunkRevChunkFlat { n1, n2 } => FusedSegment::S12(xform!(i64, DiffErr {
            chunk(n1) => flat_map(|mut c| { c.reverse(); c }) =>
            chunk(n2) => flat_map(|c| c) =>
        })),
        StageSpec::BatchRevFlat { n } => FusedSegment::S13(xform!(i64, DiffErr {
            batch(n) => flat_map(|mut b| { b.reverse(); b }) =>
        })),
        StageSpec::ReduceSum { init } => FusedSegment::S14(xform!(i64, DiffErr {
            reduce(init, |acc, x| *acc = acc.wrapping_add(x)) =>
        })),
        StageSpec::TakeReduce { take_n, init } => FusedSegment::S15(xform!(i64, DiffErr {
            take(take_n) => reduce(init, |acc, x| *acc = acc.wrapping_add(x)) =>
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
                chunk(chunk_n) => map(|c| c.into_iter().fold(0_i64, i64::wrapping_add)) =>
            });
            FusedSegment::S19(xform!(i64, DiffErr {
                pipe(sub) => scan(init, |acc, s| { *acc = acc.wrapping_add(s); *acc }) =>
            }))
        }
    }
}

#[test]
fn differential_equivalence_oracle_50_random_pipelines_x_200_inputs() {
    const NUM_PIPELINES: usize = 50;
    const NUM_INPUTS: usize = 200;

    let mut rng = SplitMix64::new(0x5846_4F52_4D5F_5632); // "XFORM_V2"

    let mut input_corpus: Vec<Vec<i64>> = Vec::with_capacity(NUM_INPUTS);
    input_corpus.push(Vec::new());
    input_corpus.push(vec![0]);
    input_corpus.push(vec![7, 7, 7, 7]);
    for _ in 3..NUM_INPUTS {
        let len = rng.range_usize(0, 32);
        let mut vec_in = Vec::with_capacity(len);
        for _ in 0..len {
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

            let ab = seg_a.then(seg_b);
            let abc = xform!(i64, DiffErr { pipe(ab) => pipe(seg_c) => });

            if use_fourth {
                abc.then(build_segment(s_d))
            } else {
                abc.then(build_segment(StageSpec::Skip { n: 0 }))
            }
        };

        for (input_idx, input) in input_corpus.iter().enumerate() {
            let full_seq = assert_all_four_drivers_eq("splitmix64_oracle", input, make_pipeline);

            if full_seq.len() >= 2 && full_seq[0].is_ok() {
                let limit = 1 + ((pipe_idx + input_idx) % (full_seq.len() - 1));
                let iter_prefix: Vec<Result<i64, DiffErr>> = make_pipeline()
                    .into_iter_sync(input.iter().copied())
                    .take(limit)
                    .collect();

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
