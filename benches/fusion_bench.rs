//! Criterion benchmark suite comparing `xform!` loop-fused transducers against hand-written
//! Rust loops, `std::iter::Iterator`, manual RPITIT `AsyncSink` combinator chains, and
//! `futures_util::stream` adapters.

use core::future::{Future, ready};
use core::ops::ControlFlow;

use criterion::{Criterion, Throughput, black_box, criterion_group, criterion_main};
use futures_util::stream::{self, StreamExt as _};
use xform::{AsyncTransducer, SyncTransducer, xform};

const SYNC_N: u64 = 100_000;
const SYNC_TAKE: usize = 40_000;
const WINDOW_N: u64 = 10_000;
const ASYNC_N: u64 = 4_000;

// ============================================================================
// Benchmark 1: Sync 100k items (`map => filter => scan => take`)
// ============================================================================

fn bench_sync_linear_100k(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_linear_100k");
    group.throughput(Throughput::Elements(SYNC_N));

    group.bench_function("xform_drive_sync", |b| {
        b.iter(|| {
            let mut pipe = xform!(u64 {
                map(|x| x.wrapping_mul(3).wrapping_add(1)) =>
                filter(|x| *x % 2 == 0) =>
                scan(0_u64, |acc, x| {
                    *acc = acc.wrapping_add(x);
                    *acc
                }) =>
                take(SYNC_TAKE) =>
            });
            let mut total = 0_u64;
            let _ = pipe.drive_sync(0..black_box(SYNC_N), |v| {
                total = total.wrapping_add(v);
                Ok(ControlFlow::Continue(()))
            });
            black_box(total)
        });
    });

    group.bench_function("xform_into_iter_sync", |b| {
        b.iter(|| {
            let pipe = xform!(u64 {
                map(|x| x.wrapping_mul(3).wrapping_add(1)) =>
                filter(|x| *x % 2 == 0) =>
                scan(0_u64, |acc, x| {
                    *acc = acc.wrapping_add(x);
                    *acc
                }) =>
                take(SYNC_TAKE) =>
            });
            let mut total = 0_u64;
            for item in pipe.into_iter_sync(0..black_box(SYNC_N)) {
                let Ok(v) = item;
                total = total.wrapping_add(v);
            }
            black_box(total)
        });
    });

    group.bench_function("hand_written_for_loop", |b| {
        b.iter(|| {
            let mut acc = 0_u64;
            let mut taken = 0_usize;
            let mut total = 0_u64;
            for x in 0..black_box(SYNC_N) {
                let y = x.wrapping_mul(3).wrapping_add(1);
                if !y.is_multiple_of(2) {
                    continue;
                }
                acc = acc.wrapping_add(y);
                total = total.wrapping_add(acc);
                taken += 1;
                if taken == SYNC_TAKE {
                    break;
                }
            }
            black_box(total)
        });
    });

    group.bench_function("std_iter_chain", |b| {
        b.iter(|| {
            let mut total = 0_u64;
            for v in (0..black_box(SYNC_N))
                .map(|x| x.wrapping_mul(3).wrapping_add(1))
                .filter(|x| (*x).is_multiple_of(2))
                .scan(0_u64, |acc, x| {
                    *acc = acc.wrapping_add(x);
                    Some(*acc)
                })
                .take(SYNC_TAKE)
            {
                total = total.wrapping_add(v);
            }
            black_box(total)
        });
    });

    group.finish();
}

// ============================================================================
// Benchmark 2: Sync windowed expansion (`flat_map => filter => chunk(64) => reduce`)
// ============================================================================

fn bench_sync_windowed_expansion(c: &mut Criterion) {
    let mut group = c.benchmark_group("sync_windowed_expansion");
    group.throughput(Throughput::Elements(WINDOW_N * 4));

    group.bench_function("xform_drive_sync", |b| {
        b.iter(|| {
            let mut pipe = xform!(u64 {
                flat_map(|x| [x, x.wrapping_add(1), x.wrapping_mul(2), x ^ 0x55]) =>
                filter(|x| *x % 3 != 0) =>
                chunk(64) =>
                reduce(0_u64, |acc, batch| {
                    for v in batch {
                        *acc = acc.wrapping_add(v);
                    }
                }) =>
            });
            let mut out = 0_u64;
            let _ = pipe.drive_sync(0..black_box(WINDOW_N), |sum| {
                out = sum;
                Ok(ControlFlow::Continue(()))
            });
            black_box(out)
        });
    });

    group.bench_function("xform_into_iter_sync", |b| {
        b.iter(|| {
            let pipe = xform!(u64 {
                flat_map(|x| [x, x.wrapping_add(1), x.wrapping_mul(2), x ^ 0x55]) =>
                filter(|x| *x % 3 != 0) =>
                chunk(64) =>
                reduce(0_u64, |acc, batch| {
                    for v in batch {
                        *acc = acc.wrapping_add(v);
                    }
                }) =>
            });
            let mut out = 0_u64;
            for item in pipe.into_iter_sync(0..black_box(WINDOW_N)) {
                let Ok(sum) = item;
                out = sum;
            }
            black_box(out)
        });
    });

    group.bench_function("hand_written_nested_loops", |b| {
        b.iter(|| {
            let mut buf = Vec::with_capacity(64);
            let mut acc = 0_u64;
            for x in 0..black_box(WINDOW_N) {
                for y in [x, x.wrapping_add(1), x.wrapping_mul(2), x ^ 0x55] {
                    if y.is_multiple_of(3) {
                        continue;
                    }
                    buf.push(y);
                    if buf.len() == 64 {
                        for v in buf.drain(..) {
                            acc = acc.wrapping_add(v);
                        }
                    }
                }
            }
            if !buf.is_empty() {
                for v in buf {
                    acc = acc.wrapping_add(v);
                }
            }
            black_box(acc)
        });
    });

    group.finish();
}

// ============================================================================
// Benchmark 3: Async monadic fusion (`flat_map => filter => chunk(32) => and_then_async`)
// ============================================================================

/// Manual RPITIT `AsyncSink` baseline (nested generic combinator chain).
trait ManualAsyncSink<T> {
    type Err;
    fn push(&mut self, item: T) -> impl Future<Output = Result<(), Self::Err>> + Send;
    fn flush(&mut self) -> impl Future<Output = Result<(), Self::Err>> + Send;
}

struct SumSink {
    total: u64,
}

impl ManualAsyncSink<u64> for SumSink {
    type Err = ();
    fn push(&mut self, item: u64) -> impl Future<Output = Result<(), ()>> + Send {
        self.total = self.total.wrapping_add(item);
        ready(Ok(()))
    }
    fn flush(&mut self) -> impl Future<Output = Result<(), ()>> + Send {
        ready(Ok(()))
    }
}

struct AndThenAsyncStage<F, S> {
    f: F,
    next: S,
}

impl<T, U, Fut, F, S> ManualAsyncSink<T> for AndThenAsyncStage<F, S>
where
    T: Send,
    U: Send,
    F: FnMut(T) -> Fut + Send,
    Fut: Future<Output = Result<U, S::Err>> + Send,
    S: ManualAsyncSink<U> + Send,
{
    type Err = S::Err;
    async fn push(&mut self, item: T) -> Result<(), Self::Err> {
        let out = (self.f)(item).await?;
        self.next.push(out).await
    }
    async fn flush(&mut self) -> Result<(), Self::Err> {
        self.next.flush().await
    }
}

struct ChunkStage<T, S> {
    size: usize,
    buf: Vec<T>,
    next: S,
}

impl<T, S> ManualAsyncSink<T> for ChunkStage<T, S>
where
    T: Send,
    S: ManualAsyncSink<Vec<T>> + Send,
{
    type Err = S::Err;
    async fn push(&mut self, item: T) -> Result<(), Self::Err> {
        self.buf.push(item);
        if self.buf.len() >= self.size {
            let batch = core::mem::replace(&mut self.buf, Vec::with_capacity(self.size));
            self.next.push(batch).await?;
        }
        Ok(())
    }
    async fn flush(&mut self) -> Result<(), Self::Err> {
        if !self.buf.is_empty() {
            let batch = core::mem::take(&mut self.buf);
            self.next.push(batch).await?;
        }
        self.next.flush().await
    }
}

struct FilterStage<P, S> {
    pred: P,
    next: S,
}

impl<T, P, S> ManualAsyncSink<T> for FilterStage<P, S>
where
    T: Send,
    P: FnMut(&T) -> bool + Send,
    S: ManualAsyncSink<T> + Send,
{
    type Err = S::Err;
    async fn push(&mut self, item: T) -> Result<(), Self::Err> {
        if (self.pred)(&item) {
            self.next.push(item).await?;
        }
        Ok(())
    }
    async fn flush(&mut self) -> Result<(), Self::Err> {
        self.next.flush().await
    }
}

struct FlatMapStage<F, S> {
    f: F,
    next: S,
}

impl<T, It, F, S> ManualAsyncSink<T> for FlatMapStage<F, S>
where
    T: Send,
    F: FnMut(T) -> It + Send,
    It: IntoIterator,
    It::IntoIter: Send,
    It::Item: Send,
    S: ManualAsyncSink<It::Item> + Send,
{
    type Err = S::Err;
    async fn push(&mut self, item: T) -> Result<(), Self::Err> {
        for sub in (self.f)(item) {
            self.next.push(sub).await?;
        }
        Ok(())
    }
    async fn flush(&mut self) -> Result<(), Self::Err> {
        self.next.flush().await
    }
}

fn bench_async_monadic_fusion(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("build tokio runtime");

    let mut group = c.benchmark_group("async_monadic_fusion");
    group.throughput(Throughput::Elements(ASYNC_N * 4));

    group.bench_function("xform_push_async", |b| {
        b.to_async(&rt).iter(|| async {
            let mut pipe = xform!(u64, () {
                flat_map(|x| [x, x.wrapping_add(1), x.wrapping_mul(2), x ^ 0x55]) =>
                filter(|x| *x % 2 == 0) =>
                chunk(32) =>
                and_then_async(|batch| async move {
                    Ok(batch.into_iter().fold(0_u64, u64::wrapping_add))
                }) =>
            });
            let mut total = 0_u64;
            for x in 0..black_box(ASYNC_N) {
                let _ = pipe
                    .push_async(x, |sum| {
                        total = total.wrapping_add(sum);
                        ready(Ok(ControlFlow::Continue(())))
                    })
                    .await;
            }
            let _ = pipe
                .flush_async(|sum| {
                    total = total.wrapping_add(sum);
                    ready(Ok(ControlFlow::Continue(())))
                })
                .await;
            black_box(total)
        });
    });

    group.bench_function("manual_rpitit_combinators", |b| {
        b.to_async(&rt).iter(|| async {
            let mut chain = FlatMapStage {
                f: |x: u64| [x, x.wrapping_add(1), x.wrapping_mul(2), x ^ 0x55],
                next: FilterStage {
                    pred: |x: &u64| (*x).is_multiple_of(2),
                    next: ChunkStage {
                        size: 32,
                        buf: Vec::with_capacity(32),
                        next: AndThenAsyncStage {
                            f: |batch: Vec<u64>| async move {
                                Ok(batch.into_iter().fold(0_u64, u64::wrapping_add))
                            },
                            next: SumSink { total: 0 },
                        },
                    },
                },
            };
            for x in 0..black_box(ASYNC_N) {
                let _ = chain.push(x).await;
            }
            let _ = chain.flush().await;
            black_box(chain.next.next.next.next.total)
        });
    });

    group.bench_function("futures_util_stream", |b| {
        b.to_async(&rt).iter(|| async {
            let s = stream::iter(0..black_box(ASYNC_N))
                .flat_map(|x| stream::iter([x, x.wrapping_add(1), x.wrapping_mul(2), x ^ 0x55]))
                .filter(|x| ready((*x).is_multiple_of(2)))
                .chunks(32)
                .then(|batch| async move {
                    Ok::<u64, ()>(batch.into_iter().fold(0_u64, u64::wrapping_add))
                });
            let mut total = 0_u64;
            futures_util::pin_mut!(s);
            while let Some(Ok(sum)) = s.next().await {
                total = total.wrapping_add(sum);
            }
            black_box(total)
        });
    });

    group.finish();
}

// ============================================================================
// Benchmark 4: Tokio `run_channel` bounded `mpsc::channel(256)` throughput
// ============================================================================

#[cfg(feature = "tokio")]
fn bench_tokio_run_channel(c: &mut Criterion) {
    use criterion::{BatchSize, BenchmarkId};
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .expect("build multi-thread tokio runtime");

    let mut group = c.benchmark_group("tokio_run_channel");
    let items: u64 = 50_000;
    group.throughput(Throughput::Elements(items));

    group.bench_with_input(
        BenchmarkId::new("bounded_256", items),
        &items,
        |b, &count| {
            b.to_async(&rt).iter_batched(
                || {
                    let (in_tx, in_rx) = mpsc::channel::<u64>(256);
                    let (out_tx, out_rx) =
                        mpsc::channel::<Result<u64, core::convert::Infallible>>(256);
                    let pipe = xform!(u64 {
                        map(|x| x.wrapping_mul(3).wrapping_add(1)) =>
                        filter(|x| *x % 2 == 0) =>
                        chunk(32) =>
                        map(|batch| batch.into_iter().fold(0_u64, u64::wrapping_add)) =>
                    });
                    (in_tx, in_rx, out_tx, out_rx, pipe)
                },
                |(in_tx, in_rx, out_tx, mut out_rx, pipe)| async move {
                    let cancel = CancellationToken::new();
                    let worker = tokio::spawn(pipe.run_channel(in_rx, out_tx, cancel));
                    let producer = tokio::spawn(async move {
                        for x in 0..count {
                            if in_tx.send(x).await.is_err() {
                                break;
                            }
                        }
                    });
                    let mut total = 0_u64;
                    while let Some(Ok(sum)) = out_rx.recv().await {
                        total = total.wrapping_add(sum);
                    }
                    let _ = producer.await;
                    let _ = worker.await;
                    black_box(total)
                },
                BatchSize::SmallInput,
            );
        },
    );

    group.finish();
}

#[cfg(not(feature = "tokio"))]
fn bench_tokio_run_channel(_c: &mut Criterion) {}

criterion_group!(
    benches,
    bench_sync_linear_100k,
    bench_sync_windowed_expansion,
    bench_async_monadic_fusion,
    bench_tokio_run_channel,
);
criterion_main!(benches);
